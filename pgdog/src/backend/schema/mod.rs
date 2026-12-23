//! Schema operations.
pub(crate) mod cache;
pub(crate) mod columns;
pub(crate) mod relation;
pub(crate) mod sync;

pub(crate) use pgdog_stats::{
    Relation as StatsRelation, Relations as StatsRelations, Schema as StatsSchema, SchemaInner,
};
use serde::{Deserialize, Serialize};
use std::ops::DerefMut;
use std::sync::Arc;
use std::{collections::HashMap, ops::Deref};
use tracing::info;

pub(crate) use cache::SchemaCache;
pub(crate) use relation::Relation;

use super::{Cluster, Error, Server, ShardedTables, pool::LbRequest};
use crate::frontend::router::parser::{Column, Table};
use crate::net::parameter::ParameterValue;
use sync::ShardConfig;

static SETUP: &str = include_str!("setup.sql");

/// Default when the server returns no search_path.
const DEFAULT_SEARCH_PATH: &str = "\"$user\", public";

/// Load schema from database.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Hash)]
pub(crate) struct Schema {
    /// Relations and aggregates, shared by all users of a database shard.
    inner: StatsSchema,
    /// Default search_path of the user this schema was loaded for.
    search_path: Arc<Vec<String>>,
}

/// Split a `search_path` setting into schema names, stripping quotes.
fn parse_search_path(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|schema| schema.trim().replace('"', ""))
        .collect()
}

impl Deref for Schema {
    type Target = StatsSchema;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for Schema {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl Schema {
    /// Load schema from a server connection.
    pub(crate) async fn load(server: &mut Server) -> Result<Self, Error> {
        let mut relations: StatsRelations = HashMap::new();
        for relation in Relation::load(server).await? {
            relations
                .entry(relation.schema().to_owned())
                .or_default()
                .insert(relation.name.clone(), relation.into());
        }

        let aggregate_functions = server
            .fetch_all::<String>(
                "SELECT DISTINCT proname FROM pg_proc INNER JOIN pg_aggregate ON oid = aggfnoid",
            )
            .await?
            .into_iter()
            .collect();

        let inner = SchemaInner {
            relations,
            aggregate_functions,
        };

        Ok(Self {
            inner: StatsSchema::new(inner),
            search_path: Arc::default(),
        })
    }

    /// Load the connected user's default search_path.
    ///
    /// Reads `reset_val`, not `SHOW search_path`: a pooled connection can
    /// still hold a previous client's `SET search_path`.
    pub(crate) async fn load_search_path(server: &mut Server) -> Result<Vec<String>, Error> {
        let search_path = server
            .fetch_all::<String>("SELECT reset_val FROM pg_settings WHERE name = 'search_path'")
            .await?
            .pop();

        Ok(parse_search_path(
            search_path.as_deref().unwrap_or(DEFAULT_SEARCH_PATH),
        ))
    }

    /// Use this default search_path for unqualified table names.
    pub(crate) fn with_search_path(mut self, search_path: Vec<String>) -> Self {
        self.search_path = Arc::new(search_path);
        self
    }

    /// The schema has been loaded from the database.
    pub(crate) fn is_loaded(&self) -> bool {
        !self.inner.relations.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn from_parts(
        search_path: Vec<String>,
        relations: HashMap<(String, String), Relation>,
    ) -> Self {
        Self::from_parts_with_agg(search_path, relations, Vec::new())
    }

    #[cfg(test)]
    pub(crate) fn from_parts_with_agg(
        search_path: Vec<String>,
        relations: HashMap<(String, String), Relation>,
        aggregate_functions: Vec<String>,
    ) -> Self {
        let mut nested: StatsRelations = HashMap::new();
        for ((schema, name), relation) in relations {
            nested
                .entry(schema)
                .or_default()
                .insert(name, relation.into());
        }
        Self {
            inner: StatsSchema::new(SchemaInner {
                relations: nested,
                aggregate_functions: aggregate_functions.into_iter().collect(),
            }),
            search_path: Arc::new(search_path),
        }
    }

    /// Install PgDog functions and schema.
    pub(crate) async fn setup(server: &mut Server) -> Result<(), Error> {
        server.execute_checked(SETUP).await?;
        Ok(())
    }

    async fn install_server(
        server: &mut Server,
        sharded_tables: &ShardedTables,
    ) -> Result<(), Error> {
        Self::setup(server).await?;
        let schema = Self::load(server).await?;

        let tables = schema
            .tables()
            .iter()
            .cloned()
            // Skip partition children: PostgreSQL forbids ALTER TABLE <child>
            // DROP IDENTITY (error 42P16). The partitioned parent's
            // install_sharded_sequence call handles the entire hierarchy because
            // DROP IDENTITY and SET DEFAULT on a partitioned parent propagate
            // to all partition children automatically.
            .filter(|table| {
                !matches!(table.schema.as_str(), "pgdog" | "pgdog_shadow")
                    && table.parent_table_name.is_none()
            })
            .collect::<Vec<_>>();

        info!(
            "[schema] checking {} tables for sharded sequences [{}]",
            tables.len(),
            server.addr(),
        );

        for table in tables {
            for column in table.columns().values().filter(|column| {
                column.is_primary_key
                    && column.is_bigint()
                    && !column.is_generated
                    && (column.column_default.is_empty() || column.has_sequence_default()) // Schema sync strips identity declarations, leaving an empty default.
                    && sharded_tables
                        .sharding_key(Column {
                            name: &column.column_name,
                            table: Some(&column.table_name),
                            schema: Some(&column.table_schema),
                        })
                        .is_none()
            }) {
                info!(
                    "[schema] creating sharded sequence for \"{}\".\"{}\".\"{}\"",
                    column.table_schema, column.table_name, column.column_name,
                );

                let query = format!(
                    "SELECT pgdog.install_sharded_sequence('{}', '{}', '{}')",
                    column.table_schema, column.table_name, column.column_name,
                );

                server.execute_checked(&query).await?;
            }
        }

        info!("[schema] sharded sequence check done [{}]", server.addr());

        Ok(())
    }

    /// Install PgDog-specific functions and triggers.
    pub(crate) async fn install(cluster: &Cluster) -> Result<(), Error> {
        let shards = cluster.shards();
        let sharded_tables = cluster.sharded_tables();

        if sharded_tables.tables().is_empty() {
            return Ok(());
        }

        // Sync configuration.
        ShardConfig::sync_all(cluster).await?;

        for shard in shards {
            let mut server = shard.primary(&LbRequest::default()).await?;
            Self::install_server(&mut server, sharded_tables).await?;
        }

        Ok(())
    }

    /// Get table by name.
    ///
    /// If the table has an explicit schema, looks up in that schema directly.
    /// Otherwise, iterates through the search_path to find the first match.
    pub(crate) fn table(
        &self,
        table: Table<'_>,
        user: &str,
        search_path: Option<&ParameterValue>,
    ) -> Option<&StatsRelation> {
        if let Some(schema) = table.schema {
            return self.inner.get(schema, table.name);
        }

        for schema in self.resolve_search_path(user, search_path) {
            if let Some(relation) = self.inner.get(schema, table.name) {
                return Some(relation);
            }
        }

        None
    }

    pub(crate) fn is_ordinary_table_without_parent_or_child_tables(
        &self,
        table: Table<'_>,
        user: &str,
        search_path: Option<&ParameterValue>,
    ) -> bool {
        let Some(relation) = self.table(table, user, search_path) else {
            return false;
        };

        relation.type_ == "table"
            && relation.parent_table_name.is_none()
            && !relation.has_child_tables
    }

    fn resolve_search_path<'a>(
        &'a self,
        user: &'a str,
        search_path: Option<&'a ParameterValue>,
    ) -> Vec<&'a str> {
        let path = search_path.map_or(self.search_path.as_slice(), ParameterValue::as_slice);

        path.iter()
            .map(|p| if p == "$user" { user } else { p.as_str() })
            .collect()
    }

    /// Get all tables.
    pub(crate) fn tables(&self) -> Vec<&StatsRelation> {
        self.inner
            .relations
            .values()
            .flat_map(|tables| tables.values())
            .filter(|relation| relation.is_table())
            .collect()
    }

    /// Get search path components.
    pub(crate) fn search_path(&self) -> &[String] {
        &self.search_path
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;

    use indexmap::IndexMap;

    use crate::backend::pool::Request;
    use crate::backend::schema::relation::Relation;
    use crate::backend::server::test::test_server;
    use crate::frontend::router::parser::Table;
    use crate::net::parameter::ParameterValue;

    use super::super::pool::test::pool;
    use super::Schema;

    #[tokio::test]
    async fn test_schema() {
        let pool = pool();
        let mut conn = pool.get(&Request::default()).await.unwrap();
        conn.execute("DROP SCHEMA IF EXISTS pgdog CASCADE")
            .await
            .unwrap();
        let _schema = Schema::load(&mut conn).await.unwrap();
        Schema::setup(&mut conn).await.unwrap();
        let schema = Schema::load(&mut conn).await.unwrap();
        let seq = schema
            .relations
            .values()
            .flat_map(|tables| tables.values())
            .filter(|relation| relation.is_sequence())
            .find(|seq| seq.schema() == "pgdog")
            .cloned()
            .unwrap();
        assert!(
            matches!(
                seq.name.as_str(),
                "unique_id_seq" | "validator_bigint_id_seq"
            ),
            "{}",
            seq.name
        );

        let server_ok = conn.fetch_all::<i32>("SELECT 1 AS one").await.unwrap();
        assert_eq!(server_ok.first().unwrap().clone(), 1);

        let debug = conn
            .fetch_all::<String>("SELECT pgdog.debug()")
            .await
            .unwrap();
        assert!(debug.first().unwrap().contains("PgDog Debug"));
    }

    #[tokio::test]
    async fn test_install_next_id_seq() {
        use crate::backend::server::test::test_server;

        let mut conn = test_server().await;

        // Use a dedicated schema to avoid conflicts with test_schema
        // which drops the pgdog schema.
        conn.execute_checked("CREATE SCHEMA IF NOT EXISTS pgdog_test")
            .await
            .unwrap();

        // Install pgdog schema (CREATE OR REPLACE is idempotent).
        Schema::setup(&mut conn).await.unwrap();

        // Ensure shard config exists.
        let count = conn
            .fetch_all::<i64>("SELECT COUNT(*) FROM pgdog.config")
            .await
            .unwrap();
        if count.first().copied() == Some(0) {
            conn.execute_checked("INSERT INTO pgdog.config (shard, shards) VALUES (0, 1)")
                .await
                .unwrap();
        }

        // Clean up from previous runs and create a test table with BIGSERIAL primary key.
        conn.execute_checked("DROP TABLE IF EXISTS pgdog_test.ids")
            .await
            .unwrap();
        conn.execute_checked("CREATE TABLE pgdog_test.ids (id BIGSERIAL PRIMARY KEY, value TEXT)")
            .await
            .unwrap();

        // Install the sharded sequence via install_next_id_seq.
        let result = conn
            .fetch_all::<String>("SELECT pgdog.install_next_id_seq('pgdog_test', 'ids', 'id')")
            .await
            .unwrap();
        assert!(
            result.first().unwrap().contains("installed"),
            "{}",
            result.first().unwrap()
        );

        // Insert rows and collect generated IDs.
        conn.execute_checked("INSERT INTO pgdog_test.ids (value) VALUES ('a')")
            .await
            .unwrap();
        conn.execute_checked("INSERT INTO pgdog_test.ids (value) VALUES ('b')")
            .await
            .unwrap();
        conn.execute_checked("INSERT INTO pgdog_test.ids (value) VALUES ('c')")
            .await
            .unwrap();

        let ids = conn
            .fetch_all::<i64>("SELECT id FROM pgdog_test.ids ORDER BY id")
            .await
            .unwrap();

        assert_eq!(ids.len(), 3);

        // All IDs should be unique.
        let mut unique = ids.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 3, "IDs are not unique: {:?}", ids);

        // Clean up.
        conn.execute_checked("DROP SCHEMA pgdog_test CASCADE")
            .await
            .unwrap();
    }

    #[test]
    fn test_resolve_search_path_default() {
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], HashMap::new());

        let resolved = schema.resolve_search_path("alice", None);
        assert_eq!(resolved, vec!["alice", "public"]);
    }

    #[test]
    fn test_resolve_search_path_override() {
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], HashMap::new());

        let override_path = ParameterValue::Tuple(vec!["custom".into(), "other".into()]);
        let resolved = schema.resolve_search_path("alice", Some(&override_path));
        assert_eq!(resolved, vec!["custom", "other"]);
    }

    #[test]
    fn test_resolve_search_path_override_single_schema() {
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], HashMap::new());

        let override_path = ParameterValue::String("custom".into());
        let resolved = schema.resolve_search_path("alice", Some(&override_path));
        assert_eq!(resolved, vec!["custom"]);
    }

    #[test]
    fn test_table_single_schema_search_path() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([
            (
                ("tenant_b".into(), "users".into()),
                Relation::test_table("tenant_b", "users", IndexMap::new()),
            ),
            (
                ("public".into(), "users".into()),
                Relation::test_table("public", "users", IndexMap::new()),
            ),
        ]);
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], relations);

        let table = Table {
            name: "users",
            schema: None,
            alias: None,
        };

        let search_path = ParameterValue::String("tenant_b".into());
        let result = schema.table(table, "alice", Some(&search_path));
        assert_eq!(result.unwrap().schema(), "tenant_b");
    }

    #[test]
    fn test_resolve_search_path_override_with_user() {
        let schema = Schema::from_parts(vec!["public".into()], HashMap::new());

        let override_path = ParameterValue::Tuple(vec!["$user".into(), "app".into()]);
        let resolved = schema.resolve_search_path("bob", Some(&override_path));
        assert_eq!(resolved, vec!["bob", "app"]);
    }

    #[test]
    fn test_with_search_path_shares_relations() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([
            (
                ("public".into(), "users".into()),
                Relation::test_table("public", "users", IndexMap::new()),
            ),
            (
                ("tenant_b".into(), "users".into()),
                Relation::test_table("tenant_b", "users", IndexMap::new()),
            ),
        ]);
        let shared = Schema::from_parts(vec![], relations);
        let alice = shared
            .clone()
            .with_search_path(vec!["$user".into(), "public".into()]);
        let bob = shared.with_search_path(vec!["tenant_b".into(), "public".into()]);
        assert!(std::ptr::eq(&alice.relations, &bob.relations));

        let users = Table {
            name: "users",
            schema: None,
            alias: None,
        };
        assert_eq!(
            alice.table(users, "alice", None).unwrap().schema(),
            "public"
        );
        assert_eq!(bob.table(users, "bob", None).unwrap().schema(), "tenant_b");
        assert_eq!(alice.search_path(), ["$user", "public"]);
        assert_eq!(bob.search_path(), ["tenant_b", "public"]);
    }

    #[test]
    fn test_table_with_explicit_schema() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([
            (
                ("myschema".into(), "users".into()),
                Relation::test_table("myschema", "users", IndexMap::new()),
            ),
            (
                ("public".into(), "users".into()),
                Relation::test_table("public", "users", IndexMap::new()),
            ),
        ]);
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], relations);

        let table = Table {
            name: "users",
            schema: Some("myschema"),
            alias: None,
        };

        let result = schema.table(table, "alice", None);
        assert!(result.is_some());
        assert_eq!(result.unwrap().schema(), "myschema");
    }

    #[test]
    fn test_table_search_path_lookup() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([(
            ("public".into(), "orders".into()),
            Relation::test_table("public", "orders", IndexMap::new()),
        )]);
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], relations);

        let table = Table {
            name: "orders",
            schema: None,
            alias: None,
        };

        // User schema "alice" doesn't have "orders", but "public" does
        let result = schema.table(table, "alice", None);
        assert!(result.is_some());
        assert_eq!(result.unwrap().schema(), "public");
    }

    #[test]
    fn test_table_found_in_user_schema() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([
            (
                ("alice".into(), "settings".into()),
                Relation::test_table("alice", "settings", IndexMap::new()),
            ),
            (
                ("public".into(), "settings".into()),
                Relation::test_table("public", "settings", IndexMap::new()),
            ),
        ]);
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], relations);

        let table = Table {
            name: "settings",
            schema: None,
            alias: None,
        };

        // Should find in "alice" schema first (due to $user)
        let result = schema.table(table, "alice", None);
        assert!(result.is_some());
        assert_eq!(result.unwrap().schema(), "alice");
    }

    #[test]
    fn test_table_not_found() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([(
            ("public".into(), "users".into()),
            Relation::test_table("public", "users", IndexMap::new()),
        )]);
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], relations);

        let table = Table {
            name: "nonexistent",
            schema: None,
            alias: None,
        };

        let result = schema.table(table, "alice", None);
        assert!(result.is_none());
    }

    #[test]
    fn test_table_with_overridden_search_path() {
        let relations: HashMap<(String, String), Relation> = HashMap::from([
            (
                ("custom".into(), "data".into()),
                Relation::test_table("custom", "data", IndexMap::new()),
            ),
            (
                ("public".into(), "data".into()),
                Relation::test_table("public", "data", IndexMap::new()),
            ),
        ]);
        let schema = Schema::from_parts(vec!["$user".into(), "public".into()], relations);

        let table = Table {
            name: "data",
            schema: None,
            alias: None,
        };

        // Override search_path to look in "custom" first
        let override_path = ParameterValue::Tuple(vec!["custom".into(), "public".into()]);
        let result = schema.table(table, "alice", Some(&override_path));
        assert!(result.is_some());
        assert_eq!(result.unwrap().schema(), "custom");
    }

    #[tokio::test]
    async fn test_identity_column() {
        use crate::backend::ShardedTables;
        use crate::frontend::router::sharding::ShardedTable;
        use pgdog_config::OmnishardedTable;

        let mut server = test_server().await;
        server.execute_checked("BEGIN").await.unwrap();
        // Drop and recreate the schema so the test is repeatable.
        server
            .execute_checked("DROP SCHEMA IF EXISTS pgdog_schema_test CASCADE")
            .await
            .unwrap();
        server
            .execute_checked("DROP SCHEMA IF EXISTS pgdog_shadow CASCADE")
            .await
            .unwrap();
        server
            .execute_checked(include_str!("test_schema.sql"))
            .await
            .unwrap();
        let sharded_tables = ShardedTables::new(
            vec![
                ShardedTable {
                    column: "tenant_id".into(),
                    ..Default::default()
                },
                ShardedTable {
                    schema: Some("other_schema".into()),
                    column: "id".into(),
                    ..Default::default()
                },
                ShardedTable {
                    name: Some("always_identity_pk".into()),
                    schema: Some("pgdog_schema_test".into()),
                    column: "id".into(),
                    ..Default::default()
                },
            ],
            vec![OmnishardedTable {
                name: "omni_pk".into(),
                ..Default::default()
            }],
            false,
            Default::default(),
        );
        Schema::install_server(&mut server, &sharded_tables)
            .await
            .unwrap();

        // Verify the partitioned parents had identity dropped and a sharded
        // sequence default installed. Children inherit the default from the
        // parent so they should NOT have been touched directly (which would
        // raise error 42P16).
        let parents = ["partitioned_identity", "partitioned_identity_compound"];
        for parent in parents {
            let identity: Vec<String> = server
                .fetch_all::<String>(&format!(
                    "SELECT is_identity FROM information_schema.columns \
                     WHERE table_schema = 'pgdog_schema_test' \
                     AND table_name = '{parent}' AND column_name = 'id'"
                ))
                .await
                .unwrap();
            assert_eq!(
                identity.first().map(String::as_str),
                Some("NO"),
                "{parent}.id should no longer be identity after install_server",
            );

            let default: Vec<String> = server
                .fetch_all::<String>(&format!(
                    "SELECT column_default FROM information_schema.columns \
                     WHERE table_schema = 'pgdog_schema_test' \
                     AND table_name = '{parent}' AND column_name = 'id'"
                ))
                .await
                .unwrap();
            assert!(
                default.first().is_some_and(|d| d.contains("next_id_seq")),
                "{parent}.id should have a next_id_seq default, got {:?}",
                default.first(),
            );
        }

        let defaults = server
            .fetch_all::<String>(
                "SELECT COALESCE(column_default, '') FROM information_schema.columns
                 WHERE table_schema = 'pgdog_schema_test' AND table_name = 'compound_identity_pk'
                 ORDER BY ordinal_position",
            )
            .await
            .expect("load defaults for the composite key");
        assert_eq!(
            defaults.first().map(String::as_str),
            Some(""),
            "tenant_id should have no default",
        );
        assert!(
            defaults.get(1).is_some_and(|default| {
                // postgres doesn't show pgdog. if schema is queried with search_path = pgdog,
                // so the assertion handles this no matter which server connection we are using.
                default.starts_with("next_id_seq(") || default.starts_with("pgdog.next_id_seq(")
            }),
            "expected a sharded sequence default for id, got {defaults:?}",
        );

        let identity = server
            .fetch_all::<String>(
                "SELECT is_identity FROM information_schema.columns
                 WHERE table_schema = 'pgdog_schema_test' AND table_name = 'always_identity_pk'
                 AND column_name = 'id'",
            )
            .await
            .unwrap();
        assert_eq!(
            identity,
            ["YES"],
            "setup should preserve the sharding key's identity"
        );

        server
            .execute_checked(
                "DELETE FROM pgdog.config; INSERT INTO pgdog.config (shard, shards) VALUES (0, 1)",
            )
            .await
            .unwrap();
        let ids = server
            .fetch_all::<i64>(
                "INSERT INTO pgdog_schema_test.compound_identity_pk (tenant_id)
                 VALUES (1) RETURNING id",
            )
            .await
            .expect("generate an id for a schema-synced table");
        assert_eq!(ids, [1]);
        let omni_ids = server
            .fetch_all::<i64>(
                "INSERT INTO pgdog_schema_test.omni_pk DEFAULT VALUES RETURNING tenant_id",
            )
            .await
            .unwrap();
        assert_eq!(
            omni_ids,
            [1],
            "the sharding rule should not apply to the omnisharded table"
        );
        server.execute_checked("ROLLBACK").await.unwrap();
    }

    #[tokio::test]
    async fn test_load_search_path_ignores_session_set() {
        let mut server = test_server().await;
        let default = Schema::load_search_path(&mut server).await.unwrap();
        assert!(!default.is_empty());
        assert!(default.iter().all(|schema| !schema.contains('"')));

        server
            .execute_checked("SET search_path TO pgdog_previous_client")
            .await
            .unwrap();
        let after_set = Schema::load_search_path(&mut server).await.unwrap();
        assert_eq!(after_set, default);
    }

    #[test]
    fn test_parse_search_path() {
        assert_eq!(
            super::parse_search_path("\"$user\", public"),
            vec!["$user", "public"]
        );
        assert_eq!(super::parse_search_path("tenant_b"), vec!["tenant_b"]);
        assert_eq!(
            super::parse_search_path(super::DEFAULT_SEARCH_PATH),
            vec!["$user", "public"]
        );
    }

    #[tokio::test]
    async fn test_loading_aggregate_functions() {
        let mut server = test_server().await;
        server.execute_checked("BEGIN").await.unwrap();

        let schema = Schema::load(&mut server).await.unwrap();
        assert!(
            !schema
                .aggregate_functions
                .contains(&String::from("pgdog_sum"))
        );

        server
            .execute_checked("CREATE AGGREGATE pgdog_sum (int4) (sfunc = int4_sum, stype = bigint)")
            .await
            .unwrap();
        let schema = Schema::load(&mut server).await.unwrap();
        assert!(
            schema
                .aggregate_functions
                .contains(&String::from("pgdog_sum"))
        );
    }
}
