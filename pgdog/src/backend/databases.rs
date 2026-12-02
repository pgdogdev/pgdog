//! Databases behind pgDog.

pub(crate) mod user_key;
mod user_ref;

use arc_swap::ArcSwap;
use futures::future::try_join_all;
use indexmap::IndexMap;
use once_cell::sync::Lazy;
use parking_lot::lock_api::MutexGuard;
use parking_lot::{Mutex, RawMutex};
use pgdog_config::pool::ShardNodes;
use pgdog_config::util::normalize_identifier;
use pgdog_config::{
    AuthType, EnumeratedDatabase, OmnishardedTable, QueryParser, ShardedMappingConfig,
    ShardedMappingKey, ShardedMappingKeyRef, ShardedMappingKindDeprecated, ShardedMappingList,
    ShardedMappingRange, ShardedSchema, ShardedTableConfig,
};
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;
use tracing::{error, info, warn};

use crate::backend::replication::ShardedSchemas;
use crate::backend::schema::SchemaCache;
use crate::config::PoolerMode;
use crate::frontend::PreparedStatements;
use crate::frontend::client::query_engine::two_pc::Manager;
use crate::frontend::router::parser::Cache;
use crate::frontend::router::sharding::{Mapping, ShardedTable};
use crate::{
    backend::pool::PoolConfig,
    config::{ConfigAndUsers, ShardedMappingDeprecated, config, load},
    net::{messages::FrontendPid, tls},
};
pub(crate) use pgdog_stats::User;

use super::{
    Cluster, ClusterShardConfig, Error, ShardedTables,
    pool::{Address, ClusterConfig},
    reload_notify,
};

use user_key::UserKey;
use user_ref::UserRef;

static DATABASES: Lazy<ArcSwap<Databases>> =
    Lazy::new(|| ArcSwap::from_pointee(Databases::default()));
static LOCK: Lazy<Mutex<()>> = Lazy::new(|| Mutex::new(()));

/// Sync databases during modification.
pub(crate) fn lock() -> MutexGuard<'static, RawMutex, ()> {
    LOCK.lock()
}

/// Get databases handle.
///
/// This allows to access any database proxied by pgDog.
pub(crate) fn databases() -> Arc<Databases> {
    DATABASES.load().clone()
}

/// Replace databases pooler-wide.
pub(crate) fn replace_databases(new_databases: Databases, reload: bool) -> Result<(), Error> {
    // Order of operations is important
    // to ensure zero downtime for clients.
    //
    // 1. Prevent concurrent reloads. The guard restores the ready flag and
    //    wakes waiters on drop, even if a step below errors out.
    let _guard = reload_notify::started();

    // 2. Move connections from old databases into new ones.
    let old_databases = databases();
    let new_databases = Arc::new(new_databases);
    if reload {
        // Move whatever connections we can over to new pools.
        old_databases.move_conns_to(&new_databases)?;
    }
    // 3. Launch new databases first.
    new_databases.launch();
    DATABASES.store(new_databases);
    // 4. Shutdown all databases.
    old_databases.shutdown();

    super::reload_signal::notify();

    Ok(())
}

/// Re-create all connections.
pub(crate) fn reconnect() -> Result<(), Error> {
    let _guard = lock();
    let config = config();
    let databases = from_config(&config);
    replace_databases(databases, false)?;
    Ok(())
}

/// Re-create databases from existing config,
/// preserving connections.
pub(crate) fn reload_from_existing() -> Result<(), Error> {
    let _lock = lock();
    let config = config();
    let databases = from_config(&config);
    replace_databases(databases, true)?;
    super::passthrough_auth::check_db::reset();

    Ok(())
}

pub(crate) fn reload_from_config(config: &ConfigAndUsers) -> Result<(), Error> {
    let databases = from_config(config);
    replace_databases(databases, true)?;
    Ok(())
}

/// Initialize the databases for the first time.
pub(crate) fn init() -> Result<(), Error> {
    let config = config();
    replace_databases(from_config(&config), false)?;

    // Resize query cache
    Cache::resize(config.config.general.query_cache_limit);

    // Start two-pc manager.
    let _monitor = Manager::get();

    Ok(())
}

/// Shutdown all databases.
pub(crate) fn shutdown() {
    databases().shutdown();
}

/// Reset cumulative statistics for all connection pools.
pub(crate) fn reset_stats() {
    for cluster in databases().all().values() {
        for shard in cluster.shards() {
            for pool in shard.pool_iter() {
                pool.reset_stats();
            }
        }
    }
}

/// Cancel all queries running on a database.
pub(crate) async fn cancel_all(database: &str) -> Result<(), Error> {
    let clusters: Vec<_> = databases()
        .all()
        .iter()
        .filter(|(user, _)| user.database == database)
        .map(|(_, cluster)| cluster.clone())
        .collect();

    try_join_all(clusters.iter().map(|cluster| cluster.cancel_all())).await?;

    Ok(())
}

/// Terminates all active connections on all `Pool`s.
pub(crate) fn terminate_active_connections() {
    databases()
        .all()
        .values()
        .for_each(Cluster::terminate_active_connections);
}

/// Re-create pools from config.
pub(crate) fn reload(force: bool) -> Result<(), Error> {
    let _guard = lock();

    if force {
        info!("force reloading configuration");
    } else {
        info!("reloading configuration");
    }

    // Load config from disk.
    let old_config = config();
    let new_config = load(&old_config.config_path, &old_config.users_path)?;
    let databases = from_config(&new_config);

    // Terminate after checking config for validity.
    if force {
        terminate_active_connections();
    }

    // Replace databases.
    replace_databases(databases, true)?;

    // Reload TLS connectors.
    tls::reload()?;

    // Remove any unused prepared statements.
    PreparedStatements::global()
        .write()
        .close_unused(new_config.config.general.prepared_statements_limit);

    // Resize query cache.
    Cache::resize(new_config.config.general.query_cache_limit);

    // Reset passthrough throttles, so all passthrough
    // clients are forced to re-check their credentials.
    super::passthrough_auth::check_db::reset();

    Ok(())
}

/// Swap database configs between source and destination.
/// Both databases keep their names, but their configs (host, port, etc.) are exchanged.
/// User database references are also swapped.
/// Persists changes to disk (best effort).
pub(crate) async fn cutover(source: &str, destination: &str) -> Result<ConfigAndUsers, Error> {
    let config = {
        let _lock = lock();

        let mut config = config().deref().clone();

        config.config.cutover(source, destination);
        config.users.cutover(source, destination);

        let config = crate::config::set(config)?;
        let databases = from_config(&config);

        replace_databases(databases, true)?;

        config
    };

    info!(r#"databases swapped: "{}" <-> "{}""#, source, destination);

    Ok(config)
}

/// Databases.
#[derive(Default, Clone)]
pub(crate) struct Databases {
    /// Map of users to their cluster.
    databases: HashMap<User, Cluster>,
    /// Map of virtual users to the clusters of their parent user.
    virtual_databases: HashMap<User, Cluster>,
    /// Map of users to their mirror clusters.
    mirrors: HashMap<User, Vec<Cluster>>,
    /// Map of (source, destination) database mirror connections to the mirror configuration.
    mirror_configs: HashMap<(String, String), pgdog_config::MirrorConfig>,
}

impl Databases {
    /// Get a configured auth type for this user, if the user exists.
    pub(crate) fn auth_type(&self, user: impl UserKey) -> Option<AuthType> {
        self.databases
            .get(UserRef::new(&user).as_ref())
            .map(|cluster| *cluster.auth_type())
    }

    /// Get a cluster for the user/database pair if it's configured.
    pub(crate) fn cluster(&self, user: impl UserKey) -> Result<Cluster, Error> {
        let user = UserRef::new(&user);
        self.databases
            .get(user.as_ref())
            .or_else(|| self.virtual_databases.get(user.as_ref()))
            .cloned()
            .ok_or_else(|| Error::NoDatabase(user.into()))
    }

    /// Check if the cluster is configured and ready to be used.
    pub(crate) fn passthrough_cluster_ready(&self, user: impl UserKey) -> bool {
        self.databases
            .get(UserRef::new(&user).as_ref())
            .is_some_and(|cluster| !cluster.passwords().is_empty())
    }

    /// Get the schema owner for this database.
    pub(crate) fn schema_owner(&self, database: &str) -> Result<Cluster, Error> {
        for (user, cluster) in &self.databases {
            if cluster.schema_admin() && user.database == database {
                return Ok(cluster.clone());
            }
        }

        Err(Error::NoSchemaOwner(database.to_owned()))
    }

    /// Get all schema owners for all databases,
    /// one per database.
    ///
    /// N.B.: Subsequent entry will override previous entry.
    ///
    pub(crate) fn schema_owners(&self) -> Vec<Cluster> {
        let mut schema_owners = HashMap::new();

        for cluster in self.databases.values() {
            if cluster.schema_admin() {
                schema_owners.insert(cluster.database_name().to_string(), cluster.clone());
            }
        }

        schema_owners.into_values().collect()
    }

    /// Get mirror connections for this connection pool.
    pub(crate) fn mirrors(&self, user: impl UserKey) -> Option<&[Cluster]> {
        self.mirrors
            .get(UserRef::new(&user).as_ref())
            .map(Vec::as_slice)
    }

    /// Get precomputed mirror configuration.
    pub(crate) fn mirror_config(
        &self,
        source_db: &str,
        destination_db: &str,
    ) -> Option<&crate::config::MirrorConfig> {
        self.mirror_configs
            .get(&(source_db.to_string(), destination_db.to_string()))
    }

    /// Get all clusters and databases.
    pub(crate) fn all(&self) -> &HashMap<User, Cluster> {
        &self.databases
    }

    /// Cancel a query running on one of the databases proxied by the pooler.
    pub(crate) async fn cancel(&self, id: FrontendPid) -> Result<(), Error> {
        for cluster in self.databases.values() {
            cluster.cancel(id).await?;
        }

        Ok(())
    }

    /// Move all connections we can from old databases config to new
    /// databases config.
    pub(crate) fn move_conns_to(&self, destination: &Databases) -> Result<usize, Error> {
        let mut moved = 0;
        for (user, cluster) in &self.databases {
            let dest = destination.databases.get(user);

            if let Some(dest) = dest
                && cluster.can_move_conns_to(dest)
                && cluster.move_conns_to(dest)?
            {
                moved += 1;
            }
        }

        Ok(moved)
    }

    /// Shutdown all pools.
    fn shutdown(&self) {
        for cluster in self.all().values() {
            cluster.shutdown();
        }
    }

    /// Launch all pools.
    fn launch(&self) {
        // Launch mirrors first to log mirror relationships
        for (source_user, mirror_clusters) in &self.mirrors {
            if let Some(source_cluster) = self.databases.get(source_user) {
                for mirror_cluster in mirror_clusters {
                    info!(
                        r#"enabling mirroring of database "{}" into "{}""#,
                        source_cluster.database_name(),
                        mirror_cluster.database_name(),
                    );
                }
            }
        }

        // Launch all clusters
        for cluster in self.all().values() {
            if cluster.passwords().is_empty()
                && cluster.identity().is_none()
                && !cluster.auth_type().external_token()
            {
                warn!(
                    r#"disabling pool for user "{}" and database "{}", password not set"#,
                    cluster.user_name(),
                    cluster.database_name()
                );
                // No boot-time maintenance will run, don't block
                // readiness waiters. Checkouts will fail instead.
                cluster.mark_ready();
            } else {
                cluster.launch();
            }

            if cluster.pooler_mode() == PoolerMode::Session && cluster.router_needed() {
                warn!(
                    r#"user "{}" for database "{}" requires transaction mode to route queries"#,
                    cluster.user_name(),
                    cluster.database_name()
                );
            }
        }
    }
}

fn resolve_sharded_table(
    config: &ShardedTableConfig,
    mappings: &IndexMap<ShardedMappingKey, Vec<ShardedMappingDeprecated>>,
    num_shards: usize,
) -> ShardedTable {
    let mapping = config
        .mapping
        .clone()
        .or_else(|| resolve_table_mapping_deprecated(config, mappings));

    let mapping = mapping.map(|configs| {
        let tname = config.name.as_deref().unwrap_or("*");
        let column = &config.column;
        for error in crate::backend::validation::validate(&configs, config.data_type, num_shards) {
            warn!("sharded table name=\"{tname}\", column=\"{column}\": {error}");
        }
        Mapping::new(configs)
    });

    ShardedTable {
        database: config.database.clone(),
        name: config.name.as_deref().map(normalize_identifier),
        prefix: config.prefix,
        schema: config.schema.as_deref().map(normalize_identifier),
        column: normalize_identifier(&config.column),
        primary: config.primary,
        centroids: config.centroids.clone(),
        data_type: config.data_type,
        centroid_probes: config.centroid_probes,
        hasher: config.hasher.clone(),
        mapping: mapping.flatten(),
        lookup_query: config.lookup_query.clone(),
        lookup_result: config.lookup_result,
    }
}

fn resolve_table_mapping_deprecated(
    table: &ShardedTableConfig,
    mappings: &IndexMap<ShardedMappingKey, Vec<ShardedMappingDeprecated>>,
) -> Option<Vec<ShardedMappingConfig>> {
    let found = mappings.get(&ShardedMappingKeyRef {
        database: &table.database,
        column: &table.column,
        table: table.name.as_ref(),
    })?;

    Some(
        found
            .iter()
            .map(|map| match map.kind {
                ShardedMappingKindDeprecated::List => {
                    ShardedMappingConfig::List(ShardedMappingList {
                        shard: map.shard,
                        values: map.values.clone(),
                    })
                }
                ShardedMappingKindDeprecated::Range => {
                    ShardedMappingConfig::Range(ShardedMappingRange {
                        shard: map.shard,
                        start: map.start.clone(),
                        end: map.end.clone(),
                    })
                }
                ShardedMappingKindDeprecated::Default => {
                    ShardedMappingConfig::Default { shard: map.shard }
                }
            })
            .collect(),
    )
}

/// Build a cluster for a user and database. Returns `None` if the database is missing.
///
/// # Arguments
///
/// - `user` specifies the user settings and the target database.
/// - `config` supplies the settings from `pgdog.toml`.
/// - `schema_cache` is shared by all clusters built during the same config load.
/// - `omnisharded_tables` indexes omnisharded tables by database name.
/// - `sharded_mappings` indexes legacy shard mappings by database, column, and table.
/// - `sharded_schemas` indexes sharded schemas by database name.
/// - `databases_by_name` groups database entries by name and shard number.
///
pub(super) fn new_pool(
    user: &crate::config::User,
    config: &crate::config::Config,
    schema_cache: SchemaCache,
    omnisharded_tables: &HashMap<String, Vec<OmnishardedTable>>,
    sharded_mappings: &IndexMap<ShardedMappingKey, Vec<ShardedMappingDeprecated>>,
    sharded_schemas: &HashMap<String, Vec<ShardedSchema>>,
    databases_by_name: &HashMap<String, Vec<Vec<EnumeratedDatabase>>>,
) -> Option<(User, Cluster)> {
    let general = &config.general;
    let shards = databases_by_name.get(&user.database)?;

    let shard_configs: Vec<ClusterShardConfig> = shards
        .iter()
        .map(|entries| {
            let shard = ShardNodes::new(entries);
            let pool = |database: &EnumeratedDatabase| PoolConfig {
                address: Address::new(database, user, database.number),
                config: pgdog_config::pool::PoolConfig::resolve(
                    general,
                    &shard,
                    &database.database,
                    user,
                ),
            };

            ClusterShardConfig {
                primary: shard.primary().map(&pool),
                replicas: shard.replicas().map(&pool).collect(),
            }
        })
        .collect();

    let sharded_tables: Vec<_> = config
        .sharded_tables
        .iter()
        .filter(|t| t.database == user.database)
        .map(|t| resolve_sharded_table(t, sharded_mappings, shard_configs.len()))
        .collect();
    let sharded_schemas = sharded_schemas
        .get(&user.database)
        .cloned()
        .unwrap_or_default();

    let omnisharded_tables = omnisharded_tables
        .get(&user.database)
        .cloned()
        .unwrap_or(vec![]);
    let sharded_tables = ShardedTables::new(
        sharded_tables,
        omnisharded_tables,
        general.omnisharded_sticky,
        general.system_catalogs,
    );
    let sharded_schemas = ShardedSchemas::new(sharded_schemas);
    let query_parser = config
        .query_parsers
        .iter()
        .find(|config| config.database == user.database)
        .cloned()
        .unwrap_or(QueryParser {
            database: user.database.clone(),
            level: config.general.query_parser,
            engine: config.general.query_parser_engine,
        });

    let cluster_config = ClusterConfig::new(
        config,
        user,
        &shard_configs,
        sharded_tables,
        sharded_schemas,
        query_parser,
        schema_cache,
    );

    Some((
        User {
            user: user.name.clone(),
            database: user.database.clone(),
        },
        Cluster::new(cluster_config),
    ))
}

/// Load databases from config.
pub(crate) fn from_config(config: &ConfigAndUsers) -> Databases {
    let mut databases = HashMap::new();
    // The schema cache is shared between all databases.
    let schema_cache = SchemaCache::default();
    let omnisharded_tables = config.config.omnisharded_tables();
    let sharded_mappings = config.config.sharded_mappings();
    let sharded_schemas = config.config.sharded_schemas();
    let databases_by_name = config.config.databases();

    for user in &config.users.users {
        for database in config.config.user_databases(user) {
            let mut user = user.clone();
            // FIXME: this is a hacky way to specify a single database entry
            // through the user, since user can have different configs
            user.databases.clear();
            user.database = database;

            if let Some((user, cluster)) = new_pool(
                &user,
                &config.config,
                schema_cache.clone(),
                &omnisharded_tables,
                &sharded_mappings,
                &sharded_schemas,
                &databases_by_name,
            ) {
                databases.insert(user, cluster);
            }
        }
    }

    // Duplicate schema owner check.
    let mut dupl_schema_owners = HashMap::<String, usize>::new();
    for (user, cluster) in &mut databases {
        if cluster.schema_admin() {
            let entry = dupl_schema_owners.entry(user.database.clone()).or_insert(0);
            *entry += 1;

            if *entry > 1 {
                warn!(
                    r#"database "{}" has duplicate schema owner "{}", ignoring setting"#,
                    user.database, user.user
                );
                cluster.toggle_schema_admin(false);
            }
        }
    }

    let mut mirrors = HashMap::new();

    // Helper function to get users for a database
    let get_database_users = |db_name: &str| -> std::collections::HashSet<&String> {
        databases
            .iter()
            .filter(|(_, cluster)| cluster.database_name() == db_name)
            .map(|(user, _)| &user.user)
            .collect()
    };

    // Validate mirroring configurations and collect valid ones
    let mut valid_mirrors = std::collections::HashSet::new();

    for mirror_config in &config.config.mirroring {
        let source_users = get_database_users(&mirror_config.source_db);
        let dest_users = get_database_users(&mirror_config.destination_db);

        if !source_users.is_empty() && !dest_users.is_empty() && source_users == dest_users {
            valid_mirrors.insert((
                mirror_config.source_db.clone(),
                mirror_config.destination_db.clone(),
            ));
        } else {
            error!(
                "mirroring disabled from \"{}\" into \"{}\": users don't match",
                mirror_config.source_db, mirror_config.destination_db
            );
        }
    }

    // Build mirrors only for valid configurations
    for (source_user, source_cluster) in databases.iter() {
        let mut mirror_clusters_with_config = vec![];

        // Check if this database is a source in any valid mirroring configuration
        for mirror in &config.config.mirroring {
            if mirror.source_db == source_cluster.database_name()
                && valid_mirrors
                    .contains(&(mirror.source_db.clone(), mirror.destination_db.clone()))
            {
                // Find the destination cluster for this user
                if let Some((_dest_user, dest_cluster)) =
                    databases.iter().find(|(user, cluster)| {
                        user.user == source_user.user
                            && cluster.database_name() == mirror.destination_db
                    })
                {
                    mirror_clusters_with_config.push(dest_cluster.clone());
                }
            }
        }

        if !mirror_clusters_with_config.is_empty() {
            mirrors.insert(source_user.clone(), mirror_clusters_with_config);
        }
    }

    // Build precomputed mirror configurations
    let mut mirror_configs = HashMap::new();
    for mirror in &config.config.mirroring {
        if valid_mirrors.contains(&(mirror.source_db.clone(), mirror.destination_db.clone())) {
            let mirror_config = crate::config::MirrorConfig {
                queue_length: mirror
                    .queue_length
                    .unwrap_or(config.config.general.mirror_queue),
                exposure: mirror
                    .exposure
                    .unwrap_or(config.config.general.mirror_exposure),
                level: mirror.level,
            };
            mirror_configs.insert(
                (mirror.source_db.clone(), mirror.destination_db.clone()),
                mirror_config,
            );
        }
    }

    let virtual_users = config
        .users
        .virtual_users
        .iter()
        .filter_map(|user| {
            let parent = (&user.virtual_of, &user.database);
            let cluster = databases.get(UserRef::new(&parent).as_ref())?;
            let parent_config = config.users.users.iter().find(|parent| {
                parent.name == user.virtual_of && parent.has_database(&user.database)
            })?;
            let key = User {
                user: user.name.clone(),
                database: user.database.clone(),
            };
            Some((key, cluster.for_virtual_user(user, parent_config)))
        })
        .collect();

    Databases {
        databases,
        virtual_databases: virtual_users,
        mirrors,
        mirror_configs,
    }
}

#[cfg(test)]
mod tests {
    use pgdog_config::Mirroring;

    use super::*;
    use crate::config::{Config, ConfigAndUsers, Database, Role};

    #[test]
    fn test_mirror_user_isolation() {
        // Test that each user gets their own mirror cluster
        let config = Config {
            databases: vec![
                Database {
                    name: "db1".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db1_mirror".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            mirroring: vec![Mirroring {
                source_db: "db1".to_string(),
                destination_db: "db1_mirror".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "alice".to_string(),
                    database: "db1".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "bob".to_string(),
                    database: "db1".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "alice".to_string(),
                    database: "db1_mirror".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "bob".to_string(),
                    database: "db1_mirror".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        let alice_mirrors = databases.mirrors(("alice", "db1")).unwrap_or(&[]);
        let bob_mirrors = databases.mirrors(("bob", "db1")).unwrap_or(&[]);

        // Each user should get their own mirror cluster (but same destination database)
        assert_eq!(alice_mirrors.len(), 1);
        assert_eq!(alice_mirrors[0].user_name(), "alice");
        assert_eq!(alice_mirrors[0].database_name(), "db1_mirror");

        assert_eq!(bob_mirrors.len(), 1);
        assert_eq!(bob_mirrors[0].user_name(), "bob");
        assert_eq!(bob_mirrors[0].database_name(), "db1_mirror");
    }

    #[test]
    fn test_mirror_user_mismatch_handling() {
        // Test that mirroring is disabled gracefully when users don't match
        let config = Config {
            databases: vec![
                Database {
                    name: "source_db".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "dest_db".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            mirroring: vec![Mirroring {
                source_db: "source_db".to_string(),
                destination_db: "dest_db".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user1".to_string(),
                    database: "source_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user2".to_string(),
                    database: "source_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user1".to_string(),
                    database: "dest_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                // Note: user2 missing for dest_db - this should disable mirroring
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Mirrors should be empty due to user mismatch
        let user1_mirrors = databases.mirrors(("user1", "source_db")).unwrap_or(&[]);
        let user2_mirrors = databases.mirrors(("user2", "source_db")).unwrap_or(&[]);

        assert!(
            user1_mirrors.is_empty(),
            "Expected no mirrors for user1 due to user mismatch"
        );
        assert!(
            user2_mirrors.is_empty(),
            "Expected no mirrors for user2 due to user mismatch"
        );
    }

    #[test]
    fn test_precomputed_mirror_configs() {
        // Test that mirror configs are precomputed correctly during initialization
        let mut config = Config::default();
        config.general.mirror_queue = 100;
        config.general.mirror_exposure = 0.8;

        config.databases = vec![
            Database {
                name: "source_db".to_string(),
                host: "localhost".to_string(),
                port: 5432,
                role: Role::Primary,
                ..Default::default()
            },
            Database {
                name: "dest_db".to_string(),
                host: "localhost".to_string(),
                port: 5433,
                role: Role::Primary,
                ..Default::default()
            },
        ];

        config.mirroring = vec![Mirroring {
            source_db: "source_db".to_string(),
            destination_db: "dest_db".to_string(),
            queue_length: Some(256),
            exposure: Some(0.5),
            ..Default::default()
        }];

        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user1".to_string(),
                    database: "source_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user1".to_string(),
                    database: "dest_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Verify mirror config exists and has custom values
        let mirror_config = databases.mirror_config("source_db", "dest_db");
        assert!(
            mirror_config.is_some(),
            "Mirror config should be precomputed"
        );
        let config = mirror_config.unwrap();
        assert_eq!(
            config.queue_length, 256,
            "Custom queue length should be used"
        );
        assert_eq!(config.exposure, 0.5, "Custom exposure should be used");

        // Non-existent mirror config should return None
        let no_config = databases.mirror_config("source_db", "non_existent");
        assert!(
            no_config.is_none(),
            "Non-existent mirror config should return None"
        );
    }

    #[test]
    fn test_mirror_config_with_global_defaults() {
        // Test that global defaults are used when mirror-specific values aren't provided
        let mut config = Config::default();
        config.general.mirror_queue = 150;
        config.general.mirror_exposure = 0.9;

        config.databases = vec![
            Database {
                name: "db1".to_string(),
                host: "localhost".to_string(),
                port: 5432,
                role: Role::Primary,
                ..Default::default()
            },
            Database {
                name: "db2".to_string(),
                host: "localhost".to_string(),
                port: 5433,
                role: Role::Primary,
                ..Default::default()
            },
        ];

        // Mirror config without custom values - should use defaults
        config.mirroring = vec![Mirroring {
            source_db: "db1".to_string(),
            destination_db: "db2".to_string(),
            ..Default::default()
        }];

        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user".to_string(),
                    database: "db1".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user".to_string(),
                    database: "db2".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        let mirror_config = databases.mirror_config("db1", "db2");
        assert!(
            mirror_config.is_some(),
            "Mirror config should be precomputed"
        );
        let config = mirror_config.unwrap();
        assert_eq!(
            config.queue_length, 150,
            "Global default queue length should be used"
        );
        assert_eq!(
            config.exposure, 0.9,
            "Global default exposure should be used"
        );
    }

    #[test]
    fn test_mirror_config_partial_overrides() {
        // Test that we can override just queue or just exposure
        let mut config = Config::default();
        config.general.mirror_queue = 100;
        config.general.mirror_exposure = 1.0;

        config.databases = vec![
            Database {
                name: "primary".to_string(),
                host: "localhost".to_string(),
                port: 5432,
                role: Role::Primary,
                ..Default::default()
            },
            Database {
                name: "mirror1".to_string(),
                host: "localhost".to_string(),
                port: 5433,
                role: Role::Primary,
                ..Default::default()
            },
            Database {
                name: "mirror2".to_string(),
                host: "localhost".to_string(),
                port: 5434,
                role: Role::Primary,
                ..Default::default()
            },
        ];

        config.mirroring = vec![
            Mirroring {
                source_db: "primary".to_string(),
                destination_db: "mirror1".to_string(),
                queue_length: Some(200), // Override queue only
                ..Default::default()
            },
            Mirroring {
                source_db: "primary".to_string(),
                destination_db: "mirror2".to_string(),
                exposure: Some(0.25), // Override exposure only
                ..Default::default()
            },
        ];

        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user".to_string(),
                    database: "primary".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user".to_string(),
                    database: "mirror1".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user".to_string(),
                    database: "mirror2".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Check mirror1 config - custom queue, default exposure
        let mirror1_config = databases.mirror_config("primary", "mirror1").unwrap();
        assert_eq!(
            mirror1_config.queue_length, 200,
            "Custom queue length should be used"
        );
        assert_eq!(
            mirror1_config.exposure, 1.0,
            "Default exposure should be used"
        );

        // Check mirror2 config - default queue, custom exposure
        let mirror2_config = databases.mirror_config("primary", "mirror2").unwrap();
        assert_eq!(
            mirror2_config.queue_length, 100,
            "Default queue length should be used"
        );
        assert_eq!(
            mirror2_config.exposure, 0.25,
            "Custom exposure should be used"
        );
    }

    #[test]
    fn test_invalid_mirror_not_precomputed() {
        // Test that invalid mirror configs (user mismatch) are not precomputed
        let config = Config {
            databases: vec![
                Database {
                    name: "source".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "dest".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            mirroring: vec![Mirroring {
                source_db: "source".to_string(),
                destination_db: "dest".to_string(),
                queue_length: Some(256),
                exposure: Some(0.5),
                ..Default::default()
            }],
            ..Default::default()
        };

        // Create user mismatch - user1 for source, user2 for dest
        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user1".to_string(),
                    database: "source".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "user2".to_string(), // Different user!
                    database: "dest".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Should not have precomputed this invalid config
        let mirror_config = databases.mirror_config("source", "dest");
        assert!(
            mirror_config.is_none(),
            "Invalid mirror config should not be precomputed"
        );
    }

    #[test]
    fn test_mirror_config_no_users() {
        // Test that mirror configs without any users are not precomputed
        let mut config = Config::default();
        config.general.mirror_queue = 100;
        config.general.mirror_exposure = 0.8;

        config.databases = vec![
            Database {
                name: "source_db".to_string(),
                host: "localhost".to_string(),
                port: 5432,
                role: Role::Primary,
                ..Default::default()
            },
            Database {
                name: "dest_db".to_string(),
                host: "localhost".to_string(),
                port: 5433,
                role: Role::Primary,
                ..Default::default()
            },
        ];

        // Configure mirroring
        config.mirroring = vec![Mirroring {
            source_db: "source_db".to_string(),
            destination_db: "dest_db".to_string(),
            queue_length: Some(256),
            exposure: Some(0.5),
            ..Default::default()
        }];

        // No users at all
        let users = crate::config::Users {
            users: vec![],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config: config.clone(),
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Mirror config should not be precomputed when there are no users
        let mirror_config = databases.mirror_config("source_db", "dest_db");
        assert!(
            mirror_config.is_none(),
            "Mirror config should not be precomputed when no users exist"
        );

        // Now test with users for only one database
        let users_partial = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user1".to_string(),
                    database: "source_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                // No user for dest_db!
            ],
            ..Default::default()
        };

        let databases_partial = from_config(&ConfigAndUsers {
            config: config.clone(),
            users: users_partial,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Mirror config should not be precomputed when destination has no users
        let mirror_config_partial = databases_partial.mirror_config("source_db", "dest_db");
        assert!(
            mirror_config_partial.is_none(),
            "Mirror config should not be precomputed when destination has no users"
        );

        // Test the opposite - users only for destination
        let users_dest_only = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "user1".to_string(),
                    database: "dest_db".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                // No user for source_db!
            ],
            ..Default::default()
        };

        let databases_dest_only = from_config(&ConfigAndUsers {
            config,
            users: users_dest_only,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Mirror config should not be precomputed when source has no users
        let mirror_config_dest_only = databases_dest_only.mirror_config("source_db", "dest_db");
        assert!(
            mirror_config_dest_only.is_none(),
            "Mirror config should not be precomputed when source has no users"
        );
    }

    #[test]
    fn test_user_all_databases_creates_pools_for_all_dbs() {
        let config = Config {
            databases: vec![
                Database {
                    name: "db1".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db2".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db3".to_string(),
                    host: "localhost".to_string(),
                    port: 5434,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let users = crate::config::Users {
            users: vec![crate::config::User {
                name: "admin_user".to_string(),
                all_databases: true,
                password: Some("pass".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // User should have pools for all three databases
        assert!(
            databases.cluster(("admin_user", "db1")).is_ok(),
            "admin_user should have access to db1"
        );
        assert!(
            databases.cluster(("admin_user", "db2")).is_ok(),
            "admin_user should have access to db2"
        );
        assert!(
            databases.cluster(("admin_user", "db3")).is_ok(),
            "admin_user should have access to db3"
        );

        // Verify exactly 3 pools were created
        assert_eq!(databases.all().len(), 3);
    }

    #[test]
    fn test_user_multiple_databases_creates_pools_for_specified_dbs() {
        let config = Config {
            databases: vec![
                Database {
                    name: "db1".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db2".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db3".to_string(),
                    host: "localhost".to_string(),
                    port: 5434,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let users = crate::config::Users {
            users: vec![crate::config::User {
                name: "limited_user".to_string(),
                databases: vec!["db1".to_string(), "db3".to_string()],
                password: Some("pass".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // User should have pools for db1 and db3 only
        assert!(
            databases.cluster(("limited_user", "db1")).is_ok(),
            "limited_user should have access to db1"
        );
        assert!(
            databases.cluster(("limited_user", "db3")).is_ok(),
            "limited_user should have access to db3"
        );
        assert!(
            databases.cluster(("limited_user", "db2")).is_err(),
            "limited_user should NOT have access to db2"
        );

        // Verify exactly 2 pools were created
        assert_eq!(databases.all().len(), 2);
    }

    #[test]
    fn test_all_databases_takes_priority_over_databases_list() {
        let config = Config {
            databases: vec![
                Database {
                    name: "db1".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db2".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db3".to_string(),
                    host: "localhost".to_string(),
                    port: 5434,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // User has both all_databases=true AND specific databases set
        let users = crate::config::Users {
            users: vec![crate::config::User {
                name: "mixed_user".to_string(),
                all_databases: true,
                databases: vec!["db1".to_string()], // Should be ignored
                password: Some("pass".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // all_databases should take priority - user gets all 3 databases
        assert!(
            databases.cluster(("mixed_user", "db1")).is_ok(),
            "mixed_user should have access to db1"
        );
        assert!(
            databases.cluster(("mixed_user", "db2")).is_ok(),
            "mixed_user should have access to db2"
        );
        assert!(
            databases.cluster(("mixed_user", "db3")).is_ok(),
            "mixed_user should have access to db3"
        );

        assert_eq!(databases.all().len(), 3);
    }

    #[test]
    fn test_new_pool_returns_none_for_nonexistent_database() {
        let config = Config::default(); // No databases configured

        let user = crate::config::User {
            name: "test_user".to_string(),
            database: "nonexistent_db".to_string(),
            password: Some("pass".to_string()),
            ..Default::default()
        };

        let result = new_pool(
            &user,
            &config,
            SchemaCache::default(),
            &config.omnisharded_tables(),
            &config.sharded_mappings(),
            &config.sharded_schemas(),
            &config.databases(),
        );
        assert!(
            result.is_none(),
            "new_pool should return None when database doesn't exist"
        );
    }

    #[test]
    fn test_user_with_single_database_creates_one_pool() {
        let config = Config {
            databases: vec![
                Database {
                    name: "db1".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db2".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let users = crate::config::Users {
            users: vec![crate::config::User {
                name: "single_db_user".to_string(),
                database: "db1".to_string(),
                password: Some("pass".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        assert!(
            databases.cluster(("single_db_user", "db1")).is_ok(),
            "single_db_user should have access to db1"
        );
        assert!(
            databases.cluster(("single_db_user", "db2")).is_err(),
            "single_db_user should NOT have access to db2"
        );

        assert_eq!(databases.all().len(), 1);
    }

    #[test]
    fn test_multiple_users_with_different_database_access() {
        let config = Config {
            databases: vec![
                Database {
                    name: "db1".to_string(),
                    host: "localhost".to_string(),
                    port: 5432,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db2".to_string(),
                    host: "localhost".to_string(),
                    port: 5433,
                    role: Role::Primary,
                    ..Default::default()
                },
                Database {
                    name: "db3".to_string(),
                    host: "localhost".to_string(),
                    port: 5434,
                    role: Role::Primary,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let users = crate::config::Users {
            users: vec![
                crate::config::User {
                    name: "admin".to_string(),
                    all_databases: true,
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "limited".to_string(),
                    databases: vec!["db1".to_string(), "db2".to_string()],
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
                crate::config::User {
                    name: "single".to_string(),
                    database: "db3".to_string(),
                    password: Some("pass".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Admin has all 3 databases
        assert!(databases.cluster(("admin", "db1")).is_ok());
        assert!(databases.cluster(("admin", "db2")).is_ok());
        assert!(databases.cluster(("admin", "db3")).is_ok());

        // Limited has db1 and db2
        assert!(databases.cluster(("limited", "db1")).is_ok());
        assert!(databases.cluster(("limited", "db2")).is_ok());
        assert!(databases.cluster(("limited", "db3")).is_err());

        // Single has only db3
        assert!(databases.cluster(("single", "db1")).is_err());
        assert!(databases.cluster(("single", "db2")).is_err());
        assert!(databases.cluster(("single", "db3")).is_ok());

        // Total pools: admin(3) + limited(2) + single(1) = 6
        assert_eq!(databases.all().len(), 6);
    }

    #[test]
    fn test_databases_list_with_nonexistent_database_skipped() {
        let config = Config {
            databases: vec![Database {
                name: "db1".to_string(),
                host: "localhost".to_string(),
                port: 5432,
                role: Role::Primary,
                ..Default::default()
            }],
            ..Default::default()
        };

        // User requests access to both existing and non-existing databases
        let users = crate::config::Users {
            users: vec![crate::config::User {
                name: "test_user".to_string(),
                databases: vec!["db1".to_string(), "nonexistent".to_string()],
                password: Some("pass".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let databases = from_config(&ConfigAndUsers {
            config,
            users,
            config_path: std::path::PathBuf::new(),
            users_path: std::path::PathBuf::new(),
            ..Default::default()
        });

        // Should only create pool for db1, nonexistent is silently skipped
        assert!(databases.cluster(("test_user", "db1")).is_ok());
        assert!(databases.cluster(("test_user", "nonexistent")).is_err());

        assert_eq!(databases.all().len(), 1);
    }

    /// PostgreSQL folds unquoted identifiers to lower case, so the parser
    /// hands the router `orders` for `FROM Orders`. Identifiers configured
    /// in `pgdog.toml` must be folded the same way, otherwise they never
    /// match and the table silently isn't sharded.
    #[test]
    fn test_unquoted_config_identifiers_are_folded() {
        let config = ShardedTableConfig {
            database: "pgdog".into(),
            name: Some("Orders".into()),
            schema: Some("Public".into()),
            column: "Tenant_Id".into(),
            ..Default::default()
        };

        let resolved = resolve_sharded_table(&config, &IndexMap::new(), 2);

        assert_eq!(resolved.name.as_deref(), Some("orders"));
        assert_eq!(resolved.schema.as_deref(), Some("public"));
        assert_eq!(resolved.column, "tenant_id");
    }

    /// Quoted identifiers keep their case, and the surrounding quotes are
    /// not part of the identifier itself.
    #[test]
    fn test_quoted_config_identifiers_preserve_case() {
        let config = ShardedTableConfig {
            database: "pgdog".into(),
            name: Some(r#""Orders""#.into()),
            schema: Some(r#""Public""#.into()),
            column: r#""Tenant_Id""#.into(),
            ..Default::default()
        };

        let resolved = resolve_sharded_table(&config, &IndexMap::new(), 2);

        assert_eq!(resolved.name.as_deref(), Some("Orders"));
        assert_eq!(resolved.schema.as_deref(), Some("Public"));
        assert_eq!(resolved.column, "Tenant_Id");
    }

    #[tokio::test]
    async fn test_cutover_swaps_back_on_the_second_call() {
        use pgdog_config::User as ConfigUser;

        let mut config = ConfigAndUsers::default();
        config.config.databases.push(Database {
            name: "single".into(),
            host: "127.0.0.1".into(),
            port: 5432,
            ..Default::default()
        });
        for shard in 0..2 {
            config.config.databases.push(Database {
                name: "sharded".into(),
                host: "127.0.0.1".into(),
                port: 5432,
                database_name: Some(format!("shard_{shard}")),
                shard,
                ..Default::default()
            });
        }
        for database in ["single", "sharded"] {
            let mut user = ConfigUser::new("pgdog", "pgdog", database);
            user.schema_admin = true;
            config.users.users.push(user);
        }
        crate::config::set(config).unwrap();
        init().unwrap();

        let shards = |database: &str| databases().schema_owner(database).unwrap().shards().len();

        assert_eq!((shards("single"), shards("sharded")), (1, 2));

        cutover("single", "sharded").await.unwrap();
        assert_eq!((shards("single"), shards("sharded")), (2, 1));

        cutover("single", "sharded").await.unwrap();
        assert_eq!((shards("single"), shards("sharded")), (1, 2));
    }
}
