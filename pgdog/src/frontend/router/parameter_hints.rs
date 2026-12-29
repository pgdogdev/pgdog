use pgdog_config::Role;

use super::parser::Error;
use crate::{
    backend::ShardingSchema,
    frontend::router::{
        parser::{Schema, Shard, ShardWithPriority, ShardsWithPriority, ee::ParserHooks},
        sharding::{
            PendingLookup, ResolvedLookups, SchemaSharder, ShardOrLookup,
            lookup::shard_for_bare_key,
        },
    },
    parameters::{KnownParameter, ParameterStore, ParameterValue},
};

/// `SET pgdog.shard` — pin queries to an explicit shard number.
pub(crate) const PGDOG_SHARD: &str = KnownParameter::PgdogShard.name();
/// `SET pgdog.sharding_key` — pin queries to the shard a key resolves to.
pub(crate) const PGDOG_SHARDING_KEY: &str = KnownParameter::PgdogShardingKey.name();
/// Connection pinning.
pub(crate) const PGDOG_PIN: &str = "pgdog.pin";

#[derive(Debug, Clone, Default)]
pub(crate) struct ParameterHints<'a> {
    pub(crate) search_path: Option<&'a ParameterValue>,
    pub(crate) pgdog_shard: Option<&'a ParameterValue>,
    pub(crate) pgdog_sharding_key: Option<&'a ParameterValue>,
    pub(crate) pgdog_role: Option<&'a ParameterValue>,
    pub(crate) pgdog_txn_marker: Option<&'a ParameterValue>,
    hooks: ParserHooks,
}

impl<'a> From<&'a ParameterStore> for ParameterHints<'a> {
    fn from(value: &'a ParameterStore) -> Self {
        Self {
            search_path: value.search_path(),
            pgdog_shard: value.get_known(KnownParameter::PgdogShard),
            pgdog_role: value.get_known(KnownParameter::PgdogRole),
            pgdog_sharding_key: value.get_known(KnownParameter::PgdogShardingKey),
            pgdog_txn_marker: value.get_known(KnownParameter::PgdogTransactionMarker),
            hooks: ParserHooks::default(),
        }
    }
}

impl ParameterHints<'_> {
    /// Compute shard from parameters.
    pub(crate) fn compute_shard(
        &self,
        shards: &mut ShardsWithPriority,
        pending_lookups: &mut Vec<PendingLookup>,
        resolved: &ResolvedLookups,
        sharding_schema: &ShardingSchema,
    ) -> Result<(), Error> {
        let mut schema_sharder = SchemaSharder::default();

        if let Some(ParameterValue::String(val)) = self.pgdog_shard
            && let Ok(shard) = val.parse()
        {
            let shard = Shard::Direct(shard);
            self.hooks.record_set_shard(&shard);
            shards.push(ShardWithPriority::new_set(shard));
        }
        if let Some(ParameterValue::String(val)) = self.pgdog_sharding_key {
            if sharding_schema.schemas.is_empty() {
                match shard_for_bare_key(val.as_str(), sharding_schema, Some(resolved))? {
                    ShardOrLookup::Shard(shard) => {
                        self.hooks.record_set_sharding_key(&shard, val);
                        shards.push(ShardWithPriority::new_set(shard));
                    }
                    // The key missed the lookup cache. The query engine
                    // resolves it and routes the query again; that pass
                    // hits the cache and computes the shard.
                    ShardOrLookup::Lookup(pending) => {
                        pending_lookups.push(pending);
                    }
                }
            } else {
                schema_sharder.resolve(Some(Schema::from(val.as_str())), &sharding_schema.schemas);

                if let Some((shard, schema)) = schema_sharder.get() {
                    self.hooks.record_sharded_schema(&shard, schema);
                    shards.push(ShardWithPriority::new_set(shard));
                }
            }
        }
        if let Some(search_path) = self.search_path {
            for schema in search_path.as_slice() {
                let schema = Schema::from(schema.as_str());
                schema_sharder.resolve(Some(schema), &sharding_schema.schemas);
            }

            if let Some((shard, schema)) = schema_sharder.get() {
                self.hooks.record_sharded_schema(&shard, schema);
                shards.push(ShardWithPriority::new_search_path(shard, schema));
            }
        }
        Ok(())
    }

    /// Get a custom backend label from the role parameter.
    pub(crate) fn compute_label(&self) -> Option<&str> {
        let value = self.pgdog_role?.as_str()?;
        if matches!(value, "" | "primary" | "replica") || value.chars().any(char::is_whitespace) {
            return None;
        }
        Some(value)
    }

    /// Compute role from parameter value.
    pub(crate) fn compute_role(&self) -> Option<Role> {
        let role = match self.pgdog_role {
            Some(ParameterValue::String(val)) => match val.as_str() {
                "replica" => Some(Role::Replica),
                "primary" => Some(Role::Primary),
                _ => None,
            },

            _ => None,
        };

        if let Some(role) = &role {
            self.hooks.record_set_role(role);
        }

        role
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::replication::ShardedSchemas;
    use pgdog_config::sharding::ShardedSchema;

    fn make_sharding_schema(schemas: &[(&str, usize)]) -> ShardingSchema {
        let sharded_schemas: Vec<ShardedSchema> = schemas
            .iter()
            .map(|(name, shard)| ShardedSchema {
                database: "test".to_string(),
                name: Some(name.to_string()),
                shard: *shard,
                all: false,
            })
            .collect();

        ShardingSchema {
            shards: schemas.len(),
            schemas: ShardedSchemas::new(sharded_schemas),
            ..Default::default()
        }
    }

    #[test]
    fn test_sharding_key_with_schema_name() {
        let sharding_schema = make_sharding_schema(&[("sales", 1)]);

        let sharding_key = ParameterValue::String("sales".to_string());
        let hints = ParameterHints {
            pgdog_sharding_key: Some(&sharding_key),
            ..Default::default()
        };

        let mut shards = ShardsWithPriority::default();
        hints
            .compute_shard(
                &mut shards,
                &mut Vec::new(),
                &ResolvedLookups::default(),
                &sharding_schema,
            )
            .unwrap();

        let result = shards.shard();
        assert_eq!(*result, Shard::Direct(1));
    }

    #[test]
    fn test_sharding_key_takes_priority_over_search_path() {
        let sharding_schema = make_sharding_schema(&[("sales", 0), ("inventory", 1)]);

        let sharding_key = ParameterValue::String("sales".to_string());
        let search_path = ParameterValue::String("inventory".to_string());
        let hints = ParameterHints {
            search_path: Some(&search_path),
            pgdog_sharding_key: Some(&sharding_key),
            ..Default::default()
        };

        let mut shards = ShardsWithPriority::default();
        hints
            .compute_shard(
                &mut shards,
                &mut Vec::new(),
                &ResolvedLookups::default(),
                &sharding_schema,
            )
            .unwrap();

        let result = shards.shard();
        assert_eq!(*result, Shard::Direct(0));
    }
}
