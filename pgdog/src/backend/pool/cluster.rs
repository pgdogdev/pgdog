//! A collection of replicas and a primary.

use futures::future::try_join_all;
use getset::{CloneGetters, CopyGetters, Getters};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use pgdog_config::AuthType;
use pgdog_config::{
    LoadSchema, PreparedStatementsLevel, QueryParser, QueryParserLevel, Rewrite, RewriteMode,
    users::PasswordKind, virtual_users::VirtualUser,
};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

use crate::backend::schema::SchemaCache;
use crate::backend::server::ServerRequest;
use crate::{
    backend::{
        Schema, ShardedTables, databases::User as DatabaseUser, replication::ShardedSchemas,
    },
    config::{
        ConnectionRecovery, MultiTenant, PoolerMode, ReadWriteSplit, ReadWriteStrategy, User,
    },
    frontend::{ClientRequest, RegexParser, router::round_robin},
    net::{
        bind::Parameter as BindParameter, messages::DataRow, messages::FrontendPid,
        parameter::ParameterValue,
    },
    parameters::KnownParameter,
};

use super::{
    Address, CanonicalOids, ClusterFailoverSignalWatcher, ClusterMetrics, Config, Error, Guard,
    LbRequest, Shard, ShardConfig,
};
use crate::config::LoadBalancingStrategy;
use launch::Readiness;

mod config;
mod launch;
mod pool_config;
mod schema_loader;
mod shard_config;
mod sharding_schema;

pub(crate) use config::ClusterConfig;
pub(crate) use pool_config::PoolConfig;
pub(crate) use schema_loader::SchemaLoader;
pub(crate) use shard_config::ClusterShardConfig;
pub(crate) use sharding_schema::ShardingSchema;

/// A collection of sharded replicas and primaries
/// belonging to the same database cluster.
/// Mapped to a singular `User`, see "databases: HashMap<User, Cluster>" in backend/databases.rs
#[derive(Clone, Debug, CloneGetters, CopyGetters, Getters)]
#[cfg_attr(test, derive(Default))]
pub(crate) struct Cluster {
    #[getset(get_clone = "pub(crate)")]
    identifier: Arc<DatabaseUser>,
    #[getset(get = "pub(crate)")]
    shards: Vec<Shard>,
    passwords: Vec<PasswordKind>,
    /// Get pooler mode.
    #[getset(get_copy = "pub(crate)")]
    pooler_mode: PoolerMode,
    /// Get all data required for sharding.
    #[getset(get = "pub(crate)")]
    sharding_schema: ShardingSchema,
    /// Multi-tenant config.
    #[getset(get = "pub(crate)")]
    multi_tenant: Option<MultiTenant>,
    #[getset(get = "pub(crate)")]
    read_write_strategy: ReadWriteStrategy,
    rw_split: ReadWriteSplit,
    /// This database/user pair is responsible for schema management.
    #[getset(get_copy = "pub(crate)")]
    schema_admin: bool,
    #[getset(get_clone = "pub(crate)")]
    stats: Arc<Mutex<ClusterMetrics>>,
    /// Cross-shard queries disabled for this cluster.
    #[getset(get_copy = "pub(crate)")]
    cross_shard_disabled: bool,
    /// Two-phase commit enabled.
    #[getset(get_copy = "pub(crate)")]
    two_phase_commit: bool,
    two_phase_commit_auto: bool,
    readiness: Arc<Readiness>,
    #[getset(get = "pub(crate)")]
    prepared_statements: PreparedStatementsLevel,
    #[getset(get_copy = "pub(crate)")]
    dry_run: bool,
    #[getset(get_copy = "pub(crate)")]
    expanded_explain: bool,
    #[getset(get_copy = "pub(crate)")]
    query_parser: QueryParserLevel,
    #[getset(get = "pub(crate)")]
    client_connection_recovery: ConnectionRecovery,
    reload_schema_on_ddl: bool,
    load_schema: LoadSchema,
    /// How many parallel COPY commands can we run to re-shard this cluster.
    #[getset(get_copy = "pub(crate)")]
    resharding_parallel_copies: usize,
    /// Maximum retries for a per-table copy during resharding.
    #[getset(get_copy = "pub(crate)")]
    resharding_copy_retry_max_attempts: usize,
    /// Base delay between table copy retry attempts. Doubles each attempt, capped at 32×.
    #[getset(get = "pub(crate)")]
    resharding_copy_retry_min_delay: Duration,
    /// Maximum consecutive replication-subscriber errors before the error is propagated.
    /// `0` means retry indefinitely.
    #[getset(get_copy = "pub(crate)")]
    resharding_replication_retry_max_attempts: usize,
    /// Base delay between replication-subscriber retry attempts.
    #[getset(get_copy = "pub(crate)")]
    resharding_replication_retry_min_delay: Duration,
    /// How long a sharding key lookup query can run before the statement waiting on it fails.
    #[getset(get_copy = "pub(crate)")]
    sharding_lookup_timeout: Duration,
    regex_parser: RegexParser,
    #[getset(get = "pub(crate)")]
    identity: Option<String>,
    /// This user must present a client TLS certificate when connecting over TLS.
    #[getset(get_copy = "pub(crate)")]
    tls_client_certificate_required: bool,
    #[debug(skip)]
    schema_loader: Box<dyn SchemaLoader>,
    canonical_oids: Option<Arc<CanonicalOids>>,
    read_only: bool,
    failover_signal: ClusterFailoverSignalWatcher,
    #[getset(get_clone = "pub(crate)")]
    cancellation_token: CancellationToken,
    /// Get auth algorithm used by clients to connect.
    #[getset(get = "pub(crate)")]
    auth_type: AuthType,
    #[getset(get = "pub(crate)")]
    virtual_role: Option<String>,
}

impl Cluster {
    /// Create new cluster of shards.
    pub(crate) fn new(config: ClusterConfig) -> Self {
        let ClusterConfig {
            name,
            shards,
            lb_strategy,
            user,
            passwords,
            pooler_mode,
            sharded_tables,
            multi_tenant,
            rw_strategy: read_write_strategy,
            rw_split,
            schema_admin,
            cross_shard_disabled,
            two_pc,
            two_pc_auto,
            sharded_schemas,
            rewrite,
            prepared_statements,
            dry_run,
            expanded_explain,
            query_parser,
            client_connection_recovery,
            lsn_check_interval,
            log_min_duration_parse,
            log_query_sample_length,
            reload_schema_on_ddl,
            load_schema,
            resharding_parallel_copies,
            resharding_copy_retry_max_attempts,
            resharding_copy_retry_min_delay,
            resharding_replication_retry_max_attempts,
            resharding_replication_retry_min_delay,
            sharding_lookup_timeout,
            regex_parser_limit,
            pub_sub_enabled,
            identity,
            tls_client_certificate_required,
            schema_cache,
            canonicalize_oids,
            read_only,
            auth_type,
        } = config;

        let identifier = Arc::new(DatabaseUser {
            user: user.to_owned(),
            database: name.to_owned(),
        });
        let canonical_oids = canonicalize_oids.then(|| schema_cache.canonical_oids(name));

        let stats = Arc::new(Mutex::new(ClusterMetrics {
            lookup: sharded_tables.lookup_cache().stats().clone(),
            ..Default::default()
        }));

        let shard_pools = shards
            .iter()
            .enumerate()
            .map(|(number, config)| {
                Shard::new(ShardConfig {
                    number,
                    primary: config.primary.as_ref(),
                    replicas: &config.replicas,
                    lb_strategy,
                    rw_split,
                    identifier: identifier.clone(),
                    lsn_check_interval,
                    pub_sub_enabled,
                    schema_cache: schema_cache.clone(),
                })
            })
            .collect::<Vec<_>>();

        let failover_signal = ClusterFailoverSignalWatcher::new(&shard_pools);

        Self {
            identifier: identifier.clone(),
            shards: shard_pools,
            passwords,
            pooler_mode,
            sharding_schema: ShardingSchema {
                shards: shards.len(),
                tables: sharded_tables,
                schemas: sharded_schemas,
                rewrite: rewrite.clone(),
                log_min_duration_parse,
                log_query_sample_length,
            },
            multi_tenant: multi_tenant.clone(),
            read_write_strategy,
            rw_split,
            schema_admin,
            stats,
            cross_shard_disabled,
            two_phase_commit: two_pc && shards.len() > 1,
            two_phase_commit_auto: two_pc_auto && shards.len() > 1,
            readiness: Arc::new(Readiness::default()),
            prepared_statements: *prepared_statements,
            dry_run,
            expanded_explain,
            query_parser,
            client_connection_recovery,
            reload_schema_on_ddl,
            load_schema,
            resharding_parallel_copies,
            resharding_copy_retry_max_attempts,
            resharding_copy_retry_min_delay: Duration::from_millis(resharding_copy_retry_min_delay),
            resharding_replication_retry_max_attempts,
            resharding_replication_retry_min_delay: Duration::from_millis(
                resharding_replication_retry_min_delay,
            ),
            sharding_lookup_timeout: Duration::from_millis(sharding_lookup_timeout),
            regex_parser: RegexParser::new(regex_parser_limit, query_parser),
            identity: identity.clone(),
            tls_client_certificate_required,
            schema_loader: Box::new(schema_loader::FromServer),
            canonical_oids,
            read_only,
            failover_signal,
            cancellation_token: Default::default(),
            auth_type,
            virtual_role: None,
        }
    }

    /// Terminates all active connections for the `Cluster`
    /// and marks all `Pool`s as offline to refuse future connections.
    pub(crate) fn terminate_active_connections(&self) {
        for shard in self.shards() {
            for pool in shard.pools() {
                pool.set_offline();
            }
        }
        self.cancellation_token.cancel();
    }

    /// Change config to work with logical replication streaming.
    pub(crate) fn logical_stream(&self) -> Self {
        let mut cluster = self.clone();
        // Disable rewrites, we are only sending valid statements.
        let rewrite = &mut cluster.sharding_schema.rewrite;
        rewrite.enabled = false;
        rewrite.shard_key = RewriteMode::Ignore;
        rewrite.split_inserts = RewriteMode::Ignore;
        rewrite.non_deterministic_functions = RewriteMode::Ignore;
        cluster
    }

    /// Get a connection to a primary of the given shard.
    pub(crate) async fn primary(
        &self,
        shard: usize,
        request: &LbRequest<'_>,
    ) -> Result<Guard, Error> {
        #[allow(clippy::unnecessary_lazy_evaluations)]
        let shard = self
            .shards
            .get(shard)
            .ok_or_else(|| Error::NoShard(shard))?;
        shard.primary(request).await
    }

    /// Get a connection to a replica of the given shard.
    pub(crate) async fn replica(
        &self,
        shard: usize,
        request: &LbRequest<'_>,
    ) -> Result<Guard, Error> {
        #[allow(clippy::unnecessary_lazy_evaluations)]
        let shard = self
            .shards
            .get(shard)
            .ok_or_else(|| Error::NoShard(shard))?;
        shard.replica(request).await
    }

    /// The two clusters have the same databases.
    pub(crate) fn can_move_conns_to(&self, other: &Cluster) -> bool {
        self.shards.len() == other.shards.len()
    }

    /// Move connections from cluster to another, saving them.
    /// Returns true if any `Pool`s were moved.
    pub(crate) fn move_conns_to(&self, other: &Cluster) -> Result<bool, Error> {
        let mut moved = false;

        for (from, to) in self.shards.iter().zip(other.shards.iter()) {
            moved |= from.move_conns_to(to)?;
        }

        Ok(moved)
    }

    /// Cancel a query executed by one of the shards.
    pub(crate) async fn cancel(&self, id: FrontendPid) -> Result<(), super::super::Error> {
        for shard in &self.shards {
            shard.cancel(id).await?;
        }

        Ok(())
    }

    /// The database's default `TimeZone`
    pub(crate) fn default_timezone(&self) -> Option<&ParameterValue> {
        self.shards
            .iter()
            .flat_map(|shard| shard.pool_iter())
            .find_map(|pool| pool.cached_params()?.get_known(KnownParameter::TimeZone))
    }

    pub(crate) fn passwords(&self) -> &[PasswordKind] {
        &self.passwords
    }

    /// Share the parent's backend pools and apply any virtual-user password overrides.
    pub(crate) fn for_virtual_user(&self, user: &VirtualUser, parent: &User) -> Self {
        let mut cluster = self.clone();
        cluster.passwords = user.hydrate(parent);
        cluster.virtual_role = Some(user.name.clone());
        cluster
    }

    /// User name.
    pub(crate) fn user_name(&self) -> &str {
        &self.identifier.user
    }

    /// Cluster name (database name).
    pub(crate) fn database_name(&self) -> &str {
        &self.identifier.database
    }

    // Get sharded tables if any.
    pub(crate) fn sharded_tables(&self) -> &ShardedTables {
        &self.sharding_schema.tables
    }

    /// Get query rewrite config.
    pub(crate) fn rewrite(&self) -> &Rewrite {
        &self.sharding_schema.rewrite
    }

    /// A cluster is read_only if zero shards have a primary,
    /// or if `read_only` for the corresponding `User` is set to true.
    pub(crate) fn read_only(&self) -> bool {
        if self.read_only {
            return true;
        }

        for shard in &self.shards {
            if shard.has_primary() {
                return false;
            }
        }

        true
    }

    /// This cluster is write_only if zero shards have a replica.
    pub(crate) fn write_only(&self) -> bool {
        for shard in &self.shards {
            if shard.has_replicas() {
                return false;
            }
        }

        true
    }

    /// Change schema owner attribute.
    pub(crate) fn toggle_schema_admin(&mut self, owner: bool) {
        self.schema_admin = owner;
    }

    /// We'll need the query router to figure out
    /// where a query should go.
    pub(crate) fn router_needed(&self) -> bool {
        !(self.shards().len() == 1 && (self.read_only() || self.write_only()))
    }

    /// Use the query parser.
    pub(crate) fn use_query_parser(&self, request: &ClientRequest) -> bool {
        match self.query_parser() {
            QueryParserLevel::Off => false,
            QueryParserLevel::On => true,
            QueryParserLevel::SessionControl | QueryParserLevel::SessionControlAndLocks => {
                self.regex_parser.use_parser(request)
            }
            QueryParserLevel::Auto => {
                self.multi_tenant().is_some()
                    || self.router_needed()
                    || self.dry_run()
                    || self.prepared_statements() == &PreparedStatementsLevel::Full
                    || self.regex_parser.use_parser(request)
            }
        }
    }

    pub(crate) fn reload_schema_on_ddl(&self) -> bool {
        self.reload_schema_on_ddl && self.should_load_schema()
    }

    pub(super) fn should_load_schema(&self) -> bool {
        match self.load_schema {
            LoadSchema::On => true,
            LoadSchema::Off => false,
            LoadSchema::Auto => self.shards.len() > 1 || self.multi_tenant().is_some(),
        }
    }

    /// Get currently loaded schema from shard 0.
    pub(crate) fn schema(&self) -> Schema {
        self.loaded_schema().clone()
    }

    /// Get schema from the first shard.
    ///
    /// N.B. This assumes that all shards have the same schema,
    /// so the caller should be aware of that.
    ///
    pub(crate) fn loaded_schema(&self) -> &Schema {
        static EMPTY: Lazy<Schema> = Lazy::new(Schema::default);

        self.shards
            .first()
            .and_then(|shard| shard.loaded_schema())
            .unwrap_or(&EMPTY)
    }

    /// Route queries to the primary by default unless an explicit role hint says otherwise.
    pub(crate) fn prefer_primary(&self) -> bool {
        self.rw_split == ReadWriteSplit::PreferPrimary
    }

    /// Route qeuries to the replicas by default unless an explicit role hint says otherwise.
    pub(crate) fn prefer_replica(&self) -> bool {
        self.rw_split == ReadWriteSplit::ExcludePrimary
    }

    /// Two-phase commit transactions started automatically
    /// for single-statement cross-shard writes.
    pub(crate) fn two_pc_auto_enabled(&self) -> bool {
        self.two_phase_commit_auto && self.two_phase_commit()
    }

    /// Send a cancellation request for all running queries.
    pub(crate) async fn cancel_all(&self) -> Result<(), Error> {
        let pools: Vec<_> = self
            .shards()
            .iter()
            .flat_map(|shard| shard.pools())
            .collect();

        try_join_all(pools.iter().map(|pool| pool.cancel_all()))
            .await
            .map_err(|_| Error::FastShutdown)?;

        Ok(())
    }

    /// Run a parameterized query on one shard, picked round-robin, and
    /// return all rows. The answer is only authoritative if every shard
    /// has the same data, e.g. an omnisharded table.
    pub(crate) async fn fetch_all_round_robin<T: From<DataRow>>(
        &self,
        query: &str,
        params: &[BindParameter],
    ) -> Result<Vec<T>, crate::backend::Error> {
        #[allow(clippy::unnecessary_lazy_evaluations)]
        let shard = self
            .shards
            .get(round_robin::next(self.shards.len().max(1)))
            .ok_or_else(|| crate::backend::pool::Error::NoDatabases)?;
        let mut server = shard.primary_or_replica(&LbRequest::default()).await?;

        server
            .fetch_all(ServerRequest::parameterized(query, params))
            .await
    }

    pub(crate) fn is_canonicalizing_oids(&self) -> bool {
        self.canonical_oids.is_some()
    }

    /// Listen for failover signal from one or more shards.
    #[allow(unused)]
    pub(crate) fn failover_signal(&mut self) -> &mut ClusterFailoverSignalWatcher {
        &mut self.failover_signal
    }
}

#[cfg(test)]
mod test;
