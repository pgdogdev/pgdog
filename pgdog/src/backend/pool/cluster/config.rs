use super::*;

/// Cluster creation config.
#[derive(Debug)]
pub(crate) struct ClusterConfig<'a> {
    pub(super) name: &'a str,
    pub(super) shards: &'a [ClusterShardConfig],
    pub(super) lb_strategy: LoadBalancingStrategy,
    pub(super) user: &'a str,
    pub(super) passwords: Vec<PasswordKind>,
    pub(super) pooler_mode: PoolerMode,
    pub(super) sharded_tables: ShardedTables,
    pub(super) multi_tenant: &'a Option<MultiTenant>,
    pub(super) rw_strategy: ReadWriteStrategy,
    pub(super) rw_split: ReadWriteSplit,
    pub(super) schema_admin: bool,
    pub(super) cross_shard_disabled: bool,
    pub(super) two_pc: bool,
    pub(super) two_pc_auto: bool,
    pub(super) sharded_schemas: ShardedSchemas,
    pub(super) rewrite: &'a Rewrite,
    pub(super) prepared_statements: &'a PreparedStatementsLevel,
    pub(super) dry_run: bool,
    pub(super) expanded_explain: bool,
    pub(super) query_parser: QueryParserLevel,
    pub(super) log_min_duration_parse: Option<Duration>,
    pub(super) log_query_sample_length: usize,
    pub(super) client_connection_recovery: ConnectionRecovery,
    pub(super) lsn_check_interval: Duration,
    pub(super) reload_schema_on_ddl: bool,
    pub(super) load_schema: LoadSchema,
    pub(super) resharding_parallel_copies: usize,
    pub(super) resharding_copy_retry_max_attempts: usize,
    pub(super) resharding_copy_retry_min_delay: u64,
    pub(super) resharding_replication_retry_max_attempts: usize,
    pub(super) resharding_replication_retry_min_delay: u64,
    pub(super) sharding_lookup_timeout: u64,
    pub(super) regex_parser_limit: usize,
    pub(super) pub_sub_enabled: bool,
    pub(super) identity: &'a Option<String>,
    pub(super) tls_client_certificate_required: bool,
    pub(super) schema_cache: SchemaCache,
    pub(super) canonicalize_oids: bool,
    pub(super) read_only: bool,
    pub(super) auth_type: AuthType,
}

impl<'a> ClusterConfig<'a> {
    /// Dependencies for creating a Cluster.
    ///
    /// TODO(lev): This is getting unruly. We may need a struct for a struct :)
    ///
    pub(crate) fn new(
        config: &'a crate::config::Config,
        user: &'a User,
        shards: &'a [ClusterShardConfig],
        sharded_tables: ShardedTables,
        sharded_schemas: ShardedSchemas,
        query_parser: QueryParser,
        schema_cache: SchemaCache,
    ) -> Self {
        let general = &config.general;
        let multi_tenant = config.multi_tenant();
        let rewrite = &config.rewrite;

        let pooler_mode = shards
            .first()
            .map(|shard| shard.pooler_mode())
            .unwrap_or(user.pooler_mode.unwrap_or(general.pooler_mode));

        Self {
            name: &user.database,
            passwords: user.passwords(),
            user: &user.name,
            pooler_mode,
            lb_strategy: general.load_balancing_strategy,
            shards,
            sharded_tables,
            multi_tenant,
            rw_strategy: general.read_write_strategy,
            rw_split: user.read_write_split.unwrap_or(general.read_write_split),
            schema_admin: user.schema_admin,
            cross_shard_disabled: user
                .cross_shard_disabled
                .unwrap_or(general.cross_shard_disabled),
            two_pc: user.two_phase_commit.unwrap_or(general.two_phase_commit),
            two_pc_auto: user
                .two_phase_commit_auto
                .unwrap_or(general.two_phase_commit_auto.unwrap_or(false)), // Disable by default.
            sharded_schemas,
            rewrite,
            prepared_statements: &general.prepared_statements,
            dry_run: general.dry_run,
            expanded_explain: general.expanded_explain,
            query_parser: query_parser.level,
            log_min_duration_parse: general.log_min_duration_parse(),
            log_query_sample_length: general.log_query_sample_length,
            client_connection_recovery: general.client_connection_recovery,
            lsn_check_interval: Duration::from_millis(general.lsn_check_interval),
            reload_schema_on_ddl: general.reload_schema_on_ddl,
            load_schema: general.load_schema,
            resharding_parallel_copies: general.resharding_parallel_copies,
            resharding_copy_retry_max_attempts: general.resharding_copy_retry_max_attempts,
            sharding_lookup_timeout: general.sharding_lookup_timeout,
            resharding_copy_retry_min_delay: general.resharding_copy_retry_min_delay,
            resharding_replication_retry_max_attempts: general
                .resharding_replication_retry_max_attempts,
            resharding_replication_retry_min_delay: general.resharding_replication_retry_min_delay,
            regex_parser_limit: general.regex_parser_limit,
            pub_sub_enabled: general.pub_sub_enabled(),
            identity: &user.identity,
            tls_client_certificate_required: user.tls_client_certificate_required.unwrap_or(true),
            schema_cache,
            canonicalize_oids: general.canonicalize_type_information,
            read_only: user.read_only.unwrap_or(false),
            auth_type: user.auth_type.unwrap_or(general.auth_type),
        }
    }
}
