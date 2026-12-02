use parking_lot::Mutex;
use std::{sync::Arc, time::Duration};

use super::{ClusterMetrics, ShardingSchema};
use pgdog_config::{ConfigAndUsers, OmnishardedTable, PoolerMode, QueryParserLevel, ShardedSchema};

use crate::backend::pool::cluster::SchemaLoader;
use crate::frontend::router::sharding::ShardedTable;
use crate::{
    backend::{
        Shard, ShardedTables,
        pool::{Address, Config, PoolConfig, ShardConfig},
        replication::ShardedSchemas,
    },
    config::{DataType, Hasher, MultiTenant, ReadWriteSplit, ReadWriteStrategy, Role, config},
    frontend::ClientRequest,
    net::Query,
};

use super::{Cluster, DatabaseUser};

impl Cluster {
    pub(crate) fn new_test(config: &ConfigAndUsers) -> Self {
        let identifier = Arc::new(DatabaseUser {
            user: "pgdog".into(),
            database: "pgdog".into(),
        });
        let primary = Some(&PoolConfig {
            address: Address::new_test(),
            config: Config::default(),
        });
        let replicas = &[PoolConfig {
            address: Address {
                configured_role: Role::Replica,
                ..Address::new_test()
            },
            config: Config::default(),
        }];

        let shards = (0..2)
            .map(|number| {
                Shard::new(ShardConfig {
                    number,
                    primary,
                    replicas,
                    identifier: identifier.clone(),
                    lsn_check_interval: Duration::MAX,
                    ..Default::default()
                })
            })
            .collect::<Vec<_>>();

        let sharded_tables = ShardedTables::new(
            vec![
                ShardedTable {
                    database: "pgdog".into(),
                    name: Some("sharded".into()),
                    column: "id".into(),
                    primary: true,
                    centroids: vec![],
                    data_type: DataType::Bigint,
                    centroid_probes: 1,
                    hasher: Hasher::Postgres,
                    ..Default::default()
                },
                ShardedTable {
                    database: "pgdog".into(),
                    name: Some("posts".into()),
                    column: "id".into(),
                    primary: true,
                    centroids: vec![],
                    data_type: DataType::Bigint,
                    centroid_probes: 1,
                    hasher: Hasher::Postgres,
                    ..Default::default()
                },
                // Duplicate-row table for FULL identity ctid-targeting tests.
                // No primary key on destination — allows identical rows.
                ShardedTable {
                    database: "pgdog".into(),
                    name: Some("full_dup_rows".into()),
                    column: "id".into(),
                    primary: true,
                    centroids: vec![],
                    data_type: DataType::Bigint,
                    centroid_probes: 1,
                    hasher: Hasher::Postgres,
                    ..Default::default()
                },
            ],
            vec![
                OmnishardedTable {
                    name: "sharded_omni".into(),
                    sticky_routing: false,
                },
                OmnishardedTable {
                    name: "sharded_omni_sticky".into(),
                    sticky_routing: true,
                },
            ],
            config.config.general.omnisharded_sticky,
            config.config.general.system_catalogs,
        );
        let stats = Arc::new(Mutex::new(ClusterMetrics {
            lookup: sharded_tables.lookup_cache().stats().clone(),
            ..Default::default()
        }));

        Cluster {
            sharding_schema: ShardingSchema {
                shards: shards.len(),
                tables: sharded_tables,
                schemas: ShardedSchemas::new(vec![
                    ShardedSchema {
                        database: "pgdog".into(),
                        name: Some("shard_0".into()),
                        shard: 0,
                        ..Default::default()
                    },
                    ShardedSchema {
                        database: "pgdog".into(),
                        name: Some("shard_1".into()),
                        shard: 1,
                        ..Default::default()
                    },
                ]),
                rewrite: config.config.rewrite.clone(),
                ..Default::default()
            },
            stats,
            shards,
            identifier,
            prepared_statements: config.config.general.prepared_statements,
            dry_run: config.config.general.dry_run,
            expanded_explain: config.config.general.expanded_explain,
            query_parser: config.config.general.query_parser,
            regex_parser: crate::frontend::RegexParser::new(
                config.config.general.regex_parser_limit,
                config.config.general.query_parser,
            ),
            two_phase_commit: config.config.general.two_phase_commit,
            sharding_lookup_timeout: Duration::from_millis(
                config.config.general.sharding_lookup_timeout,
            ),
            two_phase_commit_auto: config.config.general.two_phase_commit_auto.unwrap_or(false),
            canonical_oids: config
                .config
                .general
                .canonicalize_type_information
                .then(Default::default),
            ..Default::default()
        }
    }

    pub(crate) fn new_test_single_shard(config: &ConfigAndUsers) -> Cluster {
        let mut cluster = Self::new_test(config);
        cluster.shards.pop();
        cluster.sharding_schema.shards = cluster.shards.len();

        cluster
    }

    pub(crate) fn new_test_session_mode(config: &ConfigAndUsers) -> Cluster {
        let mut cluster = Self::new_test(config);
        cluster.pooler_mode = PoolerMode::Session;
        cluster
    }

    pub(crate) fn new_test_single_primary(config: &ConfigAndUsers) -> Cluster {
        let identifier = Arc::new(DatabaseUser {
            user: "pgdog".into(),
            database: "pgdog".into(),
        });

        Cluster {
            shards: vec![Shard::new(ShardConfig {
                primary: Some(&PoolConfig {
                    address: Address::new_test(),
                    config: Config::default(),
                }),
                identifier: identifier.clone(),
                ..Default::default()
            })],
            prepared_statements: config.config.general.prepared_statements,
            dry_run: config.config.general.dry_run,
            expanded_explain: config.config.general.expanded_explain,
            query_parser: config.config.general.query_parser,
            regex_parser: crate::frontend::RegexParser::new(
                config.config.general.regex_parser_limit,
                config.config.general.query_parser,
            ),
            sharding_schema: ShardingSchema {
                shards: 1,
                rewrite: config.config.rewrite.clone(),
                ..Default::default()
            },
            two_phase_commit: config.config.general.two_phase_commit,
            sharding_lookup_timeout: Duration::from_millis(
                config.config.general.sharding_lookup_timeout,
            ),
            two_phase_commit_auto: config.config.general.two_phase_commit_auto.unwrap_or(false),
            ..Default::default()
        }
    }

    pub(crate) fn new_test_single_replica(config: &ConfigAndUsers) -> Cluster {
        let mut cluster = Self::new_test_single_shard(config);
        let identifier = cluster.identifier.clone();
        cluster.shards[0] = Shard::new(ShardConfig {
            replicas: &[PoolConfig {
                address: Address {
                    configured_role: Role::Replica,
                    ..Address::new_test()
                },
                config: Config::default(),
            }],
            identifier,
            ..Default::default()
        });

        cluster
    }

    pub(crate) fn set_read_write_strategy(&mut self, rw_strategy: ReadWriteStrategy) {
        self.read_write_strategy = rw_strategy;
    }

    pub(crate) fn set_sharded_tables(&mut self, sharded_tables: ShardedTables) {
        self.stats.lock().lookup = sharded_tables.lookup_cache().stats().clone();
        self.sharding_schema.tables = sharded_tables;
    }

    pub(crate) fn set_sharded_schemas(&mut self, sharded_schemas: ShardedSchemas) {
        self.sharding_schema.schemas = sharded_schemas;
    }

    pub(crate) fn set_rw_split(&mut self, rw_split: ReadWriteSplit) {
        self.rw_split = rw_split;
    }
}

#[test]
fn test_load_schema_multiple_shards_empty_schemas_with_tables() {
    let config = ConfigAndUsers::default();
    let mut cluster = Cluster::new_test(&config);
    cluster.sharding_schema.schemas = ShardedSchemas::default();

    assert!(cluster.should_load_schema());
}

#[test]
fn test_load_schema_multiple_shards_with_schemas() {
    let config = ConfigAndUsers::default();
    let cluster = Cluster::new_test(&config);

    // In Auto mode with multiple shards, load_schema returns true
    assert!(cluster.should_load_schema());
}

#[test]
fn test_load_schema_multiple_shards_empty_tables() {
    let config = ConfigAndUsers::default();
    let mut cluster = Cluster::new_test(&config);
    cluster.sharding_schema.schemas = ShardedSchemas::default();
    cluster.sharding_schema.tables = ShardedTables::default();

    // In Auto mode with multiple shards, load_schema returns true
    // (sharded_schemas and sharded_tables no longer affect this decision)
    assert!(cluster.should_load_schema());
}

#[test]
fn test_load_schema_single_shard() {
    let config = ConfigAndUsers::default();
    let mut cluster = Cluster::new_test_single_shard(&config);
    cluster.sharding_schema.schemas = ShardedSchemas::default();

    assert!(!cluster.should_load_schema());
}

#[test]
fn test_load_schema_with_multi_tenant() {
    let config = ConfigAndUsers::default();
    let mut cluster = Cluster::new_test_single_shard(&config);
    cluster.multi_tenant = Some(MultiTenant {
        column: "tenant_id".into(),
    });

    assert!(cluster.should_load_schema());
}

#[test]
fn test_load_schema_multi_tenant_overrides_other_conditions() {
    let config = ConfigAndUsers::default();
    let mut cluster = Cluster::new_test(&config);
    cluster.sharding_schema.tables = ShardedTables::default();
    cluster.multi_tenant = Some(MultiTenant {
        column: "tenant_id".into(),
    });

    assert!(cluster.should_load_schema());
}

#[tokio::test]
async fn test_launch_sets_online() {
    let config = ConfigAndUsers::default();
    let cluster = Cluster::new_test(&config);

    assert!(!cluster.online());
    cluster.launch();
    assert!(cluster.online());
}

#[tokio::test]
async fn test_shutdown_sets_offline() {
    let config = ConfigAndUsers::default();
    let cluster = Cluster::new_test(&config);

    cluster.launch();
    assert!(cluster.online());
    cluster.shutdown();
    assert!(!cluster.online());
}

#[tokio::test]
async fn test_launch_marks_ready() {
    let config = ConfigAndUsers::default();
    let cluster = Cluster::new_test(&config);

    assert!(!cluster.ready());
    cluster.launch();
    cluster.wait_ready().await;
    assert!(cluster.ready());
}

#[tokio::test]
async fn test_shutdown_releases_readiness_waiters() {
    use tokio::time::{Duration, timeout};

    let config = ConfigAndUsers::default();
    let cluster = Cluster::new_test(&config);

    assert!(!cluster.ready());

    let waiter = cluster.clone();
    let handle = tokio::spawn(async move {
        waiter.wait_ready().await;
    });

    cluster.shutdown();

    let result = timeout(Duration::from_millis(200), handle).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_launch_schema_loading_idempotent() {
    use tokio::time::{Duration, sleep};

    let config = ConfigAndUsers::default();
    let mut cluster = Cluster::new_test(&config);
    cluster.sharding_schema.schemas = ShardedSchemas::default();

    assert!(cluster.should_load_schema());

    cluster.launch();
    cluster.wait_ready().await;

    // Second launch must be safe: per-shard OnceCell prevents any reload.
    cluster.launch();
    sleep(Duration::from_millis(50)).await;
    cluster.wait_ready().await;
}

#[tokio::test]
async fn test_wait_ready_waits_for_schema_notification() {
    use futures::poll;

    #[derive(Clone)]
    struct ManuallyLoad;

    impl SchemaLoader for ManuallyLoad {
        fn launch_schema_sync(&self, _: &Cluster) {}
    }

    let config = ConfigAndUsers::default();
    let cluster = Cluster {
        schema_loader: Box::new(ManuallyLoad),
        ..Cluster::new_test(&config)
    };

    cluster.launch();

    // Schemas not loaded yet, readiness is pending.
    assert!(!cluster.ready());

    let mut cluster_ready = std::pin::pin!(cluster.wait_ready());

    // Finish loading on all but one shard
    for shard in &cluster.shards[1..] {
        shard.schema_not_needed();
    }

    tokio::task::yield_now().await;
    assert!(poll!(cluster_ready.as_mut()).is_pending());

    cluster.shards[0].schema_not_needed();

    tokio::task::yield_now().await;
    assert!(poll!(cluster_ready.as_mut()).is_ready());
    assert!(cluster.ready());
}

#[tokio::test]
async fn test_wait_ready_returns_immediately_when_schema_not_needed() {
    let config = ConfigAndUsers::default();
    let cluster = Cluster::new_test_single_shard(&config);

    // load_schema() returns false for single shard without multi_tenant
    assert!(!cluster.should_load_schema());

    cluster.launch();

    // Should return without waiting: no schema to load.
    cluster.wait_ready().await;
    assert!(cluster.ready());
}

#[test]
fn test_use_query_parser_set() {
    let mut cluster = Cluster::new_test(&config());
    let req = ClientRequest::from(vec![Query::new("SET statement_timeout TO 1").into()]);

    for level in [QueryParserLevel::Auto, QueryParserLevel::On] {
        cluster.query_parser = level;
        assert!(cluster.use_query_parser(&req));
    }

    cluster.query_parser = QueryParserLevel::Off;
    assert!(!cluster.use_query_parser(&req));

    let mut cluster = Cluster::new_test_single_primary(&config());

    for level in [QueryParserLevel::Auto, QueryParserLevel::On] {
        cluster.query_parser = level;
        assert!(cluster.use_query_parser(&req));
    }

    cluster.query_parser = QueryParserLevel::Off;
    assert!(!cluster.use_query_parser(&req));
}
