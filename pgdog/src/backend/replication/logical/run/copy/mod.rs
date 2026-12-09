use std::time::Duration;

use derive_more::Display;
use pgdog_postgres_types::Oid;
use pgdog_stats::ReshardingId;
use tokio::time::sleep;
use tracing::info;

use super::super::Error;
use super::super::publisher::Table;
use crate::backend::replication::publisher::Lsn;
use crate::backend::{Cluster, Error as BackendError, Server};
use crate::util::sql::quote_literal;

mod markers;
mod queries;
mod state;

pub(crate) use markers::CopyMarkers;
pub(crate) use state::CopyState;

use queries::InsertMarker;

const COPY_TRANSACTION_PREFIX: &str = "__pgdog_rsh_";
const ERR_CODE_UNDEFINED_OBJECT: &str = "42704";
const ERR_CODE_PREPARED_BUSY: &str = "55000";
const PREPARED_BUSY_ATTEMPTS: usize = 600;
const PREPARED_BUSY_DELAY: Duration = Duration::from_millis(100);

/// Identifier of the [`CopyMarker`] in the resharding table
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Display)]
#[display("{source_shard}_{source_table_oid}")]
pub(crate) struct CopyMarkerId {
    pub(crate) source_shard: usize,
    pub(crate) source_table_oid: Oid,
}

impl CopyMarkerId {
    fn prepared_name(self, run: ReshardingId, shard: usize) -> String {
        format!("{}{self}_{shard}", run_prefix(run))
    }
}

/// Key of the [`CopyMarker`] - [`CopyMarkerId`] with description info
/// useful for debugging
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Display)]
#[display(
    "\"{schema}\".\"{name}\" (source oid {}) from source shard {}",
    id.source_table_oid,
    id.source_shard
)]
pub(crate) struct CopyMarkerKey {
    pub(crate) id: CopyMarkerId,
    pub(crate) schema: String,
    pub(crate) name: String,
}

impl CopyMarkerKey {
    pub(crate) fn new(table: &Table, source_shard: usize) -> Self {
        Self {
            id: CopyMarkerId {
                source_shard,
                source_table_oid: table.identity.oid,
            },
            schema: table.table.schema.clone(),
            name: table.table.name.clone(),
        }
    }
}

/// Entry in the pgdog.resharding_copy table that identifies
/// the single table copy and it's progress
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CopyMarker {
    pub(crate) run: ReshardingId,
    pub(crate) key: CopyMarkerKey,
    pub(crate) lsn: Lsn,
}

impl CopyMarker {
    pub(crate) fn insert(&self) -> String {
        InsertMarker::sql(self)
    }

    pub(crate) fn prepared_name(&self, shard: usize) -> String {
        self.key.id.prepared_name(self.run, shard)
    }
}

fn run_prefix(run: ReshardingId) -> String {
    format!("{COPY_TRANSACTION_PREFIX}{run}_")
}

fn parse_prepared_name(name: &str, prefix: &str) -> Option<CopyMarkerId> {
    let fields: Vec<&str> = name.strip_prefix(prefix)?.split('_').collect();
    let [source_shard, source_table_oid, shard] = fields.as_slice() else {
        return None;
    };
    shard.parse::<usize>().ok()?;
    Some(CopyMarkerId {
        source_shard: source_shard.parse().ok()?,
        source_table_oid: Oid(source_table_oid.parse().ok()?),
    })
}

pub(crate) async fn finish_prepared(
    server: &mut Server,
    name: &str,
    shard: usize,
    commit: bool,
) -> Result<(), Error> {
    let command = if commit {
        "COMMIT PREPARED"
    } else {
        "ROLLBACK PREPARED"
    };
    let query = format!("{command} {}", quote_literal(name));
    let mut attempt = 1;
    loop {
        match server.execute_checked(query.as_str()).await {
            Ok(_) => {
                info!(r#"[resharding] {command} "{name}" on destination shard {shard}"#);
                return Ok(());
            }
            Err(BackendError::ExecutionError(err)) if err.code == ERR_CODE_UNDEFINED_OBJECT => {
                return Ok(());
            }
            Err(BackendError::ExecutionError(err))
                if err.code == ERR_CODE_PREPARED_BUSY && attempt < PREPARED_BUSY_ATTEMPTS =>
            {
                attempt += 1;
                sleep(PREPARED_BUSY_DELAY).await;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

pub(crate) async fn finish_prepared_transactions(
    destination: &Cluster,
    run: ReshardingId,
) -> Result<(), Error> {
    CopyMarkers::new(destination, run)
        .await?
        .finish_prepared_transactions(None)
        .await
}

pub(crate) async fn clean_up(destination: &Cluster, run: ReshardingId) -> Result<(), Error> {
    CopyMarkers::new(destination, run).await?.clean_up().await
}

#[cfg(test)]
pub(crate) mod test {
    use super::super::super::subscriber::connect_primary;
    use super::super::queries::Query;
    use super::queries::PreparedTransactions;
    use super::*;
    use crate::backend::Cluster;
    use crate::backend::databases::databases;
    use crate::config::load_test_sharded;

    pub(super) fn cluster() -> Cluster {
        load_test_sharded();
        databases()
            .cluster(("pgdog", Some("pgdog")))
            .expect("sharded test database is configured")
    }

    pub(super) fn marker(run: ReshardingId, oid: u32, name: &str) -> CopyMarker {
        CopyMarker {
            run,
            key: CopyMarkerKey {
                id: CopyMarkerId {
                    source_shard: 0,
                    source_table_oid: Oid(oid),
                },
                schema: "public".into(),
                name: name.into(),
            },
            lsn: Lsn::from_u64(0x1_0000_0028),
        }
    }

    pub(crate) async fn rollback_copy_transactions(dest: &Cluster) {
        for (number, shard) in dest.shards().iter().enumerate() {
            let mut server = connect_primary(shard).await.unwrap();
            let names = server
                .fetch_all::<String>(PreparedTransactions::request(COPY_TRANSACTION_PREFIX))
                .await
                .unwrap();
            for name in names {
                finish_prepared(&mut server, &name, number, false)
                    .await
                    .unwrap();
            }
        }
    }

    #[test]
    fn prepared_name_parses_back() {
        let marker = marker(ReshardingId::generate(), 16384, "users");
        let prefix = run_prefix(marker.run);
        let name = marker.prepared_name(12);

        assert_eq!(name, format!("{prefix}0_16384_12"));
        assert_eq!(parse_prepared_name(&name, &prefix), Some(marker.key.id));
        assert_eq!(
            parse_prepared_name(&format!("{prefix}not_ours"), &prefix),
            None
        );
        assert_eq!(parse_prepared_name(&format!("{name}x"), &prefix), None);
        assert_eq!(parse_prepared_name(&format!("{name}_1"), &prefix), None);
        assert_eq!(
            parse_prepared_name(&name, &run_prefix(ReshardingId::generate())),
            None
        );
    }
}
