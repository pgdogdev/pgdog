use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use derive_more::Display;
use futures::future::join_all;
use indexmap::IndexMap;
use pgdog_postgres_types::Oid;
use pgdog_stats::ReshardingId;
use tracing::info;

use super::super::Error;
use super::super::publisher::Table;
use super::super::subscriber::connect_primary;
use super::queries::{Query, columns};
use crate::backend::replication::publisher::Lsn;
use crate::backend::{Cluster, Error as BackendError, Server};
use crate::net::messages::data_types::FromDataType;
use crate::net::{DataRow, Format};
use crate::util::sql::quote_literal;

mod parts;
mod queries;
#[cfg(test)]
pub(crate) mod test;

pub(crate) use parts::CopyParts;

use queries::{
    CREATE_COPY_TABLE, DeleteMarkers, InsertMarker, MaxPreparedTransactions, PreparedTransactions,
    SelectMarkers, marker_columns,
};

const GID_PREFIX: &str = "__pgdog_rsh_";
const UNDEFINED_OBJECT: &str = "42704";

static MARKER_COLUMNS: LazyLock<IndexMap<&'static str, usize>> =
    LazyLock::new(|| marker_columns!(index_map));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Display)]
#[display("{source_shard}_{oid}")]
pub(crate) struct PartId {
    pub(crate) source_shard: usize,
    pub(crate) oid: Oid,
}

impl PartId {
    fn gid(self, run: ReshardingId, shard: usize) -> String {
        format!("{}{self}_{shard}", run_prefix(run))
    }
}

/// Key of the copy_marker - the source info about table and shard.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Display)]
#[display(
    "\"{schema}\".\"{name}\" (oid {}) from source shard {}",
    id.oid,
    id.source_shard
)]
pub(crate) struct PartKey {
    pub(crate) id: PartId,
    pub(crate) schema: String,
    pub(crate) name: String,
}

impl PartKey {
    pub(crate) fn new(table: &Table, source_shard: usize) -> Self {
        Self {
            id: PartId {
                source_shard,
                oid: table.identity.oid,
            },
            schema: table.table.schema.clone(),
            name: table.table.name.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CopyMarker {
    pub(crate) run: ReshardingId,
    pub(crate) part: PartKey,
    pub(crate) lsn: Lsn,
}

impl CopyMarker {
    pub(crate) fn insert(&self) -> String {
        InsertMarker::sql(self)
    }

    pub(crate) fn gid(&self, shard: usize) -> String {
        self.part.id.gid(self.run, shard)
    }
}

#[derive(Debug)]
pub(crate) struct CopyMarkers {
    run: ReshardingId,
    shards: Vec<Server>,
}

impl CopyMarkers {
    pub(crate) async fn connect(dest: &Cluster, run: ReshardingId) -> Result<Self, Error> {
        let shards = join_all(dest.shards().iter().map(|shard| async move {
            let mut server = connect_primary(shard).await?;
            server.execute_checked(CREATE_COPY_TABLE).await?;
            Ok::<_, Error>(server)
        }))
        .await
        .into_iter()
        .collect::<Result<_, _>>()?;
        Ok(Self { run, shards })
    }

    pub(crate) async fn require_prepared_transactions(
        &mut self,
        required: usize,
    ) -> Result<(), Error> {
        let maxima = join_all(
            self.shards
                .iter_mut()
                .map(|server| server.fetch_all::<i64>(MaxPreparedTransactions::request(()))),
        )
        .await;
        for (shard, max) in maxima.into_iter().enumerate() {
            let max = max?.first().copied().unwrap_or_default();
            if usize::try_from(max).unwrap_or_default() < required {
                return Err(Error::PreparedTransactionsTooFew {
                    shard,
                    max,
                    required,
                });
            }
        }
        Ok(())
    }

    pub(crate) async fn resolve(&mut self, part: Option<PartId>) -> Result<(), Error> {
        let mut committed = HashSet::new();
        for markers in self.read().await? {
            committed.extend(markers.into_keys().map(|key| key.id));
        }
        let prefix = run_prefix(self.run);

        let results = join_all(
            self.shards
                .iter_mut()
                .enumerate()
                .map(|(shard, server)| resolve_shard(server, shard, &prefix, &committed, part)),
        )
        .await;
        results.into_iter().collect()
    }

    pub(crate) async fn done(
        &mut self,
        part: Option<PartId>,
    ) -> Result<HashMap<PartKey, Lsn>, Error> {
        let shards = self.read().await?;

        let mut parts = HashMap::new();
        for markers in &shards {
            for (key, lsn) in markers {
                if part.is_none_or(|part| part == key.id) {
                    parts.insert(key.clone(), *lsn);
                }
            }
        }

        for (key, lsn) in &parts {
            let missing: Vec<usize> = (0..shards.len())
                .filter(|&shard| shards[shard].get(key) != Some(lsn))
                .collect();
            if !missing.is_empty() {
                return Err(Error::CopyPartLost {
                    part: key.to_string(),
                    shards: missing,
                });
            }
        }

        Ok(parts)
    }

    pub(crate) async fn release(&mut self) -> Result<(), Error> {
        self.resolve(None).await?;
        let run = self.run;
        let results = join_all(
            self.shards
                .iter_mut()
                .map(|server| server.execute_checked(DeleteMarkers::request(run))),
        )
        .await;
        for result in results {
            result?;
        }
        Ok(())
    }

    async fn read(&mut self) -> Result<Vec<HashMap<PartKey, Lsn>>, Error> {
        let run = self.run;
        let rows = join_all(
            self.shards
                .iter_mut()
                .map(|server| server.fetch_all::<DataRow>(SelectMarkers::request(run))),
        )
        .await;

        let mut shards = Vec::with_capacity(rows.len());
        for rows in rows {
            let mut markers = HashMap::new();
            for row in rows? {
                let (key, lsn) = parse_marker(&row)?;
                markers.insert(key, lsn);
            }
            shards.push(markers);
        }
        Ok(shards)
    }
}

async fn resolve_shard(
    server: &mut Server,
    shard: usize,
    prefix: &str,
    committed: &HashSet<PartId>,
    part: Option<PartId>,
) -> Result<(), Error> {
    let gids = server
        .fetch_all::<String>(PreparedTransactions::request(prefix))
        .await?;
    for gid in gids {
        let Some(id) = parse_gid(&gid, prefix) else {
            return Err(Error::UnexpectedPreparedTransaction { gid, shard });
        };
        if part.is_none_or(|part| part == id) {
            finish_prepared(server, &gid, shard, committed.contains(&id)).await?;
        }
    }
    Ok(())
}

fn run_prefix(run: ReshardingId) -> String {
    format!("{GID_PREFIX}{run}_")
}

fn invalid(name: &str) -> Error {
    Error::ReshardingFormat(format!("resharding_copy.{name}: missing or invalid"))
}

fn column<T: FromDataType>(row: &DataRow, name: &str) -> Result<T, Error> {
    MARKER_COLUMNS
        .get(name)
        .and_then(|&index| row.get(index, Format::Text))
        .ok_or_else(|| invalid(name))
}

fn parse_marker(row: &DataRow) -> Result<(PartKey, Lsn), Error> {
    let source_shard: i64 = column(row, "source_shard")?;
    let part = PartKey {
        id: PartId {
            source_shard: usize::try_from(source_shard).map_err(|_| invalid("source_shard"))?,
            oid: column(row, "table_oid")?,
        },
        schema: column(row, "table_schema")?,
        name: column(row, "table_name")?,
    };
    Ok((part, column(row, "copy_lsn")?))
}

fn parse_gid(gid: &str, prefix: &str) -> Option<PartId> {
    let fields: Vec<&str> = gid.strip_prefix(prefix)?.split('_').collect();
    let [source_shard, oid, shard] = fields.as_slice() else {
        return None;
    };
    shard.parse::<usize>().ok()?;
    Some(PartId {
        source_shard: source_shard.parse().ok()?,
        oid: Oid(oid.parse().ok()?),
    })
}

pub(crate) async fn finish_prepared(
    server: &mut Server,
    gid: &str,
    shard: usize,
    commit: bool,
) -> Result<(), Error> {
    let command = if commit {
        "COMMIT PREPARED"
    } else {
        "ROLLBACK PREPARED"
    };
    match server
        .execute_checked(format!("{command} {}", quote_literal(gid)))
        .await
    {
        Ok(_) => {
            info!(r#"[resharding] {command} "{gid}" on destination shard {shard}"#);
            Ok(())
        }
        Err(BackendError::ExecutionError(err)) if err.code == UNDEFINED_OBJECT => Ok(()),
        Err(err) => Err(err.into()),
    }
}
