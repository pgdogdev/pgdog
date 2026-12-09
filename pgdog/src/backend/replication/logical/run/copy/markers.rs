use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use futures::future::join_all;
use indexmap::IndexMap;
use pgdog_stats::ReshardingId;
use tracing::{error, warn};

use super::super::super::subscriber::connect_primary;
use super::super::queries::{Query, columns};
use super::queries::{
    CREATE_COPY_TABLE, DeleteMarkers, MaxPreparedTransactions, PreparedTransactions, SelectMarkers,
    marker_columns,
};
use super::{
    CopyMarker, CopyMarkerId, CopyMarkerKey, Error, Lsn, finish_prepared, parse_prepared_name,
    run_prefix,
};
use crate::backend::{Cluster, Server};
use crate::net::messages::data_types::FromDataType;
use crate::net::{DataRow, Format};

static MARKER_COLUMNS: LazyLock<IndexMap<&'static str, usize>> =
    LazyLock::new(|| marker_columns!(index_map));

/// Manager for copy_markers on destination cluster.
#[derive(Debug)]
pub(crate) struct CopyMarkers {
    run: ReshardingId,
    shards: Vec<Server>,
}

impl CopyMarkers {
    pub(crate) async fn new(dest: &Cluster, run: ReshardingId) -> Result<Self, Error> {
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
        let maxima = join_shards(
            "reading max_prepared_transactions",
            self.shards.iter_mut().map(|server| async move {
                server
                    .fetch_all::<i64>(MaxPreparedTransactions::request(()))
                    .await
                    .map_err(Error::from)
            }),
        )
        .await?;

        for (shard, max) in maxima.into_iter().enumerate() {
            let max = max.first().copied().unwrap_or_default();
            if usize::try_from(max).unwrap_or_default() < required {
                return Err(Error::TooFewPreparedTransactions {
                    shard,
                    max,
                    required,
                });
            }
        }
        Ok(())
    }

    pub(crate) async fn finish_prepared_transactions(
        &mut self,
        id: Option<CopyMarkerId>,
    ) -> Result<(), Error> {
        let prefix = run_prefix(self.run);
        let mut committed = HashSet::new();

        for markers in self.read_copy_markers().await? {
            committed.extend(markers.into_keys().map(|key| key.id));
        }

        join_shards(
            "finishing prepared copy transactions",
            self.shards.iter_mut().enumerate().map(|(shard, server)| {
                finish_prepared_on_shard(server, shard, &prefix, &committed, id)
            }),
        )
        .await?;

        Ok(())
    }

    pub(crate) async fn complete_markers(
        &mut self,
        id: Option<CopyMarkerId>,
    ) -> Result<HashMap<CopyMarkerKey, Lsn>, Error> {
        let shards = self.read_copy_markers().await?;

        let mut parts = HashMap::new();
        for markers in &shards {
            for (key, lsn) in markers {
                if id.is_none_or(|id| id == key.id) {
                    parts.insert(key.clone(), *lsn);
                }
            }
        }

        for (key, lsn) in &parts {
            let missing: Vec<usize> = (0..shards.len())
                .filter(|&shard| shards[shard].get(key) != Some(lsn))
                .collect();

            if !missing.is_empty() {
                return Err(Error::CopiedTableLost {
                    table: format!("\"{}\".\"{}\"", key.schema, key.name),
                    shards: missing,
                });
            }
        }

        Ok(parts)
    }

    pub(crate) async fn committed_lsn(
        &mut self,
        key: &CopyMarkerKey,
    ) -> Result<Option<Lsn>, Error> {
        self.finish_prepared_transactions(Some(key.id)).await?;
        Ok(self.complete_markers(Some(key.id)).await?.remove(key))
    }

    pub(crate) async fn commit_prepared(&mut self, marker: &CopyMarker) -> Result<bool, Error> {
        join_shards(
            "committing prepared copy transactions",
            self.shards.iter_mut().enumerate().map(|(shard, server)| {
                let name = marker.prepared_name(shard);
                async move { finish_prepared(server, &name, shard, true).await }
            }),
        )
        .await?;

        Ok(self
            .complete_markers(Some(marker.key.id))
            .await?
            .contains_key(&marker.key))
    }

    pub(crate) async fn clean_up(&mut self) -> Result<(), Error> {
        self.finish_prepared_transactions(None).await?;

        let run = self.run;
        join_shards(
            "deleting copy markers",
            self.shards.iter_mut().map(|server| async move {
                server
                    .execute_checked(DeleteMarkers::request(run))
                    .await
                    .map_err(Error::from)
            }),
        )
        .await?;

        Ok(())
    }

    /// Read [`CopyMarkers`] from destination shards to identify what was copied already
    async fn read_copy_markers(&mut self) -> Result<Vec<HashMap<CopyMarkerKey, Lsn>>, Error> {
        let run = self.run;
        let rows = join_shards(
            "reading copy markers",
            self.shards.iter_mut().map(|server| async move {
                server
                    .fetch_all::<DataRow>(SelectMarkers::request(run))
                    .await
                    .map_err(Error::from)
            }),
        )
        .await?;

        let mut shards = Vec::with_capacity(rows.len());
        for rows in rows {
            let mut markers = HashMap::new();
            for row in rows {
                let (key, lsn) = parse_marker(&row)?;
                markers.insert(key, lsn);
            }
            shards.push(markers);
        }

        Ok(shards)
    }
}

async fn join_shards<T>(
    what: &str,
    requests: impl IntoIterator<Item = impl Future<Output = Result<T, Error>>>,
) -> Result<Vec<T>, Error> {
    let results = join_all(requests).await;

    let mut values = Vec::with_capacity(results.len());
    let mut first_error = None;
    for (shard, result) in results.into_iter().enumerate() {
        match result {
            Ok(value) => values.push(value),
            Err(error) => {
                error!("{what} failed on destination shard {shard}: {error}");
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(values),
    }
}

async fn finish_prepared_on_shard(
    server: &mut Server,
    shard: usize,
    prefix: &str,
    committed: &HashSet<CopyMarkerId>,
    filter: Option<CopyMarkerId>,
) -> Result<(), Error> {
    let names = server
        .fetch_all::<String>(PreparedTransactions::request(prefix))
        .await?;
    for name in names {
        let Some(id) = parse_prepared_name(&name, prefix) else {
            warn!(
                r#"[resharding] skipping prepared transaction "{name}" on destination shard {shard}: it has the resharding prefix, but pgdog did not create it"#
            );
            continue;
        };
        if filter.is_none_or(|filter| filter == id) {
            finish_prepared(server, &name, shard, committed.contains(&id)).await?;
        }
    }
    Ok(())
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

fn parse_marker(row: &DataRow) -> Result<(CopyMarkerKey, Lsn), Error> {
    let source_shard: i64 = column(row, "source_shard")?;
    let key = CopyMarkerKey {
        id: CopyMarkerId {
            source_shard: usize::try_from(source_shard).map_err(|_| invalid("source_shard"))?,
            source_table_oid: column(row, "source_table_oid")?,
        },
        schema: column(row, "table_schema")?,
        name: column(row, "table_name")?,
    };
    Ok((key, column(row, "copy_lsn")?))
}

#[cfg(test)]
mod test {
    use std::collections::BTreeSet;

    use super::super::CopyMarker;
    use super::super::test::{cluster, marker, rollback_copy_transactions};
    use super::*;
    use crate::util::sql::quote_literal;

    async fn shard(dest: &Cluster, number: usize) -> Server {
        connect_primary(&dest.shards()[number]).await.unwrap()
    }

    async fn prepare(dest: &Cluster, marker: &CopyMarker) {
        for number in 0..dest.shards().len() {
            let mut server = shard(dest, number).await;
            server.execute_checked("BEGIN").await.unwrap();
            server.execute_checked(marker.insert()).await.unwrap();
            server
                .execute_checked(format!(
                    "PREPARE TRANSACTION {}",
                    quote_literal(&marker.prepared_name(number))
                ))
                .await
                .unwrap();
        }
    }

    async fn prepared(dest: &Cluster, run: ReshardingId) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for number in 0..dest.shards().len() {
            names.extend(
                shard(dest, number)
                    .await
                    .fetch_all::<String>(PreparedTransactions::request(&run_prefix(run)))
                    .await
                    .unwrap(),
            );
        }
        names
    }

    fn prepared_names(dest: &Cluster, marker: &CopyMarker) -> BTreeSet<String> {
        (0..dest.shards().len())
            .map(|number| marker.prepared_name(number))
            .collect()
    }

    #[tokio::test]
    async fn finish_prepared_rolls_back_without_committed_marker() {
        let dest = cluster();
        rollback_copy_transactions(&dest).await;
        let run = ReshardingId::generate();
        let mut markers = CopyMarkers::new(&dest, run).await.unwrap();
        let marker = marker(run, 1001, "copy_resolve_rollback");

        prepare(&dest, &marker).await;
        assert_eq!(prepared(&dest, run).await, prepared_names(&dest, &marker));

        markers.finish_prepared_transactions(None).await.unwrap();

        assert!(prepared(&dest, run).await.is_empty());
        assert!(markers.complete_markers(None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn finish_prepared_commits_after_one_shard_committed() {
        let dest = cluster();
        rollback_copy_transactions(&dest).await;
        let run = ReshardingId::generate();
        let mut markers = CopyMarkers::new(&dest, run).await.unwrap();
        let marker = marker(run, 1002, "copy_resolve_commit");

        prepare(&dest, &marker).await;
        shard(&dest, 0)
            .await
            .execute_checked(format!(
                "COMMIT PREPARED {}",
                quote_literal(&marker.prepared_name(0))
            ))
            .await
            .unwrap();

        markers.finish_prepared_transactions(None).await.unwrap();

        assert!(prepared(&dest, run).await.is_empty());
        let done = markers.complete_markers(None).await.unwrap();
        assert_eq!(done, HashMap::from([(marker.key.clone(), marker.lsn)]));

        markers.clean_up().await.unwrap();
        assert!(markers.complete_markers(None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn commit_prepared_commits_without_committed_marker() {
        let dest = cluster();
        rollback_copy_transactions(&dest).await;
        let run = ReshardingId::generate();
        let mut markers = CopyMarkers::new(&dest, run).await.unwrap();
        let marker = marker(run, 1006, "copy_commit_prepared");

        prepare(&dest, &marker).await;

        assert!(markers.commit_prepared(&marker).await.unwrap());
        assert!(prepared(&dest, run).await.is_empty());
        let done = markers.complete_markers(None).await.unwrap();
        assert_eq!(done, HashMap::from([(marker.key.clone(), marker.lsn)]));

        markers.clean_up().await.unwrap();
    }

    #[tokio::test]
    async fn committed_lsn_finishes_the_earlier_attempt() {
        let dest = cluster();
        rollback_copy_transactions(&dest).await;
        let run = ReshardingId::generate();
        let mut markers = CopyMarkers::new(&dest, run).await.unwrap();
        let committed = marker(run, 3001, "copy_committed");
        let rolled_back = marker(run, 3002, "copy_rolled_back");

        prepare(&dest, &committed).await;
        prepare(&dest, &rolled_back).await;
        shard(&dest, 0)
            .await
            .execute_checked(format!(
                "COMMIT PREPARED {}",
                quote_literal(&committed.prepared_name(0))
            ))
            .await
            .unwrap();

        assert_eq!(
            markers.committed_lsn(&committed.key).await.unwrap(),
            Some(committed.lsn)
        );
        assert_eq!(
            prepared(&dest, run).await,
            prepared_names(&dest, &rolled_back)
        );

        assert_eq!(markers.committed_lsn(&rolled_back.key).await.unwrap(), None);
        assert!(prepared(&dest, run).await.is_empty());

        markers.clean_up().await.unwrap();
    }

    #[tokio::test]
    async fn finish_prepared_keeps_other_parts_and_runs() {
        let dest = cluster();
        rollback_copy_transactions(&dest).await;
        let run = ReshardingId::generate();
        let other_run = ReshardingId::generate();
        let mut markers = CopyMarkers::new(&dest, run).await.unwrap();
        let mut other_markers = CopyMarkers::new(&dest, other_run).await.unwrap();
        let first = marker(run, 1003, "copy_resolve_first");
        let second = marker(run, 1004, "copy_resolve_second");
        let foreign = marker(other_run, 1003, "copy_resolve_first");

        for marker in [&first, &second, &foreign] {
            prepare(&dest, marker).await;
        }

        markers
            .finish_prepared_transactions(Some(first.key.id))
            .await
            .unwrap();

        assert_eq!(prepared(&dest, run).await, prepared_names(&dest, &second));
        assert_eq!(
            prepared(&dest, other_run).await,
            prepared_names(&dest, &foreign)
        );

        markers.clean_up().await.unwrap();
        other_markers.clean_up().await.unwrap();
        assert!(prepared(&dest, run).await.is_empty());
        assert!(prepared(&dest, other_run).await.is_empty());
    }

    #[tokio::test]
    async fn marker_on_some_shards_is_lost() {
        let dest = cluster();
        rollback_copy_transactions(&dest).await;
        let run = ReshardingId::generate();
        let mut markers = CopyMarkers::new(&dest, run).await.unwrap();
        let marker = marker(run, 1005, "copy_part_lost");

        shard(&dest, 0)
            .await
            .execute_checked(marker.insert())
            .await
            .unwrap();

        let err = markers.complete_markers(None).await.unwrap_err();
        let expected: Vec<usize> = (1..dest.shards().len()).collect();
        assert!(
            matches!(&err, Error::CopiedTableLost { shards, .. } if *shards == expected),
            "{err}"
        );

        markers.clean_up().await.unwrap();
        assert!(markers.complete_markers(None).await.unwrap().is_empty());
    }
}
