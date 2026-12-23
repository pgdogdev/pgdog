use std::collections::{HashMap, HashSet};

use futures::future::join_all;
use tracing::warn;

use super::super::super::subscriber::connect_primary;
use super::{CopyMarkerKey, CopyMarkers, Error, Lsn, Table};
use crate::backend::replication::logical::publisher::{
    PublicationTable, ShardTables, resolve_resharding_replicas,
};
use crate::backend::replication::logical::resharding_state::ReshardingState;
use crate::backend::{Cluster, Shard};
use crate::net::prelude::Protocol;
use crate::util::escape_identifier;

/// Holds the state of copy data progress: tables copied and tables
/// in progress.
#[derive(Debug)]
pub(crate) struct CopyState {
    done: ShardTables,
    pending: ShardTables,
}

impl CopyState {
    pub(crate) async fn load(state: &ReshardingState) -> Result<Self, Error> {
        let record = state.run().record()?;
        let mut markers = CopyMarkers::new(&state.clusters().destination, record.id).await?;

        markers
            .require_prepared_transactions(parallel_copies(state))
            .await?;
        markers.finish_prepared_transactions(None).await?;
        let mut unmatched = markers.complete_markers(None).await?;

        let mut copy = Self {
            done: ShardTables::new(),
            pending: ShardTables::new(),
        };

        for (shard, tables) in state.tables() {
            for mut table in tables {
                match unmatched.remove(&CopyMarkerKey::new(&table, shard)) {
                    Some(lsn) => {
                        table.lsn = lsn;
                        copy.done.entry(shard).or_default().push(table);
                    }
                    None => copy.pending.entry(shard).or_default().push(table),
                }
            }
        }

        copy.check_renamed(&unmatched)?;

        for marker in unmatched.keys() {
            warn!(
                "resharding {}: copied part {marker} is no longer in the publication; its rows stay on the destination",
                record.key
            );
        }
        copy.is_destination_clean(&state.clusters().destination)
            .await?;

        Ok(copy)
    }

    fn check_renamed(&self, unmatched: &HashMap<CopyMarkerKey, Lsn>) -> Result<(), Error> {
        let mut renamed = unmatched
            .keys()
            .filter_map(|marker| {
                self.pending
                    .get(&marker.id.source_shard)?
                    .iter()
                    .find(|table| table.identity.oid == marker.id.source_table_oid)
                    .map(|table| table.table.to_string())
            })
            .collect::<Vec<_>>();
        renamed.sort();
        renamed.dedup();

        if renamed.is_empty() {
            Ok(())
        } else {
            Err(Error::CopiedTablesRenamed { tables: renamed })
        }
    }

    pub(crate) fn pending_count(&self, shard: usize) -> usize {
        self.pending.get(&shard).map_or(0, Vec::len)
    }

    pub(crate) fn done_count(&self, shard: usize) -> usize {
        self.done.get(&shard).map_or(0, Vec::len)
    }

    pub(crate) fn take_pending(&mut self, shard: usize) -> Vec<Table> {
        self.pending.remove(&shard).unwrap_or_default()
    }

    pub(crate) fn into_tables(self, mut tables: ShardTables) -> ShardTables {
        for (shard, done) in self.done {
            tables.entry(shard).or_default().extend(done);
        }
        tables
    }

    async fn is_destination_clean(&self, dest: &Cluster) -> Result<(), Error> {
        let done: HashSet<_> = self
            .done
            .values()
            .flatten()
            .map(|table| (&table.table.schema, &table.table.name))
            .collect();

        let mut checked = HashSet::new();
        let mut not_empty = vec![];

        for table in self.pending.values().flatten() {
            let table = &table.table;
            let relation = (&table.schema, &table.name);
            if done.contains(&relation) || !checked.insert(relation) {
                continue;
            }

            if !shards_with_rows(dest, table).await?.is_empty() {
                not_empty.push(table.to_string());
            }
        }

        if not_empty.is_empty() {
            Ok(())
        } else {
            Err(Error::DestinationTablesNotEmpty { tables: not_empty })
        }
    }
}

fn parallel_copies(state: &ReshardingState) -> usize {
    let clusters = state.clusters();
    let per_replica = clusters.destination.resharding_parallel_copies().max(1);
    clusters
        .source
        .shards()
        .iter()
        .map(|shard| resolve_resharding_replicas(shard).len() * per_replica)
        .sum()
}

async fn shards_with_rows(dest: &Cluster, table: &PublicationTable) -> Result<Vec<usize>, Error> {
    let found = join_all(dest.shards().iter().map(|shard| has_rows(shard, table))).await;
    let mut shards = vec![];
    for (shard, found) in found.into_iter().enumerate() {
        if found? {
            shards.push(shard);
        }
    }
    Ok(shards)
}

async fn has_rows(shard: &Shard, table: &PublicationTable) -> Result<bool, Error> {
    let mut server = connect_primary(shard).await?;
    let messages = server
        .execute(format!(
            "SELECT 1 FROM \"{}\".\"{}\" LIMIT 1",
            escape_identifier(&table.schema),
            escape_identifier(&table.name),
        ))
        .await?;
    Ok(messages.iter().any(|message| message.code() == 'D'))
}

#[cfg(test)]
mod test {
    use super::super::super::super::tables_sync::tables_sync;
    use super::*;
    use crate::backend::server::test::test_replication_server;
    use crate::config::config;

    /// Leftover rows on the destination must be detected, also after the
    /// cluster's pools are shut down (RELOAD replaces the cluster mid-copy).
    #[tokio::test]
    async fn destination_row_check_detects_leftover_rows() {
        crate::logger();

        let mut server = test_replication_server().await;
        for ddl in &[
            "CREATE TABLE IF NOT EXISTS data_sync_leftover_rows (id BIGINT PRIMARY KEY)",
            "TRUNCATE data_sync_leftover_rows",
            "DROP PUBLICATION IF EXISTS pub_data_sync_leftover_rows",
            "CREATE PUBLICATION pub_data_sync_leftover_rows FOR TABLE data_sync_leftover_rows",
        ] {
            server.execute(*ddl).await.unwrap();
        }

        let cluster = Cluster::new_test(&config());
        cluster.launch();

        let tables = tables_sync(
            &cluster,
            cluster.sharded_tables(),
            "pub_data_sync_leftover_rows",
        )
        .await
        .unwrap();
        let table = tables
            .values()
            .flatten()
            .next()
            .expect("publication holds one table")
            .clone();

        assert!(
            shards_with_rows(&cluster, &table.table)
                .await
                .unwrap()
                .is_empty(),
            "an empty destination must report no rows"
        );

        server
            .execute("INSERT INTO data_sync_leftover_rows VALUES (1)")
            .await
            .unwrap();
        assert!(
            !shards_with_rows(&cluster, &table.table)
                .await
                .unwrap()
                .is_empty(),
            "a destination with rows must be detected"
        );

        cluster.shutdown();
        assert!(
            !shards_with_rows(&cluster, &table.table)
                .await
                .unwrap()
                .is_empty(),
            "a shut-down pool must not hide rows"
        );

        for ddl in &[
            "DROP PUBLICATION IF EXISTS pub_data_sync_leftover_rows",
            "DROP TABLE IF EXISTS data_sync_leftover_rows",
        ] {
            server.execute(*ddl).await.unwrap();
        }
    }

    #[tokio::test]
    async fn destination_row_check_is_scoped_to_partition() {
        crate::logger();

        let mut server = test_replication_server().await;
        for ddl in &[
            "DROP PUBLICATION IF EXISTS pub_data_sync_partition_rows",
            "DROP TABLE IF EXISTS data_sync_partition_rows",
            "CREATE TABLE data_sync_partition_rows (id BIGINT NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
            "CREATE TABLE data_sync_partition_rows_p1 PARTITION OF data_sync_partition_rows FOR VALUES FROM (0) TO (100)",
            "CREATE TABLE data_sync_partition_rows_p2 PARTITION OF data_sync_partition_rows FOR VALUES FROM (100) TO (200)",
            "CREATE PUBLICATION pub_data_sync_partition_rows FOR TABLE data_sync_partition_rows",
        ] {
            server.execute(*ddl).await.unwrap();
        }

        let cluster = Cluster::new_test(&config());
        cluster.launch();

        let tables = tables_sync(
            &cluster,
            cluster.sharded_tables(),
            "pub_data_sync_partition_rows",
        )
        .await
        .unwrap();
        let partition = |name: &str| {
            tables
                .values()
                .flatten()
                .find(|table| table.table.name == name)
                .unwrap_or_else(|| panic!("publication holds partition {name}"))
                .clone()
        };
        let p1 = partition("data_sync_partition_rows_p1");
        let p2 = partition("data_sync_partition_rows_p2");
        assert_eq!(p1.table.parent_name, "data_sync_partition_rows");
        assert_eq!(p2.table.parent_name, "data_sync_partition_rows");

        server
            .execute("INSERT INTO data_sync_partition_rows VALUES (150)")
            .await
            .unwrap();

        assert!(
            shards_with_rows(&cluster, &p1.table)
                .await
                .unwrap()
                .is_empty(),
            "rows of a sibling partition must not count for this partition"
        );
        assert!(
            !shards_with_rows(&cluster, &p2.table)
                .await
                .unwrap()
                .is_empty(),
            "rows of the partition itself must count"
        );

        cluster.shutdown();
        for ddl in &[
            "DROP PUBLICATION IF EXISTS pub_data_sync_partition_rows",
            "DROP TABLE IF EXISTS data_sync_partition_rows",
        ] {
            server.execute(*ddl).await.unwrap();
        }
    }
}
