use super::Error;
use super::publisher::{ShardTables, Table};
use crate::backend::pool::LbRequest;
use crate::backend::{Cluster, ShardedTables};
use crate::frontend::router::sharding::varchar;

/// Fetch the info about tables on shard and distribute the set of tables
/// between the shards.
///
/// # Invariants
///
/// - the omni-sharded tables should be present on all the shards and should have
///   identical content, this is due the fact that the omni-sharded table is
///   copied/replicated only from single shard (picked by the hash of its name)
///   and only this shard's data will be used to update the destination shards.
pub(crate) async fn tables_sync(
    source: &Cluster,
    // this should be [`ShardedTables`] configuration from the source cluster
    sharded_tables: &ShardedTables,
    publication: &str,
) -> Result<ShardTables, Error> {
    let mut result = ShardTables::new();

    let shards_count = source.shards().len();

    for shard in source.shards() {
        let mut primary = shard.primary(&LbRequest::default()).await?;
        let tables = Table::load(publication, &mut primary).await?;

        for table in tables {
            let shard_index = if table.is_sharded(sharded_tables) {
                // if table is sharded on source, then we push this table to this shard
                // so it'll be copied/replicated from this shard changes
                shard.number()
            } else {
                // the omnisharded table goes to only one shard, and it takes the
                // table from that shard to make sure we have the proper oid
                omnisharded_shard(&table.table.schema, &table.table.name, shards_count)
            };

            if shard_index == shard.number() {
                result.entry(shard_index).or_default().push(table);
            }
        }
    }

    if result.is_empty() {
        return Err(Error::EmptyPublication(publication.to_owned()));
    }

    for shard in source.shards() {
        result.entry(shard.number()).or_default();
    }

    Ok(result)
}

pub(crate) fn omnisharded_shard(schema: &str, name: &str, shards_count: usize) -> usize {
    let key = [schema.as_bytes(), &[0], name.as_bytes()].concat();
    // use reproducible hashing in order to generate the same shard id
    // for the same tables, even if the order has changed
    (varchar(&key) % shards_count as u64) as usize
}

#[cfg(test)]
mod test {
    use crate::backend::replication::logical::publisher::test::{
        PublicationTest, setup_publication_tables,
    };
    use crate::config::{DataType, Hasher, config};
    use crate::frontend::router::sharding::ShardedTable;

    use super::*;

    fn sharded_tables(names: &[&str]) -> ShardedTables {
        names
            .iter()
            .map(|name| ShardedTable {
                database: "pgdog".into(),
                name: Some((*name).into()),
                column: "id".into(),
                primary: true,
                data_type: DataType::Bigint,
                centroid_probes: 1,
                hasher: Hasher::Postgres,
                ..Default::default()
            })
            .collect::<Vec<_>>()
            .as_slice()
            .into()
    }

    async fn distribute(publication: &PublicationTest, sharded: &[&str]) -> Vec<Vec<String>> {
        let source = Cluster::new_test(&config());
        source.launch();

        let shards = source.shards().len();
        let distribution = tables_sync(&source, &sharded_tables(sharded), &publication.publication)
            .await
            .unwrap();

        source.shutdown();

        (0..shards)
            .map(|shard| {
                let mut names = distribution
                    .get(&shard)
                    .map(|tables| {
                        tables
                            .iter()
                            .map(|table| table.table.name.clone())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                names.sort();
                names
            })
            .collect()
    }

    fn shards_of(distribution: &[Vec<String>], name: &str) -> Vec<usize> {
        distribution
            .iter()
            .enumerate()
            .filter(|(_, names)| names.iter().any(|table| table == name))
            .map(|(shard, _)| shard)
            .collect()
    }

    #[tokio::test]
    async fn test_sharded_tables_go_to_every_shard() {
        crate::logger();

        let tables = ["tables_sync_sharded_one", "tables_sync_sharded_two"];
        let mut publication = setup_publication_tables("tables_sync_sharded_pub", &tables).await;

        let distribution = distribute(&publication, &tables).await;

        assert_eq!(distribution.len(), 2);
        assert_eq!(distribution[0], tables);
        assert_eq!(distribution[1], tables);

        publication.cleanup().await;
    }

    #[tokio::test]
    async fn test_omnisharded_tables_keep_their_shard() {
        crate::logger();

        let tables = [
            "tables_sync_omni_a",
            "tables_sync_omni_b",
            "tables_sync_omni_c",
            "tables_sync_omni_d",
        ];
        let mut all = setup_publication_tables("tables_sync_omni_pub", &tables).await;
        let before = distribute(&all, &[]).await;
        let mut part = setup_publication_tables("tables_sync_omni_part_pub", &tables[1..]).await;
        let after = distribute(&part, &[]).await;

        part.cleanup().await;
        all.cleanup().await;

        assert_eq!(before.len(), 2);
        for table in tables {
            assert_eq!(shards_of(&before, table).len(), 1, "{table} has one shard");
        }
        for table in &tables[1..] {
            assert_eq!(
                shards_of(&after, table),
                shards_of(&before, table),
                "{table} keeps its shard when the publication changes"
            );
        }
    }

    #[tokio::test]
    async fn test_mixed_tables_distribution() {
        crate::logger();

        let sharded = "tables_sync_mixed_sharded";
        let omni = [
            "tables_sync_mixed_omni_a",
            "tables_sync_mixed_omni_b",
            "tables_sync_mixed_omni_c",
        ];
        let tables = [omni[0], omni[1], omni[2], sharded];
        let mut publication = setup_publication_tables("tables_sync_mixed_pub", &tables).await;

        let distribution = distribute(&publication, &[sharded]).await;

        publication.cleanup().await;

        assert_eq!(distribution.len(), 2);
        assert_eq!(shards_of(&distribution, sharded), [0, 1]);
        for table in omni {
            assert_eq!(
                shards_of(&distribution, table).len(),
                1,
                "{table} has one shard"
            );
        }
    }
}
