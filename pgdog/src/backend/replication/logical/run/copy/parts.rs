use std::collections::{HashMap, HashSet};

use super::super::ReshardingKey;
use super::{Cluster, Error, Lsn, PartKey, ReshardingId, Table};
use crate::backend::replication::logical::data_sync::shards_with_rows;

#[derive(Debug)]
pub(crate) struct CopyParts {
    pub(crate) run: ReshardingId,
    pub(crate) done: HashMap<usize, Vec<Table>>,
    pub(crate) pending: HashMap<usize, Vec<Table>>,
}

impl CopyParts {
    pub(crate) async fn new(
        run: ReshardingId,
        tables: HashMap<usize, Vec<Table>>,
        copied: &HashMap<PartKey, Lsn>,
        finished: bool,
        key: &ReshardingKey,
        dest: &Cluster,
    ) -> Result<Self, Error> {
        let mut parts = Self {
            run,
            done: HashMap::new(),
            pending: HashMap::new(),
        };
        for (shard, tables) in tables {
            for mut table in tables {
                match copied.get(&PartKey::new(&table, shard)) {
                    Some(lsn) => {
                        table.lsn = *lsn;
                        parts.done.entry(shard).or_default().push(table);
                    }
                    None => parts.pending.entry(shard).or_default().push(table),
                }
            }
        }
        parts.check_publication(copied, finished, key)?;
        parts.check_empty(dest).await?;
        Ok(parts)
    }

    fn check_publication(
        &self,
        copied: &HashMap<PartKey, Lsn>,
        finished: bool,
        key: &ReshardingKey,
    ) -> Result<(), Error> {
        let mut current = HashSet::new();
        for (shard, tables) in &self.done {
            for table in tables {
                current.insert(PartKey::new(table, *shard));
            }
        }

        let mut changed = vec![];
        for part in copied.keys() {
            if !current.contains(part) {
                changed.push(format!("{part} is no longer in the publication"));
            }
        }
        if finished {
            for (shard, tables) in &self.pending {
                for table in tables {
                    changed.push(format!("{} is not copied", PartKey::new(table, *shard)));
                }
            }
        }

        if changed.is_empty() {
            return Ok(());
        }
        changed.sort();
        Err(Error::ReshardingPublicationChanged {
            key: key.to_string(),
            parts: changed,
        })
    }

    async fn check_empty(&self, dest: &Cluster) -> Result<(), Error> {
        let copied: HashSet<_> = self
            .done
            .values()
            .flatten()
            .map(|table| (&table.table.schema, &table.table.name))
            .collect();

        let mut checked = HashSet::new();
        let mut not_empty = vec![];
        for table in self.pending.values().flatten() {
            let table = &table.table;
            let key = (&table.schema, &table.name);
            if copied.contains(&key) || !checked.insert(key) {
                continue;
            }
            let shards = shards_with_rows(dest, table).await?;
            if !shards.is_empty() {
                not_empty.push(format!("{table} on destination shards {shards:?}"));
            }
        }

        if not_empty.is_empty() {
            Ok(())
        } else {
            Err(Error::DestinationNotEmpty { tables: not_empty })
        }
    }
}
