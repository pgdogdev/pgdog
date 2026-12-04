use pg_raw_parse::{Node, nodes};
use pgdog_config::{DataType, Hasher, LookupResult};
use pgdog_vector::Vector;

use super::Mapping;

/// Runtime representation of a sharded table, derived from [`pgdog_config::ShardedTableConfig`].
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct ShardedTable {
    pub(crate) database: String,
    pub(crate) name: Option<String>,
    pub(crate) prefix: bool,
    pub(crate) schema: Option<String>,
    pub(crate) column: String,
    pub(crate) primary: bool,
    pub(crate) centroids: Vec<Vector>,
    pub(crate) data_type: DataType,
    pub(crate) centroid_probes: usize,
    pub(crate) hasher: Hasher,
    pub(crate) mapping: Option<Mapping>,
    pub(crate) lookup_query: Option<String>,
    pub(crate) lookup_result: LookupResult,
}

impl ShardedTable {
    // Returns true if the INSERT sends the sharding key column (as opposed to relying on DEFAULT)
    pub(crate) fn insert_sends_key_column(&self, insert: &nodes::InsertStmt) -> bool {
        insert.cols().is_empty()
            || insert.cols().into_iter().any(|column| {
                matches!(column, Node::ResTarget(target) if target.name() == Some(self.column.as_str()))
            })
    }

    /// Whether `table` matches this table's configured name (or prefix).
    pub(crate) fn name_matches(&self, table: &str) -> bool {
        self.name.as_deref().is_some_and(|name| {
            if self.prefix {
                table.starts_with(name)
            } else {
                table == name
            }
        })
    }

    /// A configured schema restricts the rule when the table's schema is known.
    pub(crate) fn schema_matches(&self, schema: Option<&str>) -> bool {
        self.schema
            .as_deref()
            .zip(schema)
            .is_none_or(|(configured, actual)| configured == actual)
    }
}
