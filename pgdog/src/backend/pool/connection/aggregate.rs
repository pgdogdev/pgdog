//! Aggregate buffer.

use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::mem;

use hashbrown::{HashTable, hash_table::Entry};

use crate::util::RowHasher;
use crate::{
    frontend::router::parser::{
        Aggregate, AggregateFunction, AggregateTarget,
        rewrite::statement::{
            aggregate::HelperKind,
            projection::{Positions, ProjectionRewritePlan},
        },
    },
    net::{
        Decoder,
        messages::{DataRow, Datum},
    },
};
use pgdog_postgres_types::{DataType, Error as TypeError};

pub(crate) use error::Error;

mod avg;
mod bit;
mod cmp;
mod concat;
mod distinct;
mod error;
mod sum;
mod variance;
#[path = "aggregate/count.rs"]
mod von;

/// GROUP BY <columns>
#[derive(Debug)]
struct Grouping {
    columns: Vec<(usize, Datum)>,
}

impl Grouping {
    /// Replaces `columns` with the row's GROUP BY values, keeping its capacity.
    fn fill(
        columns: &mut Vec<(usize, Datum)>,
        row: &DataRow,
        group_by: &[usize],
        decoder: &Decoder,
    ) {
        columns.clear();
        for idx in group_by {
            let value = match row.get_column(*idx, decoder) {
                Ok(column) => column.map(|column| column.value),
                // Equal keys have identical output text, so a key PgDog can't
                // decode (e.g. timestamptz with a +05:30 offset) groups by its bytes.
                Err(_) => row.get_raw(*idx).map(|data| {
                    if data.is_null {
                        Datum::Null
                    } else {
                        Datum::Unknown(data.data.clone())
                    }
                }),
            };
            if let Some(value) = value {
                columns.push((*idx, value));
            }
        }
    }
}

/// The aggregate accumulator.
///
/// This transforms distributed aggregate functions
/// into a single value.
#[derive(Debug)]
struct Accumulator<'a> {
    target: &'a AggregateTarget,
    state: State,
}

impl<'a> Accumulator<'a> {
    pub(crate) fn from_aggregate(
        aggregate: &'a Aggregate,
        helpers: &HashMap<usize, HelperColumns>,
        disjoint_distinct: Positions,
    ) -> Result<Vec<Self>, Error> {
        aggregate
            .targets()
            .iter()
            .map(|target| {
                let helper = helpers.get(&target.column()).copied().unwrap_or_default();

                let accumulator = Accumulator {
                    target,
                    state: State::new(target, helper, disjoint_distinct.contains(target.column()))?,
                };

                Ok(accumulator)
            })
            .collect()
    }

    /// Transform COUNT(*), MIN, MAX, etc., from multiple shards into a single value.
    fn accumulate(&mut self, row: &DataRow, decoder: &Decoder) -> Result<(), Error> {
        self.state.accumulate(row, decoder)
    }

    fn finalize(self) -> Result<Datum, Error> {
        self.state.finalize()
    }
}

#[derive(Debug)]
enum State {
    Avg(avg::Avg),
    Bit(bit::Bit),
    Cmp(cmp::Cmp),
    Concat(concat::Concat),
    /// Ah ah aaaaaaah
    Count(von::Count),
    Distinct(distinct::DistinctValues),
    Sum(sum::Sum),
    Variance(variance::Variance),
}

impl State {
    /// Construct a new aggregate state based on the function provided
    /// Errors if the function is not one we support.
    ///
    /// `disjoint_distinct` is set for a `DISTINCT` aggregate over the sharding
    /// key: shards never share a key, so it merges like the plain aggregate.
    fn new(
        target: &AggregateTarget,
        helper: HelperColumns,
        disjoint_distinct: bool,
    ) -> Result<Self, Error> {
        if let Some(reason) = target.unsupported() {
            return Err(Error::UnsupportedAggregation {
                function: target.function().to_string(),
                reason: reason.to_string(),
            });
        }
        match (
            target.function(),
            target.is_distinct() && !disjoint_distinct,
        ) {
            (AggregateFunction::Avg, false) => {
                let (Some(count), Some(sum)) = (helper.count, helper.sum) else {
                    return Err(Error::UnsupportedAggregation {
                        function: String::from("avg"),
                        reason: String::from(
                            "internal count or sum helper was missing (this is a bug in pgdog)",
                        ),
                    });
                };
                Ok(Self::Avg(avg::Avg::new(
                    target.column(),
                    count.into(),
                    sum.into(),
                )))
            }
            (AggregateFunction::Count, false) => Ok(Self::Count(von::Count::new(target.column()))),
            (
                function @ (AggregateFunction::Count
                | AggregateFunction::Sum
                | AggregateFunction::Avg
                | AggregateFunction::BitXor),
                true,
            ) if let Some(values_column) = helper.distinct_values => {
                let column = target.column();
                let values_column = values_column.into();
                Ok(Self::Distinct(match function {
                    AggregateFunction::Count => {
                        distinct::DistinctValues::count(column, values_column)
                    }
                    AggregateFunction::Sum => distinct::DistinctValues::sum(column, values_column),
                    AggregateFunction::BitXor => {
                        distinct::DistinctValues::bit_xor(column, values_column)
                    }
                    _ => distinct::DistinctValues::avg(column, values_column),
                }))
            }
            (AggregateFunction::Max, _) => Ok(Self::Cmp(cmp::Cmp::max(target.column()))),
            (AggregateFunction::Min, _) => Ok(Self::Cmp(cmp::Cmp::min(target.column()))),
            // false < true, so all shards agree when the smallest answer is true
            // and any shard agrees when the largest one is. DISTINCT changes
            // nothing for these, or for bit_and and bit_or: a value repeated
            // across shards doesn't change the answer.
            (AggregateFunction::BoolAnd, _) => Ok(Self::Cmp(cmp::Cmp::min(target.column()))),
            (AggregateFunction::BoolOr, _) => Ok(Self::Cmp(cmp::Cmp::max(target.column()))),
            (AggregateFunction::BitAnd, _) => Ok(Self::Bit(bit::Bit::and(target.column()))),
            (AggregateFunction::BitOr, _) => Ok(Self::Bit(bit::Bit::or(target.column()))),
            (AggregateFunction::BitXor, false) => Ok(Self::Bit(bit::Bit::xor(target.column()))),
            // x ^ x = 0: a value on two shards would cancel out, so DISTINCT
            // needs the shards' values, handled above.
            (AggregateFunction::BitXor, true) => Err(Error::UnsupportedAggregation {
                function: String::from("bit_xor"),
                reason: String::from(
                    "internal distinct values helper was missing (this is a bug in pgdog)",
                ),
            }),
            (AggregateFunction::Sum, false) => Ok(Self::Sum(sum::Sum::new(target.column()))),
            (AggregateFunction::Sum, true) => Err(Error::UnsupportedAggregation {
                function: String::from("sum"),
                reason: String::from("sum(DISTINCT ...) is not yet supported"),
            }),
            (
                f @ (AggregateFunction::VarPop
                | AggregateFunction::VarSamp
                | AggregateFunction::StddevPop
                | AggregateFunction::StddevSamp),
                false,
            ) => {
                let sumsq_col = helper.sumsq.ok_or_else(|| Error::UnsupportedAggregation {
                    function: f.to_string(),
                    reason: String::from(
                        "internal count helper was missing (this is a bug in pgdog)",
                    ),
                })?;
                let sum_col = helper.sum.ok_or_else(|| Error::UnsupportedAggregation {
                    function: f.to_string(),
                    reason: String::from(
                        "internal count helper was missing (this is a bug in pgdog)",
                    ),
                })?;
                let count_col = helper.count.ok_or_else(|| Error::UnsupportedAggregation {
                    function: f.to_string(),
                    reason: String::from(
                        "internal count helper was missing (this is a bug in pgdog)",
                    ),
                })?;
                let sample = matches!(
                    f,
                    AggregateFunction::VarSamp | AggregateFunction::StddevSamp
                );
                let sqrt = matches!(
                    f,
                    AggregateFunction::StddevPop | AggregateFunction::StddevSamp
                );
                Ok(Self::Variance(variance::Variance::new(
                    sumsq_col.into(),
                    sum_col.into(),
                    count_col.into(),
                    sample,
                    sqrt,
                )))
            }
            (
                f @ (AggregateFunction::Avg
                | AggregateFunction::Count
                | AggregateFunction::StddevPop
                | AggregateFunction::StddevSamp
                | AggregateFunction::VarPop
                | AggregateFunction::VarSamp),
                true,
            ) => Err(Error::UnsupportedAggregation {
                function: f.to_string(),
                reason: format!("{f}(DISTINCT ...) is not yet supported"),
            }),
            (AggregateFunction::ArrayAgg, _) => {
                Ok(Self::Concat(concat::Concat::array_agg(target.column())))
            }
            (AggregateFunction::JsonbAgg, _) => {
                Ok(Self::Concat(concat::Concat::jsonb_agg(target.column())))
            }
            (AggregateFunction::StringAgg, _) => {
                let delimiter = helper
                    .delimiter
                    .ok_or_else(|| Error::UnsupportedAggregation {
                        function: String::from("string_agg"),
                        reason: String::from(
                            "internal delimiter helper was missing (this is a bug in pgdog)",
                        ),
                    })?;
                Ok(Self::Concat(concat::Concat::string_agg(
                    target.column(),
                    delimiter.into(),
                )))
            }
            (AggregateFunction::Unrecognized(f), _) => Err(Error::UnsupportedAggregation {
                function: f.clone(),
                reason: format!("{f}() is not yet supported"),
            }),
        }
    }

    /// Merge the result from a single shard into the accumulated state.
    fn accumulate(&mut self, row: &DataRow, decoder: &Decoder) -> Result<(), Error> {
        match self {
            State::Avg(state) => {
                let count = row
                    .get_column_checked(state.count_helper, decoder)?
                    .value
                    .as_i64()?;
                let value = row
                    .get_column_checked(state.value_column(decoder), decoder)?
                    .value;
                state.accumulate(value, count)
            }
            State::Bit(state) => {
                state.accumulate(row.get_column_checked(state.column, decoder)?.value)
            }
            State::Cmp(state) => state
                .accumulate(row.get_column_checked(state.column, decoder)?.value)
                .map_err(Into::into),
            State::Concat(state) => {
                let raw = |column| {
                    row.get_raw(column)
                        .filter(|data| !data.is_null)
                        .map(|data| &data.data)
                };
                let type_oid = decoder
                    .row_description()
                    .field(state.column)
                    .map_or(0, |field| field.type_oid);
                state.accumulate(
                    raw(state.column),
                    state.delimiter_column.and_then(raw),
                    type_oid,
                    decoder.get_format(state.column),
                )
            }
            State::Count(state) => state
                .accumulate(row.get_column_checked(state.column, decoder)?.value)
                .map_err(Into::into),
            State::Distinct(state) => {
                let result = row.get_column_checked(state.column, decoder)?.value;
                let values = row.get_column_checked(state.values_column, decoder)?.value;
                state.accumulate(result, values)
            }
            State::Sum(state) => state
                .accumulate(row.get_column_checked(state.column, decoder)?.value)
                .map_err(Into::into),
            State::Variance(state) => {
                let sumsq = row.get_column_checked(state.sumsq_col(), decoder)?.value;
                let sum = row.get_column_checked(state.sum_col(), decoder)?.value;
                let count = row.get_column_checked(state.count_col(), decoder)?.value;
                state.accumulate(sumsq, sum, count).map_err(Into::into)
            }
        }
    }

    /// Perform any final work needed and compute the result of the function
    fn finalize(self) -> Result<Datum, Error> {
        match self {
            State::Avg(state) => Ok(state.finalize()?),
            State::Bit(state) => Ok(state.finalize()),
            State::Cmp(state) => Ok(state.finalize()),
            State::Concat(state) => Ok(state.finalize()),
            State::Count(state) => state.finalize().map_err(Into::into),
            State::Distinct(state) => state.finalize(),
            State::Sum(state) => Ok(state.finalize()),
            State::Variance(state) => Ok(state.finalize()?),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
/// Positions of a target's helper columns. Postgres sends at most 1664
/// columns (`MaxTupleAttributeNumber`), so a `u16` holds any of them, and this
/// stays small: one is built per aggregate on every request.
struct HelperColumns {
    count: Option<u16>,
    sum: Option<u16>,
    sumsq: Option<u16>,
    distinct_values: Option<u16>,
    delimiter: Option<u16>,
}

/// A column position as stored in `HelperColumns`.
fn helper_column(index: usize) -> Option<u16> {
    u16::try_from(index).ok()
}

// Provides everything needed (plus Grouping struct) to re-build a singular output row.
#[derive(Debug)]
struct GroupState<'a> {
    // Aggregate functions.
    accumulators: Vec<Accumulator<'a>>,
    // Columns that Postgres permits only when functionally dependent on grouping.
    passthrough: Vec<(usize, Datum)>,
}

impl GroupState<'_> {
    fn accumulate(&mut self, row: &DataRow, decoder: &Decoder) -> Result<(), Error> {
        self.accumulators
            .iter_mut()
            .try_for_each(|accumulator| accumulator.accumulate(row, decoder))
    }
}

#[derive(Debug)]
pub(super) struct Aggregates<'a> {
    /// Each group's key hash is computed once per row, for both the lookup
    /// and the insert.
    groups: HashTable<(Grouping, GroupState<'a>)>,
    hasher: RowHasher,
    decoder: &'a Decoder,
    aggregate: &'a Aggregate,
    helper_columns: HashMap<usize, HelperColumns>,
    disjoint_distinct: Positions,
}

impl<'a> Aggregates<'a> {
    pub(super) fn new(
        decoder: &'a Decoder,
        aggregate: &'a Aggregate,
        plan: Option<&ProjectionRewritePlan>,
    ) -> Option<Self> {
        let mut helper_columns: HashMap<usize, HelperColumns> = HashMap::new();

        for target in aggregate.targets() {
            let key = target.column();
            match target.function() {
                AggregateFunction::Count => {
                    helper_columns.entry(key).or_default().count = helper_column(key);
                }
                AggregateFunction::Sum => {
                    helper_columns.entry(key).or_default().sum = helper_column(key);
                }
                _ => {}
            }
        }

        if let Some(plan) = plan {
            for helper in &plan.aggregate_helpers {
                let Some(index) = decoder.row_description().field_index(&helper.alias) else {
                    continue;
                };

                let entry = helper_columns.entry(helper.target_column).or_default();
                let index = helper_column(index);
                match helper.kind {
                    HelperKind::Count => entry.count = index,
                    HelperKind::Sum => entry.sum = index,
                    HelperKind::SumSquares => entry.sumsq = index,
                    HelperKind::DistinctValues => entry.distinct_values = index,
                    HelperKind::Delimiter => entry.delimiter = index,
                }
            }
        }

        let helpers_present = aggregate.targets().iter().all(|target| {
            let key = target.column();
            match target.function() {
                // The average is the shards' sums over their counts.
                // `avg(DISTINCT x)` is computed from the distinct values and
                // may have only those.
                AggregateFunction::Avg => helper_columns.get(&key).is_some_and(|columns| {
                    columns.count.is_some() && columns.sum.is_some()
                        || columns.distinct_values.is_some()
                }),
                AggregateFunction::StddevPop
                | AggregateFunction::StddevSamp
                | AggregateFunction::VarPop
                | AggregateFunction::VarSamp => helper_columns
                    .get(&key)
                    .map(|columns| {
                        columns.count.is_some() && columns.sum.is_some() && columns.sumsq.is_some()
                    })
                    .unwrap_or(false),
                // Calls PgDog can't merge have no helper and get an error.
                AggregateFunction::StringAgg => {
                    target.unsupported().is_some()
                        || helper_columns
                            .get(&key)
                            .is_some_and(|columns| columns.delimiter.is_some())
                }
                _ => true,
            }
        });

        // FIXME(sage): Indicates the rewriter didn't run. This is expected for
        // direct-to-shard and explain, but we should avoid calling this
        // function at all for those queries and treat missing helpers as an
        // error in order to catch bugs
        if helpers_present {
            Some(Self {
                decoder,
                groups: HashTable::new(),
                hasher: RowHasher::default(),
                aggregate,
                helper_columns,
                disjoint_distinct: plan.map(|plan| plan.disjoint_distinct).unwrap_or_default(),
            })
        } else {
            None
        }
    }

    /// Merge the shards' rows into their groups, freeing each row once it's
    /// merged. Each group's row is built when the returned iterator reaches it.
    pub(super) fn aggregate(
        mut self,
        rows: VecDeque<DataRow>,
    ) -> Result<impl Iterator<Item = Result<DataRow, Error>> + 'a, Error> {
        // Determine which columns don't belong to GROUP BY or an aggregate function.
        let num_cols = self.decoder.row_description().fields.len();
        let mut covered_indices = vec![false; num_cols];

        for idx in self.aggregate.group_by() {
            covered_indices[*idx] = true;
        }
        for target in self.aggregate.targets() {
            covered_indices[target.column()] = true;
        }

        let passthrough_indices: Vec<usize> =
            (0..num_cols).filter(|idx| !covered_indices[*idx]).collect();

        let group_by = self.aggregate.group_by();
        // Most rows belong to a group that already exists, so the key is built
        // in this buffer and only kept when it starts a new group.
        let mut key = Vec::with_capacity(group_by.len());
        for row in rows {
            Grouping::fill(&mut key, &row, group_by, self.decoder);
            let hash = self.hasher.hash_one(key.as_slice());
            let hasher = &self.hasher;
            // One probe finds the group or the slot for a new one.
            let entry = self.groups.entry(
                hash,
                |(grouping, _)| grouping.columns == key,
                |(grouping, _)| hasher.hash_one(grouping.columns.as_slice()),
            );
            let state = match entry {
                Entry::Occupied(group) => &mut group.into_mut().1,
                Entry::Vacant(slot) => {
                    let accumulators = Accumulator::from_aggregate(
                        self.aggregate,
                        &self.helper_columns,
                        self.disjoint_distinct,
                    )?;

                    // Gather all col vals corresponding to list of passthrough indices.
                    let mut passthrough = Vec::new();
                    for idx in &passthrough_indices {
                        if let Some(column) = row.get_column(*idx, self.decoder)? {
                            passthrough.push((*idx, column.value));
                        }
                    }

                    let columns = mem::replace(&mut key, Vec::with_capacity(group_by.len()));
                    let group = GroupState {
                        accumulators,
                        passthrough,
                    };
                    &mut slot.insert((Grouping { columns }, group)).into_mut().1
                }
            };
            state.accumulate(&row, self.decoder)?;
        }

        let decoder = self.decoder;
        Ok(self
            .groups
            .into_iter()
            .map(move |(grouping, state)| group_row(grouping, state, decoder)))
    }
}

/// The row of one merged group.
fn group_row(
    grouping: Grouping,
    state: GroupState<'_>,
    decoder: &Decoder,
) -> Result<DataRow, Error> {
    //
    // Aggregate rules in Postgres dictate that the only
    // columns present in the row are either:
    //
    // 1. part of the GROUP BY, which means they are
    //    stored in the grouping
    // 2. are aggregate functions, which means they
    //    are stored in the accumulator
    // 3. "when the ungrouped column is functionally dependent on the grouped columns"
    //    Postgres recognizes such a case ONLY when the primary key is grouped,
    //    thus every row in the group would carry the same value.
    //    This is because each group would have exactly one row.

    // Handle #1
    let mut row = DataRow::new();
    for (idx, datum) in grouping.columns {
        row.insert(idx, datum.encode(decoder.get_format(idx))?, datum.is_null());
    }

    // Handle #2
    for acc in state.accumulators {
        let target_column = acc.target.column();
        let datum = acc.finalize()?;
        row.insert(
            target_column,
            datum.encode(decoder.get_format(target_column))?,
            datum.is_null(),
        );
    }

    // Handle #3
    // Why do we add every single passthrough column, instead of just func. dependent ones?
    // Postgres will error-out if a projected ungrouped column isn't covered by a grouped primary key.
    // Therefore, we will not get to this portion of code that aggregates results,
    // as we have a guarantee that we will receive valid data in that aspect.
    for (target_column, datum) in state.passthrough {
        row.insert(
            target_column,
            datum.encode(decoder.get_format(target_column))?,
            datum.is_null(),
        );
    }

    Ok(row)
}

/// Adds `rhs` to `lhs`.
///
/// Returns an error when the values have different types, the type does not
/// support addition, or the sum does not fit in the type.
///
/// The behavior of this function diverges from postgres when handling NULL.
/// When calculating x + NULL, we will return x, while postgres will return NULL
#[allow(clippy::unnecessary_lazy_evaluations)]
fn checked_add_assign(lhs: &mut Datum, rhs: Datum) -> Result<(), TypeError> {
    use Datum::*;
    match (lhs, rhs) {
        (Bigint(a), Bigint(b)) => {
            *a = (*a)
                .checked_add(b)
                .ok_or_else(|| TypeError::NumericOutOfRange(DataType::Bigint))?;
        }
        (Integer(a), Integer(b)) => {
            *a = (*a)
                .checked_add(b)
                .ok_or_else(|| TypeError::NumericOutOfRange(DataType::Integer))?;
        }
        (SmallInt(a), SmallInt(b)) => {
            *a = (*a)
                .checked_add(b)
                .ok_or_else(|| TypeError::NumericOutOfRange(DataType::SmallInt))?;
        }
        (Interval(a), Interval(b)) => *a += b,
        (Numeric(a), Numeric(b)) => {
            *a = (*a)
                .checked_add(b)
                .ok_or_else(|| TypeError::NumericOutOfRange(DataType::Numeric))?;
        }
        (Float(a), Float(b)) => a.0 += b.0,
        (Double(a), Double(b)) => a.0 += b.0,
        (a @ Datum::Null, b) => *a = b,
        (_, Datum::Null) => {}
        (a, b) if mem::discriminant(a) != mem::discriminant(&b) => {
            return Err(TypeError::IncompatibleTypes(a.data_type(), b.data_type()));
        }
        (a, _) => {
            return Err(TypeError::InvalidOperation {
                op: "add",
                ty: a.data_type(),
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::net::{
        Decoder,
        messages::{Field, Format, RowDescription},
    };
    use bytes::Bytes;
    use pg_raw_parse::Node;
    use pgdog_postgres_types::{Double, Numeric};
    use rust_decimal::Decimal;
    use std::assert_matches;
    use std::collections::VecDeque;

    fn integer_field(name: &str) -> Field {
        Field {
            name: name.into(),
            table_oid: 0,
            column: 0,
            type_oid: 23, // PostgreSQL OID for int4/integer
            type_size: 4,
            type_modifier: -1,
            format: 0,
        }
    }

    fn integer_array_field(name: &str) -> Field {
        Field {
            name: name.into(),
            table_oid: 0,
            column: 0,
            type_oid: 1007,
            type_size: -1,
            type_modifier: -1,
            format: 0,
        }
    }

    fn interval_array_field(name: &str) -> Field {
        Field {
            name: name.into(),
            table_oid: 0,
            column: 0,
            type_oid: 1187,
            type_size: -1,
            type_modifier: -1,
            format: 0,
        }
    }

    /// Every merged row, in no particular order.
    fn merge(
        aggregates: Option<Aggregates<'_>>,
        rows: VecDeque<DataRow>,
    ) -> Result<VecDeque<DataRow>, Error> {
        aggregates.expect("aggregates").aggregate(rows)?.collect()
    }

    fn parse(stmt: &str) -> Aggregate {
        let ast = pg_raw_parse::parse(stmt).unwrap();
        let Node::SelectStmt(stmt) = ast.stmts().next().unwrap() else {
            panic!("not a select")
        };
        Aggregate::parse(stmt, &Default::default())
    }

    #[test]
    fn aggregate_count_with_int_typecast() {
        // Regression test for https://github.com/pgdogdev/pgdog/issues/861
        // SELECT COUNT(*)::int returns int4 from each shard; the accumulator
        // must merge the per-shard values and preserve the requested type.
        let aggregate = parse("SELECT COUNT(*)::int FROM users");

        let rd = RowDescription::new(&[integer_field("count")]);
        let decoder = Decoder::from(rd);

        let mut rows = VecDeque::new();
        let mut shard0 = DataRow::new();
        shard0.add("2");
        rows.push_back(shard0);

        let mut shard1 = DataRow::new();
        shard1.add("3");
        rows.push_back(shard1);

        let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

        assert_eq!(result.len(), 1);
        let row = result.pop_front().unwrap();
        let total_count = row.get::<i32>(0, Format::Text).unwrap();
        assert_eq!(total_count, 5);
    }

    #[test]
    fn aggregate_count_distinct_on_sharding_key_sums_shard_counts() {
        let aggregate = parse("SELECT grp, COUNT(DISTINCT id)::int FROM users GROUP BY grp");
        let decoder = Decoder::from(RowDescription::new(&[
            integer_field("grp"),
            integer_field("count"),
        ]));

        // (grp, distinct ids on the shard)
        let rows = [("1", "2"), ("2", "1"), ("1", "3")]
            .into_iter()
            .map(|(grp, count)| {
                let mut row = DataRow::new();
                row.add(grp).add(count);
                row
            })
            .collect::<VecDeque<_>>();

        // Shards may share values of any other column, so the counts can't be added.
        let unplanned = merge(Aggregates::new(&decoder, &aggregate, None), rows.clone());
        assert!(matches!(
            unplanned,
            Err(Error::UnsupportedAggregation { .. })
        ));

        let plan = ProjectionRewritePlan {
            disjoint_distinct: Positions::from_iter([1]),
            ..Default::default()
        };
        let merged = merge(Aggregates::new(&decoder, &aggregate, Some(&plan)), rows).unwrap();
        let mut counts = merged
            .iter()
            .map(|row| {
                (
                    row.get::<i32>(0, Format::Text).unwrap(),
                    row.get::<i32>(1, Format::Text).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        counts.sort_unstable();
        assert_eq!(counts, [(1, 5), (2, 1)]);
    }

    #[test]
    fn aggregate_sum_avg_distinct_on_sharding_key_merge_like_plain() {
        use crate::frontend::router::parser::rewrite::statement::aggregate::AggregateHelper;

        let aggregate = parse("SELECT SUM(DISTINCT id), AVG(DISTINCT id) FROM users");
        let decoder = Decoder::from(RowDescription::new(&[
            Field::numeric("sum"),
            Field::numeric("avg"),
            Field::bigint("__pgdog_count_col1"),
            Field::numeric("__pgdog_sum_col1"),
        ]));

        // (sum, avg, count) of the ids on each shard: {1, 2, 3} and {10, 20}.
        // The hidden sum helper of the average equals the selected sum.
        let rows = [("6", "2", "3"), ("30", "15", "2")]
            .into_iter()
            .map(|(sum, avg, count)| {
                let mut row = DataRow::new();
                row.add(sum).add(avg).add(count).add(sum);
                row
            })
            .collect::<VecDeque<_>>();

        let mut plan = ProjectionRewritePlan {
            aggregate_helpers: [
                (HelperKind::Count, "__pgdog_count_col1"),
                (HelperKind::Sum, "__pgdog_sum_col1"),
            ]
            .map(|(kind, alias)| AggregateHelper {
                target_column: 1,
                distinct: true,
                kind,
                alias: alias.into(),
            })
            .into(),
            ..Default::default()
        };

        // Shards may share values of any other column, so they can't be merged.
        let unplanned = merge(
            Aggregates::new(&decoder, &aggregate, Some(&plan)),
            rows.clone(),
        );
        assert!(matches!(
            unplanned,
            Err(Error::UnsupportedAggregation { .. })
        ));

        plan.disjoint_distinct = Positions::from_iter([0, 1]);
        let mut merged = merge(Aggregates::new(&decoder, &aggregate, Some(&plan)), rows).unwrap();

        assert_eq!(merged.len(), 1);
        let row = merged.pop_front().unwrap();
        let value = |column| {
            row.get::<Numeric>(column, Format::Text)
                .and_then(|numeric| numeric.as_decimal().copied())
        };
        assert_eq!(value(0), Some(Decimal::from(36)));
        assert_eq!(value(1), Some(Decimal::new(72, 1)));
    }

    #[test]
    fn aggregate_count_distinct_counts_the_union_of_shard_values() {
        use crate::frontend::router::parser::rewrite::statement::aggregate::AggregateHelper;

        let aggregate = parse("SELECT grp, COUNT(DISTINCT name)::int FROM users GROUP BY grp");
        let mut values = integer_field("__pgdog_distinct_col1");
        values.type_oid = 1009; // text[]
        let decoder = Decoder::from(RowDescription::new(&[
            integer_field("grp"),
            integer_field("count"),
            values,
        ]));
        let plan = ProjectionRewritePlan {
            aggregate_helpers: vec![AggregateHelper {
                target_column: 1,
                distinct: true,
                kind: HelperKind::DistinctValues,
                alias: "__pgdog_distinct_col1".into(),
            }],
            ..Default::default()
        };

        // (grp, distinct names on the shard, the names). Both shards have "b"
        // in group 1, and one of them has only NULL names in group 2.
        let rows = [
            ("1", "2", "{a,b}"),
            ("2", "0", "{NULL}"),
            ("1", "2", "{b,c}"),
            ("2", "1", "{d,NULL}"),
        ]
        .into_iter()
        .map(|row| DataRow::from_columns(vec![row.0, row.1, row.2]))
        .collect::<VecDeque<_>>();

        let merged = merge(
            Aggregates::new(&decoder, &aggregate, Some(&plan)),
            rows.clone(),
        )
        .unwrap();
        let mut counts = merged
            .iter()
            .map(|row| {
                (
                    row.get::<i32>(0, Format::Text).unwrap(),
                    row.get::<i32>(1, Format::Text).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        counts.sort_unstable();
        // Adding the shard counts would give 4 for group 1.
        assert_eq!(counts, [(1, 3), (2, 1)]);

        // A type PgDog doesn't decode can't be compared.
        let mut values = integer_field("__pgdog_distinct_col1");
        values.type_oid = 3807; // jsonb[]
        let decoder = Decoder::from(RowDescription::new(&[
            integer_field("grp"),
            integer_field("count"),
            values,
        ]));
        let unsupported = merge(Aggregates::new(&decoder, &aggregate, Some(&plan)), rows);
        assert!(matches!(
            unsupported,
            Err(Error::UnsupportedAggregation { .. })
        ));
    }

    #[test]
    fn aggregate_joins_arrays_and_strings_per_group() {
        use crate::frontend::router::parser::rewrite::statement::aggregate::AggregateHelper;

        let aggregate = parse(
            "SELECT grp, array_agg(name), string_agg(name, ' | '), jsonb_agg(name) FROM users GROUP BY grp",
        );
        let field = |name: &str, type_oid| Field {
            type_oid,
            ..integer_field(name)
        };
        let decoder = Decoder::from(RowDescription::new(&[
            integer_field("grp"),
            field("array_agg", 1009),
            field("string_agg", 25),
            field("jsonb_agg", 3802),
            field("__pgdog_delimiter_col2", 25),
        ]));
        let plan = ProjectionRewritePlan {
            aggregate_helpers: vec![AggregateHelper {
                target_column: 2,
                distinct: false,
                kind: HelperKind::Delimiter,
                alias: "__pgdog_delimiter_col2".into(),
            }],
            ..Default::default()
        };

        let rows = [
            ("1", "{a,b}", "a | b", r#"["a", "b"]"#),
            ("2", "{c}", "c", r#"["c"]"#),
            ("1", "{NULL}", "", "[null]"),
        ]
        .into_iter()
        .map(|(grp, array, string, jsonb)| {
            let mut row = DataRow::from_columns(vec![grp, array, string, jsonb, " | "]);
            // Group 1's names on the second shard are all NULL.
            if array == "{NULL}" {
                row.insert(2, "", true);
            }
            row
        })
        .collect::<VecDeque<_>>();

        let mut merged = merge(Aggregates::new(&decoder, &aggregate, Some(&plan)), rows)
            .unwrap()
            .into_iter()
            .map(|row| {
                (1..4)
                    .map(|column| row.get::<String>(column, Format::Text).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        merged.sort();
        assert_eq!(
            merged,
            [
                ["{a,b,NULL}", "a | b", r#"["a", "b", null]"#],
                ["{c}", "c", r#"["c"]"#],
            ]
        );

        // ORDER BY inside the call can't be kept across shards.
        let ordered = parse("SELECT array_agg(name ORDER BY name) FROM users");
        let rows = VecDeque::from([DataRow::from_columns(vec!["{a}"])]);
        let error = merge(Aggregates::new(&decoder, &ordered, None), rows);
        assert!(matches!(
            error,
            Err(Error::UnsupportedAggregation { function, .. }) if function == "array_agg"
        ));
    }

    #[test]
    fn aggregate_bit_xor_distinct_uses_each_value_once() {
        use crate::frontend::router::parser::rewrite::statement::aggregate::AggregateHelper;

        let aggregate =
            parse("SELECT grp, bit_xor(num), bit_xor(DISTINCT num) FROM users GROUP BY grp");
        let mut values = integer_field("__pgdog_distinct_col2");
        values.type_oid = 1007; // int4[]
        let decoder = Decoder::from(RowDescription::new(&[
            integer_field("grp"),
            integer_field("bit_xor"),
            integer_field("bit_xor"),
            values,
        ]));
        let plan = ProjectionRewritePlan {
            aggregate_helpers: vec![AggregateHelper {
                target_column: 2,
                distinct: true,
                kind: HelperKind::DistinctValues,
                alias: "__pgdog_distinct_col2".into(),
            }],
            ..Default::default()
        };

        // Shard 1 has 5, 5, 3 and shard 2 has 5, 12 in group 1.
        let rows = [("1", "3", "6", "{3,5}"), ("1", "9", "9", "{5,12}")]
            .into_iter()
            .map(|row| DataRow::from_columns(vec![row.0, row.1, row.2, row.3]))
            .collect::<VecDeque<_>>();

        let merged = merge(Aggregates::new(&decoder, &aggregate, Some(&plan)), rows).unwrap();
        let row = merged.front().unwrap();
        // All values: 5 ^ 5 ^ 3 ^ 5 ^ 12. Distinct values: 3 ^ 5 ^ 12.
        assert_eq!(row.get::<i32>(1, Format::Text), Some(3 ^ 9));
        assert_eq!(row.get::<i32>(2, Format::Text), Some(3 ^ 5 ^ 12));
    }

    #[test]
    fn aggregate_count_preserves_binary_result_types() {
        use pgdog_postgres_types::{Float, Numeric};

        for (cast, oid, partial, expected) in [
            ("smallint", 21, Datum::SmallInt(3), Datum::SmallInt(6)),
            ("integer", 23, Datum::Integer(3), Datum::Integer(6)),
            ("bigint", 20, Datum::Bigint(3), Datum::Bigint(6)),
            (
                "real",
                700,
                Datum::Float(Float(3.0)),
                Datum::Float(Float(6.0)),
            ),
            (
                "double precision",
                701,
                Datum::Double(Double(3.0)),
                Datum::Double(Double(6.0)),
            ),
            (
                "numeric",
                1700,
                Datum::Numeric(Numeric::from(3_i64)),
                Datum::Numeric(Numeric::from(6_i64)),
            ),
        ] {
            let aggregate = parse(&format!("SELECT COUNT(*)::{cast} FROM users"));
            let mut field = integer_field("count");
            field.type_oid = oid;
            field.format = 1;
            let decoder = Decoder::from(RowDescription::new(&[field]));
            let mut rows = VecDeque::new();
            for _ in 0..2 {
                let mut row = DataRow::new();
                row.add(
                    partial
                        .encode(Format::Binary)
                        .expect("encode partial count"),
                );
                rows.push_back(row);
            }
            let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows)
                .expect("merge partial counts");
            let row = result.pop_front().expect("count result");
            assert_eq!(
                row.get_column_checked(0, &decoder)
                    .expect("decode count")
                    .value,
                expected,
                "COUNT(*)::{cast}"
            );
        }
    }

    #[test]
    fn aggregate_max_min_compare_money_inet_by_value() {
        let aggregate = parse("SELECT MAX(price), MIN(price) FROM samples");

        for (oid, shards, max, min) in [
            (790, ["₹1,000.00", "₹5.00"], "₹1,000.00", "₹5.00"),
            (869, ["10.0.0.10", "9.0.0.1"], "10.0.0.10", "9.0.0.1"),
        ] {
            let mut max_field = integer_field("max");
            max_field.type_oid = oid;
            let mut min_field = integer_field("min");
            min_field.type_oid = oid;
            let decoder = Decoder::from(RowDescription::new(&[max_field, min_field]));

            let rows = shards
                .into_iter()
                .map(|value| DataRow::from_columns(vec![value, value]))
                .collect::<VecDeque<_>>();
            let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

            assert_eq!(result.len(), 1);
            let row = result.pop_front().unwrap();
            assert_eq!(row.column(0), Some(Bytes::from(max)), "MAX for oid {oid}");
            assert_eq!(row.column(1), Some(Bytes::from(min)), "MIN for oid {oid}");
        }
    }

    #[test]
    fn aggregate_max_min_compare_dates_by_day() {
        let aggregate = parse("SELECT MAX(born), MIN(born) FROM samples");
        let binary = |days: i32| Bytes::copy_from_slice(&days.to_be_bytes());

        // (format, date on each shard, MAX, MIN)
        for (format, shards, max, min) in [
            // Dates before 2000 are negative day numbers, whose bytes sort last.
            (
                Format::Binary,
                [binary(-1), binary(9_000)],
                binary(9_000),
                binary(-1),
            ),
            (
                Format::Binary,
                [binary(i32::MIN), binary(-3_000)],
                binary(-3_000),
                binary(i32::MIN),
            ),
            // As text, a BC date and a five digit year sort by their first digits.
            (
                Format::Text,
                [Bytes::from("2024-01-01 BC"), Bytes::from("0001-01-01")],
                Bytes::from("0001-01-01"),
                Bytes::from("2024-01-01 BC"),
            ),
            (
                Format::Text,
                [Bytes::from("10000-01-01"), Bytes::from("9999-12-31")],
                Bytes::from("10000-01-01"),
                Bytes::from("9999-12-31"),
            ),
        ] {
            let field = |name| {
                let mut field = integer_field(name);
                field.type_oid = 1082;
                field.format = format as i16;
                field
            };
            let decoder = Decoder::from(RowDescription::new(&[field("max"), field("min")]));

            let rows = shards
                .into_iter()
                .map(|value| DataRow::from_columns(vec![value.clone(), value]))
                .collect::<VecDeque<_>>();
            let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

            assert_eq!(result.len(), 1);
            let row = result.pop_front().unwrap();
            assert_eq!(row.column(0), Some(max), "MAX in {format:?}");
            assert_eq!(row.column(1), Some(min), "MIN in {format:?}");
        }
    }

    #[test]
    fn aggregate_group_by_money_inet_merges_equal_values() {
        let aggregate = parse("SELECT key, COUNT(*) FROM samples GROUP BY 1");

        for (oid, shards, expected) in [
            (
                790,
                [("$5.00", "2"), ("$1,000.00", "1"), ("$5.00", "3")],
                [("$1,000.00", 1), ("$5.00", 5)],
            ),
            (
                869,
                [("10.0.0.1", "2"), ("9.0.0.1", "1"), ("10.0.0.1/32", "3")],
                [("10.0.0.1", 5), ("9.0.0.1", 1)],
            ),
        ] {
            let mut key = integer_field("key");
            key.type_oid = oid;
            let decoder = Decoder::from(RowDescription::new(&[key, Field::bigint("count")]));

            let rows = shards
                .into_iter()
                .map(|(key, count)| DataRow::from_columns(vec![key, count]))
                .collect::<VecDeque<_>>();
            let result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

            let mut groups = result
                .iter()
                .map(|row| (row.column(0).unwrap(), row.get_int(1, true).unwrap()))
                .collect::<Vec<_>>();
            groups.sort();
            let expected = expected
                .map(|(key, count)| (Bytes::from(key), count))
                .to_vec();
            assert_eq!(groups, expected, "GROUP BY oid {oid}");
        }
    }

    #[test]
    fn aggregate_group_by_merges_rows() {
        let aggregate = parse("SELECT price, SUM(quantity) FROM menu GROUP BY 1");

        let rd = RowDescription::new(&[Field::double("price"), Field::bigint("sum")]);
        let decoder = Decoder::from(rd);

        let mut rows = VecDeque::new();
        let mut shard0 = DataRow::new();
        shard0.add(10.0_f64).add(5_i64);
        rows.push_back(shard0);
        let mut shard1 = DataRow::new();
        shard1.add(10.0_f64).add(7_i64);
        rows.push_back(shard1);
        let mut shard2 = DataRow::new();
        shard2.add(20.0_f64).add(4_i64);
        rows.push_back(shard2);

        let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

        assert_eq!(result.len(), 2);
        let mut groups: Vec<(f64, i64)> = result
            .drain(..)
            .map(|row| {
                let price = row.get::<Double>(0, Format::Text).unwrap().0;
                let sum = row.get::<i64>(1, Format::Text).unwrap();
                (price, sum)
            })
            .collect();
        groups.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
        assert_eq!(groups[0], (10.0, 12));
        assert_eq!(groups[1], (20.0, 4));
    }

    #[test]
    fn aggregate_group_by_finds_groups_after_new_ones_start() {
        let aggregate = parse("SELECT city, region, COUNT(*) FROM visits GROUP BY 1, 2");
        let rd = RowDescription::new(&[
            Field::text("city"),
            Field::text("region"),
            Field::bigint("count"),
        ]);
        let decoder = Decoder::from(rd);

        // Groups recur after other groups start, and a key holds a NULL.
        let rows = [
            ("Paris", Some("FR"), 5),
            ("Lima", None, 1),
            ("Paris", Some("FR"), 2),
            ("Paris", Some("TX"), 4),
            ("Lima", None, 3),
            ("Paris", Some("FR"), 6),
        ]
        .into_iter()
        .map(|(city, region, count)| {
            let mut row = DataRow::new();
            row.add(city);
            match region {
                Some(region) => row.add(region),
                None => row.insert(1, "", true),
            };
            row.add(count as i64);
            row
        })
        .collect();

        let mut groups: Vec<(String, Option<String>, i64)> =
            merge(Aggregates::new(&decoder, &aggregate, None), rows)
                .unwrap()
                .into_iter()
                .map(|row| {
                    (
                        row.get::<String>(0, Format::Text).unwrap(),
                        row.get_raw(1)
                            .filter(|region| !region.is_null)
                            .and_then(|_| row.get::<String>(1, Format::Text)),
                        row.get::<i64>(2, Format::Text).unwrap(),
                    )
                })
                .collect();
        groups.sort();

        assert_eq!(
            groups,
            [
                ("Lima".into(), None, 4),
                ("Paris".into(), Some("FR".into()), 13),
                ("Paris".into(), Some("TX".into()), 4),
            ]
        );
    }

    #[test]
    fn aggregate_group_by_multidimensional_arrays_uses_raw_bytes() {
        let aggregate = parse("SELECT matrix, COUNT(*) FROM samples GROUP BY 1");

        let rd = RowDescription::new(&[integer_array_field("matrix"), Field::bigint("count")]);
        let decoder = Decoder::from(rd);

        let mut rows = VecDeque::new();

        let mut shard0 = DataRow::new();
        shard0.add(Bytes::from_static(b"{{1,2},{3,4}}")).add(1_i64);
        rows.push_back(shard0);

        let mut shard1 = DataRow::new();
        shard1.add(Bytes::from_static(b"{{1,2},{3,4}}")).add(1_i64);
        rows.push_back(shard1);

        let mut shard2 = DataRow::new();
        shard2.add(Bytes::from_static(b"{{5,6},{7,8}}")).add(1_i64);
        rows.push_back(shard2);

        let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

        let mut groups: Vec<(String, i64)> = result
            .drain(..)
            .map(|row| {
                let matrix = row.get::<String>(0, Format::Text).unwrap();
                let count = row.get::<i64>(1, Format::Text).unwrap();
                (matrix, count)
            })
            .collect();
        groups.sort();

        assert_eq!(
            groups,
            vec![("{{1,2},{3,4}}".into(), 2), ("{{5,6},{7,8}}".into(), 1),]
        );
    }

    #[test]
    fn aggregate_group_by_interval_arrays_preserves_postgres_text_output() {
        let aggregate = parse("SELECT sample_interval_array, COUNT(*) FROM samples GROUP BY 1");

        let rd = RowDescription::new(&[
            interval_array_field("sample_interval_array"),
            Field::bigint("count"),
        ]);
        let decoder = Decoder::from(rd);

        let input = Bytes::from_static(br#"{"1 year 2 mons 1 day 04:05:06.7"}"#);

        let mut rows = VecDeque::new();
        let mut shard0 = DataRow::new();
        shard0.add(input.clone()).add(1_i64);
        rows.push_back(shard0);

        let mut shard1 = DataRow::new();
        shard1.add(input.clone()).add(1_i64);
        rows.push_back(shard1);

        let mut result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

        assert_eq!(result.len(), 1);
        let row = result.pop_front().unwrap();
        let intervals = row.get::<String>(0, Format::Text).unwrap();
        let count = row.get::<i64>(1, Format::Text).unwrap();

        assert_eq!(intervals, r#"{"1 year 2 mons 1 day 04:05:06.7"}"#);
        assert_eq!(count, 2);
    }

    #[test]
    fn aggregate_group_by_without_aggregate_merges_shard_groups() {
        let aggregate = parse("SELECT category, region FROM menu GROUP BY 1, 2");
        let decoder = Decoder::from(RowDescription::new(&[
            Field::text("category"),
            Field::text("region"),
        ]));

        let rows = [
            ("drinks", "eu"),
            ("food", "eu"),
            ("drinks", "eu"),
            ("drinks", "us"),
        ]
        .into_iter()
        .map(|(category, region)| DataRow::from_columns(vec![category, region]))
        .collect::<VecDeque<_>>();
        let result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

        let mut groups = result
            .iter()
            .map(|row| (row.get_text(0).unwrap(), row.get_text(1).unwrap()))
            .collect::<Vec<_>>();
        groups.sort();
        assert_eq!(
            groups,
            [("drinks", "eu"), ("drinks", "us"), ("food", "eu")]
                .map(|(category, region)| (category.to_owned(), region.to_owned()))
        );
    }

    #[test]
    fn aggregate_group_by_undecodable_key_groups_by_bytes() {
        let aggregate = parse("SELECT created_at FROM events GROUP BY 1");
        let mut field = integer_field("created_at");
        field.type_oid = 1184; // timestamptz
        let decoder = Decoder::from(RowDescription::new(&[field]));

        // timestamptz text with a +05:30 offset doesn't decode yet.
        let key = "2025-01-15 10:00:15+05:30";
        assert!(
            DataRow::from_columns(vec![key])
                .get_column(0, &decoder)
                .is_err()
        );

        let rows = (0..2)
            .map(|_| DataRow::from_columns(vec![key]))
            .collect::<VecDeque<_>>();
        let result = merge(Aggregates::new(&decoder, &aggregate, None), rows).unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].column(0), Some(Bytes::from(key)));
    }

    #[test]
    fn test_adding_types_which_cannot_be_added() {
        let mut datum = Datum::Text("hello".to_owned());
        // operator does not exist: text + text
        let result = checked_add_assign(&mut datum, Datum::Text("goodbye".to_owned()));
        assert_matches!(result, Err(TypeError::InvalidOperation { .. }));
    }

    #[test]
    fn test_adding_incompatible_types() {
        let mut datum = Datum::Integer(1);
        let result = checked_add_assign(&mut datum, Datum::Text("1".to_owned()));
        assert_matches!(result, Err(TypeError::IncompatibleTypes(..)));
    }

    #[test]
    fn addition_within_range_keeps_the_sum() {
        let mut datum = Datum::Bigint(i64::MAX - 1);
        checked_add_assign(&mut datum, Datum::Bigint(1)).expect("i64::MAX fits");
        assert_eq!(datum, Datum::Bigint(i64::MAX));

        let mut datum = Datum::Numeric(Numeric::from(Decimal::MAX));
        checked_add_assign(&mut datum, Datum::Numeric(Numeric::from(Decimal::ZERO)))
            .expect("adding zero keeps the value");
        assert_eq!(datum, Datum::Numeric(Numeric::from(Decimal::MAX)));
    }

    #[test]
    fn addition_out_of_range_is_an_error() {
        let cases = [
            (Datum::Bigint(i64::MAX), Datum::Bigint(1), DataType::Bigint),
            (Datum::Bigint(i64::MIN), Datum::Bigint(-1), DataType::Bigint),
            (
                Datum::Integer(i32::MAX),
                Datum::Integer(1),
                DataType::Integer,
            ),
            (
                Datum::SmallInt(i16::MAX),
                Datum::SmallInt(1),
                DataType::SmallInt,
            ),
            (
                Datum::Numeric(Numeric::from(Decimal::MAX)),
                Datum::Numeric(Numeric::from(Decimal::ONE)),
                DataType::Numeric,
            ),
        ];

        for (mut lhs, rhs, data_type) in cases {
            assert_matches!(
                checked_add_assign(&mut lhs, rhs),
                Err(TypeError::NumericOutOfRange(ty)) if ty == data_type
            );
        }
    }
}
