//! Buffer messages to sort and aggregate them
//! once we received all of them from the servers.

use std::{
    cmp::Ordering,
    collections::VecDeque,
    hash::{BuildHasher, Hash, Hasher},
};

use hashbrown::{HashTable, hash_table::Entry};

use crate::{
    frontend::router::parser::{
        Aggregate, Limit, OrderBy,
        rewrite::statement::{distinct_on::DistinctColumn, projection::ProjectionRewritePlan},
    },
    net::{
        Decoder,
        messages::{DataRow, FromBytes, Message, Protocol, ToBytes, Vector},
    },
};

use pgdog_postgres_types::{DataType, Date, Datum, Double, Float, FromDataType, Oid, Timestamp};

use crate::util::RowHasher;

use super::Aggregates;

pub(crate) mod having;

use having::HavingInputs;

/// Sort and aggregate rows received from multiple shards.
#[derive(Default, Debug, Clone)]
pub(super) struct Buffer {
    buffer: VecDeque<DataRow>,
    full: bool,
}

impl Buffer {
    /// Add message to buffer.
    pub(super) fn add(&mut self, message: Message) -> Result<(), super::Error> {
        let dr = DataRow::from_bytes(message.to_bytes())?;

        self.buffer.push_back(dr);

        Ok(())
    }

    /// Mark the buffer as full. It will start returning messages now.
    /// Caller is responsible for sorting the buffer if needed.
    pub(super) fn mark_full(&mut self) {
        self.full = true;
    }

    /// Sort the buffer in specified order, using the decoder to convert
    /// Postgres column values to Rust values we can sort.
    pub(super) fn sort(&mut self, columns: &[OrderBy], decoder: &Decoder) {
        let order = RowOrder::new(columns, decoder);
        if order.columns.is_empty() {
            return;
        }
        // Each row's first key is decoded once, not once per comparison.
        let mut rows: Vec<_> = self
            .buffer
            .drain(..)
            .map(|row| (order.first_key(&row, decoder), row))
            .collect();
        rows.sort_by(|a, b| order.cmp(a, b, decoder));
        self.buffer.extend(rows.into_iter().map(|(_, row)| row));
    }

    /// Execute aggregate functions.
    ///
    /// This function is the entrypoint for aggregation, so if you're reading this,
    /// understand that this will be a WIP for a while. Some (many) assumptions are made
    /// about queries and they will be tested (and adjusted) over time.
    ///
    /// Some aggregates will require query rewriting. This information will need to be passed in,
    /// and extra columns fetched from Postgres removed from the final result.
    ///
    /// With `first`, only the first `count` merged rows in that order are
    /// kept, as Postgres' bounded sort does for `ORDER BY ... LIMIT`.
    pub(super) fn aggregate(
        &mut self,
        aggregate: &Aggregate,
        decoder: &Decoder,
        plan: Option<&ProjectionRewritePlan>,
        first: Option<(usize, &[OrderBy])>,
    ) -> Result<(), super::Error> {
        if aggregate.is_empty() {
            return Ok(());
        }
        let Some(aggregates) = Aggregates::new(decoder, aggregate, plan) else {
            return Ok(());
        };
        let rows = aggregates.aggregate(std::mem::take(&mut self.buffer))?;
        let merged = match first {
            Some((count, order_by)) => {
                first_rows(rows, count, &RowOrder::new(order_by, decoder), decoder)?
            }
            None => rows.collect::<Result<_, _>>()?,
        };
        self.buffer = merged;

        Ok(())
    }

    /// Collect the merged `HAVING` operands, before hidden columns are dropped.
    pub(super) fn having_inputs(
        &self,
        plan: Option<&ProjectionRewritePlan>,
        decoder: &Decoder,
    ) -> Result<Option<HavingInputs>, super::Error> {
        let Some(having) = plan.and_then(|plan| plan.having.as_deref()) else {
            return Ok(None);
        };
        Ok(Some(HavingInputs::new(
            &self.buffer,
            having.rewrite().operand_aliases(),
            decoder,
        )?))
    }

    pub(super) fn drop_helper_columns(
        &mut self,
        plan: Option<&ProjectionRewritePlan>,
        decoder: &Decoder,
    ) {
        let Some(plan) = plan else {
            return;
        };

        let drop = plan.drop_columns(decoder.row_description());

        for row in self.buffer.iter_mut() {
            row.drop_columns(&drop);
        }
    }

    /// Remove duplicate rows of a plain `DISTINCT`. Runs on the rows the
    /// client gets, after the helper columns are dropped.
    pub(super) fn distinct(&mut self) {
        retain_first(&mut self.buffer, None);
    }

    /// Keep the first row of every `DISTINCT ON` key. Runs on sorted rows
    /// that still have their helper columns, which can hold the key.
    pub(super) fn distinct_on(&mut self, columns: &[DistinctColumn], decoder: &Decoder) {
        // Resolved once: looking a name up is O(number of columns).
        let Some(indices) = columns
            .iter()
            .map(|column| match column {
                DistinctColumn::Index(index) => Some(*index),
                DistinctColumn::Name(name) | DistinctColumn::Hidden(name) => {
                    decoder.row_description().field_index(name)
                }
            })
            .collect::<Option<Vec<_>>>()
        else {
            // Without the whole key every row would look like a duplicate.
            return;
        };

        retain_first(&mut self.buffer, Some(&indices));
    }

    /// Take messages from buffer.
    pub(super) fn take(&mut self) -> Option<Message> {
        if self.full {
            self.buffer.pop_front().map(|s| s.message())
        } else {
            None
        }
    }

    /// The buffer holds rows the client can read now.
    pub(super) fn can_take(&self) -> bool {
        self.full && !self.is_empty()
    }

    /// Execute LIMIT ... OFFSET ...
    pub(super) fn limit(&mut self, limit: &Limit) {
        let offset = limit.offset.unwrap_or(0);
        self.buffer.drain(..offset.min(self.buffer.len()));

        if let Some(limit) = limit.limit {
            self.buffer.truncate(limit);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.buffer.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clear the buffer.
    ///
    /// Use this in case of an aggregation/sort/post-processing error. The data in the buffer
    /// is not valid for client consumption.
    pub(super) fn clear(&mut self) {
        self.buffer.clear();
    }
}

/// Keep the first row of every key, in order. The key is the row's `columns`,
/// or the whole row with `None`. Like Postgres' `DISTINCT`, NULLs in a key
/// match each other but no value.
///
/// Rows are moved, not copied: kept rows are moved to the front and the table
/// holds their positions.
fn retain_first(rows: &mut VecDeque<DataRow>, columns: Option<&[usize]>) {
    let hasher = RowHasher::default();
    let hash_of = |row: &DataRow| {
        let mut state = hasher.build_hasher();
        match columns {
            Some(columns) => columns
                .iter()
                .for_each(|column| row.get_raw(*column).hash(&mut state)),
            None => row.hash(&mut state),
        }
        state.finish()
    };
    let same = |a: &DataRow, b: &DataRow| match columns {
        Some(columns) => columns
            .iter()
            .all(|column| a.get_raw(*column) == b.get_raw(*column)),
        None => a == b,
    };

    let mut seen = HashTable::new();
    let mut kept = 0;
    for index in 0..rows.len() {
        let hash = hash_of(&rows[index]);
        let entry = seen.entry(
            hash,
            |kept: &usize| same(&rows[*kept], &rows[index]),
            |kept: &usize| hash_of(&rows[*kept]),
        );
        if let Entry::Vacant(slot) = entry {
            slot.insert(kept);
            rows.swap(kept, index);
            kept += 1;
        }
    }
    rows.truncate(kept);
}

/// Order of rows by `ORDER BY` columns, resolved to column positions once.
struct RowOrder {
    columns: Vec<OrderBy>,
}

impl RowOrder {
    fn new(columns: &[OrderBy], decoder: &Decoder) -> Self {
        // Calculate column indices once, since
        // fetching indices by name is O (number of columns).
        let mut cols = Vec::with_capacity(columns.len());
        for column in columns {
            match column {
                OrderBy::Asc(..) => cols.push(column.clone()),
                OrderBy::AscColumn(name, nulls) => {
                    if let Some(index) = decoder.row_description().field_index(name) {
                        cols.push(OrderBy::Asc(index + 1, *nulls));
                    }
                    // TODO: Error out instead of silently not sorting.
                }
                OrderBy::Desc(..) => cols.push(column.clone()),
                OrderBy::DescColumn(name, nulls) => {
                    if let Some(index) = decoder.row_description().field_index(name) {
                        cols.push(OrderBy::Desc(index + 1, *nulls));
                    }
                    // TODO: Error out instead of silently not sorting.
                }
                OrderBy::AscVectorL2(_, _) => cols.push(column.clone()),
                OrderBy::AscVectorL2Column(name, vector) => {
                    if let Some(index) = decoder.row_description().field_index(name) {
                        cols.push(OrderBy::AscVectorL2(index + 1, vector.clone()));
                    }
                    // TODO: Error out instead of silently not sorting.
                }
            };
        }

        Self { columns: cols }
    }

    /// A row's value of `column`, in the form it's compared in.
    fn key(column: &OrderBy, row: &DataRow, decoder: &Decoder) -> SortKey {
        let Some(index) = column.index() else {
            return SortKey::Decode;
        };
        if let OrderBy::AscVectorL2(_, vector) = column {
            let value = row.get_column(index, decoder).ok().flatten();
            return SortKey::Distance(
                value
                    .and_then(|value| Vector::try_from(value.value).ok())
                    .map(|value| value.distance_l2(vector)),
            );
        }
        let (Some(data), Some(field)) =
            (row.get_raw(index), decoder.row_description().field(index))
        else {
            return SortKey::Decode;
        };
        if data.is_null {
            return SortKey::Null;
        }
        let (bytes, format) = (&data.data[..], decoder.get_format(index));
        let key = match field.data_type() {
            DataType::Bigint => i64::decode(bytes, format).map(SortKey::Int),
            DataType::Integer => i32::decode(bytes, format).map(|value| SortKey::Int(value.into())),
            DataType::SmallInt => {
                i16::decode(bytes, format).map(|value| SortKey::Int(value.into()))
            }
            DataType::Oid => Oid::decode(bytes, format).map(|value| SortKey::Int(value.0.into())),
            DataType::Bool => bool::decode(bytes, format).map(|value| SortKey::Int(value.into())),
            // Like Postgres' own timestamps: microseconds, with the
            // infinities as the smallest and largest values.
            DataType::Timestamp | DataType::TimestampTz => Timestamp::decode(bytes, format)
                .and_then(|value| value.to_pg_epoch_micros())
                .map(SortKey::Int),
            DataType::Real => {
                Float::decode(bytes, format).map(|value| SortKey::Double(Double(value.0.into())))
            }
            DataType::DoublePrecision => Double::decode(bytes, format).map(SortKey::Double),
            // Days since 2000-01-01, as Postgres stores dates.
            DataType::Date => {
                Date::decode_days(bytes, format).map(|days| SortKey::Int(days.into()))
            }
            // Text, and types PgDog doesn't decode, are ordered by their bytes.
            // So is uuid: Postgres compares its 16 bytes, and its text form is
            // fixed-width lowercase hex, which orders the same way.
            DataType::Text | DataType::Uuid | DataType::Other(_) => Ok(SortKey::Bytes),
            _ => Ok(SortKey::Decode),
        };
        key.unwrap_or(SortKey::Decode)
    }

    /// Order of two rows' values of `column`. Values that can't be compared
    /// are equal, so the next column decides.
    fn cmp_keys(
        column: &OrderBy,
        (a, a_row): (&SortKey, &DataRow),
        (b, b_row): (&SortKey, &DataRow),
        decoder: &Decoder,
    ) -> Ordering {
        let null = if column.nulls_first() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        let order = match (a, b) {
            (SortKey::Null, SortKey::Null) => Ordering::Equal,
            (SortKey::Null, _) => return null,
            (_, SortKey::Null) => return null.reverse(),
            (SortKey::Distance(Some(a)), SortKey::Distance(Some(b))) => {
                return a.partial_cmp(b).unwrap_or(Ordering::Equal);
            }
            (SortKey::Distance(_), SortKey::Distance(_)) => return Ordering::Equal,
            (SortKey::Int(a), SortKey::Int(b)) => a.cmp(b),
            (SortKey::Double(a), SortKey::Double(b)) => a.cmp(b),
            (SortKey::Bytes, SortKey::Bytes) => match column
                .index()
                .map(|index| (a_row.get_raw(index), b_row.get_raw(index)))
            {
                Some((Some(a), Some(b))) => a.data.cmp(&b.data),
                _ => Ordering::Equal,
            },
            _ => return Self::cmp_decoded(column, a_row, b_row, decoder),
        };
        if column.asc() { order } else { order.reverse() }
    }

    /// Order of two rows' values of `column` that have no compact form,
    /// decoded for the comparison.
    fn cmp_decoded(column: &OrderBy, a: &DataRow, b: &DataRow, decoder: &Decoder) -> Ordering {
        let Some(index) = column.index() else {
            return Ordering::Equal;
        };
        let (Ok(Some(a)), Ok(Some(b))) =
            (a.get_column(index, decoder), b.get_column(index, decoder))
        else {
            return Ordering::Equal;
        };
        let null = if column.nulls_first() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        match (&a.value, &b.value) {
            (Datum::Null, Datum::Null) => Ordering::Equal,
            (Datum::Null, _) => null,
            (_, Datum::Null) => null.reverse(),
            (a, b) if column.asc() => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (a, b) => b.partial_cmp(a).unwrap_or(Ordering::Equal),
        }
    }

    /// The row's value of the first column, kept next to the row while it's
    /// sorted.
    fn first_key(&self, row: &DataRow, decoder: &Decoder) -> SortKey {
        self.columns
            .first()
            .map_or(SortKey::Decode, |column| Self::key(column, row, decoder))
    }

    /// Order of two rows with their first keys. Like Postgres' `SortTuple`
    /// (tuplesort.h), only the first column's value is kept next to each row:
    /// it decides most comparisons, and the others are read on a tie.
    fn cmp(&self, a: &(SortKey, DataRow), b: &(SortKey, DataRow), decoder: &Decoder) -> Ordering {
        let mut columns = self.columns.iter();
        let first = columns.next().map_or(Ordering::Equal, |column| {
            Self::cmp_keys(column, (&a.0, &a.1), (&b.0, &b.1), decoder)
        });
        first.then_with(|| {
            columns
                .map(|column| {
                    Self::cmp_keys(
                        column,
                        (&Self::key(column, &a.1, decoder), &a.1),
                        (&Self::key(column, &b.1, decoder), &b.1),
                        decoder,
                    )
                })
                .find(|order| order.is_ne())
                .unwrap_or(Ordering::Equal)
        })
    }
}

/// A row's value of one `ORDER BY` column, in 16 bytes. Like Postgres'
/// `Datum`, values of fixed size are kept and others are read from the row.
#[derive(Debug)]
enum SortKey {
    Null,
    /// Integers, booleans, oids and timestamps.
    Int(i64),
    /// Floats, with Postgres' order: NaN after all numbers.
    Double(Double),
    /// Ordered by the row's bytes of the column.
    Bytes,
    /// Distance to the query's vector, `None` when the value isn't a vector.
    Distance(Option<f32>),
    /// No compact form, or it couldn't be decoded: decoded on each comparison.
    Decode,
}

/// The first `count` rows in `order`, found without sorting the others.
///
/// At most twice `count` rows are held: when full, the first `count` are kept
/// with a selection and the rest dropped. Like Postgres' bounded sort
/// (`make_bounded_heap()` in tuplesort.c), any of the rows tied with the last
/// one kept may be kept. Every row is still built, so an error in one is
/// returned like when all are kept.
fn first_rows<E>(
    rows: impl Iterator<Item = Result<DataRow, E>>,
    count: usize,
    order: &RowOrder,
    decoder: &Decoder,
) -> Result<VecDeque<DataRow>, E> {
    let full = count.saturating_mul(2);
    let keep = |kept: &mut Vec<(SortKey, DataRow)>| {
        if kept.len() > count {
            kept.select_nth_unstable_by(count, |a, b| order.cmp(a, b, decoder));
            kept.truncate(count);
        }
    };
    let mut kept = Vec::with_capacity(rows.size_hint().0.min(full));
    for row in rows {
        let row = row?;
        kept.push((order.first_key(&row, decoder), row));
        if kept.len() >= full {
            keep(&mut kept);
        }
    }
    keep(&mut kept);

    Ok(kept.into_iter().map(|(_, row)| row).collect())
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::frontend::router::parser::Nulls;
    use crate::net::{Datum, Field, Format, RowDescription};
    use bytes::Bytes;

    #[test]
    fn test_sort_buffer() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::bigint("one"), Field::text("two")]);
        let columns = [
            OrderBy::Asc(1, Nulls::Default),
            OrderBy::Desc(2, Nulls::Default),
        ];

        for i in 0..25_i64 {
            let mut dr = DataRow::new();
            dr.add(25 - i).add((25 - i).to_string());
            buf.add(dr.message()).unwrap();
        }

        let decoder = Decoder::from(rd);

        buf.sort(&columns, &decoder);
        buf.mark_full();

        let mut i = 1;
        while let Some(message) = buf.take() {
            let dr = DataRow::from_bytes(message.to_bytes()).unwrap();
            let one = dr.get::<i64>(0, Format::Text).unwrap();
            let two = dr.get::<String>(1, Format::Text).unwrap();
            assert_eq!(one, i);
            assert_eq!(two, i.to_string());
            i += 1;
        }

        assert_eq!(i, 26);
    }

    fn sorted_with_nulls(order_by: OrderBy) -> Vec<Option<i64>> {
        let mut buf = Buffer::default();
        let decoder = Decoder::from(RowDescription::new(&[Field::bigint("value")]));

        for value in [Some(2_i64), None, Some(1), None, Some(3)] {
            let mut dr = DataRow::new();
            dr.add(value);
            buf.add(dr.message()).unwrap();
        }

        buf.sort(&[order_by], &decoder);
        buf.mark_full();

        let mut sorted = vec![];
        while let Some(message) = buf.take() {
            let dr = DataRow::from_bytes(message.to_bytes()).unwrap();
            sorted.push(dr.get::<i64>(0, Format::Text));
        }
        sorted
    }

    fn sorted(
        buf: &mut Buffer,
        columns: &[OrderBy],
        decoder: &Decoder,
    ) -> Vec<(Option<i64>, Option<String>, i64)> {
        buf.sort(columns, decoder);
        buf.buffer
            .iter()
            .map(|row| {
                let value = |index: usize| row.get_raw(index).filter(|data| !data.is_null);
                (
                    value(0).and_then(|_| row.get::<i64>(0, Format::Text)),
                    value(1).and_then(|_| row.get::<String>(1, Format::Text)),
                    row.get::<i64>(2, Format::Text).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn sort_breaks_first_key_ties_with_later_columns() {
        let decoder = Decoder::from(RowDescription::new(&[
            Field::bigint("grp"),
            Field::text("name"),
            Field::bigint("id"),
        ]));
        let mut buf = Buffer::default();
        for (id, (grp, name)) in [
            (Some(2), Some("b")),
            (None, Some("a")),
            (Some(1), Some("a")),
            (Some(2), None),
            (Some(1), Some("c")),
            (Some(2), Some("b")),
            (None, None),
        ]
        .into_iter()
        .enumerate()
        {
            let mut row = DataRow::new();
            match grp {
                Some(grp) => row.add(grp as i64),
                None => row.insert(0, "", true),
            };
            match name {
                Some(name) => row.add(name),
                None => row.insert(1, "", true),
            };
            row.add(id as i64);
            buf.add(row.message()).unwrap();
        }

        // grp ASC (NULLs last), then name DESC (NULLs first). Equal rows keep
        // their order: ids 0 and 5.
        let order = sorted(
            &mut buf.clone(),
            &[
                OrderBy::Asc(1, Nulls::Default),
                OrderBy::Desc(2, Nulls::Default),
            ],
            &decoder,
        );
        let name = |name: &str| Some(name.to_owned());
        assert_eq!(
            order,
            [
                (Some(1), name("c"), 4),
                (Some(1), name("a"), 2),
                (Some(2), None, 3),
                (Some(2), name("b"), 0),
                (Some(2), name("b"), 5),
                (None, None, 6),
                (None, name("a"), 1),
            ]
        );

        // The kept rows are the same as the first ones of the full sort.
        let rows = buf.buffer.clone().into_iter().map(Ok::<_, ()>);
        let columns = [
            OrderBy::Desc(1, Nulls::Last),
            OrderBy::Asc(2, Nulls::Default),
        ];
        let first = first_rows(rows, 3, &RowOrder::new(&columns, &decoder), &decoder).unwrap();
        let mut first = Buffer {
            buffer: first,
            ..Default::default()
        };
        assert_eq!(
            sorted(&mut first, &columns, &decoder),
            sorted(&mut buf.clone(), &columns, &decoder)[..3]
        );
    }

    #[test]
    fn sort_keys_order_like_decoded_values() {
        let typed = |oid: i32| Field {
            type_oid: oid,
            ..Field::text("value")
        };
        // Each type's values, out of order, with a NULL and ties.
        let cases: [(Field, &[&str]); 13] = [
            (
                Field::bigint("value"),
                &["3", "-9223372036854775808", "", "3", "42"],
            ),
            (typed(23), &["7", "-2147483648", "", "0"]),
            (typed(21), &["5", "-32768", "", "1"]),
            (typed(26), &["4294967295", "0", "", "12"]),
            (Field::bool("value"), &["t", "f", "", "t"]),
            (
                typed(700),
                &["1.5", "NaN", "", "-Infinity", "Infinity", "-0.5"],
            ),
            (
                Field::double("value"),
                &["NaN", "1e308", "", "-1e-308", "0"],
            ),
            (
                Field::timestamp("value"),
                &[
                    "infinity",
                    "2024-01-02 03:04:05.6",
                    "",
                    "-infinity",
                    "1999-12-31 23:59:59",
                ],
            ),
            (
                typed(1184),
                &[
                    "2024-01-02 03:04:05+02",
                    "",
                    "2024-01-02 03:04:05.000001+00",
                ],
            ),
            (
                typed(1082),
                &[
                    "2024-01-31",
                    "infinity",
                    "",
                    "0044-03-15 BC",
                    "-infinity",
                    "1999-12-31",
                ],
            ),
            (
                typed(2950),
                &[
                    "f0000000-0000-0000-0000-000000000000",
                    "",
                    "00000000-0000-0000-0000-00000000000a",
                    "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                    "00000000-0000-0000-0000-000000000009",
                    "f0000000-0000-0000-0000-000000000000",
                ],
            ),
            (Field::text("value"), &["b", "ab", "", "a", "é", "B"]),
            (Field::numeric("value"), &["10", "9.99", "", "-1", "1e3"]),
        ];
        for (field, values) in cases {
            let decoder = Decoder::from(RowDescription::new(&[field.clone(), Field::bigint("id")]));
            let rows: VecDeque<DataRow> = values
                .iter()
                .enumerate()
                .map(|(id, value)| {
                    let mut row = DataRow::new();
                    // "" stands for NULL.
                    row.insert(0, *value, value.is_empty()).add(id as i64);
                    row
                })
                .collect();
            // Every value has its compact key, except types without one.
            let order = RowOrder::new(&[OrderBy::Asc(1, Nulls::Default)], &decoder);
            for row in &rows {
                let key = order.first_key(row, &decoder);
                if matches!(key, SortKey::Null) {
                    continue;
                }
                let compact = !matches!(key, SortKey::Decode);
                assert_eq!(
                    compact,
                    field.type_oid != 1700,
                    "{} {key:?}",
                    field.type_oid
                );
            }
            for column in [
                OrderBy::Asc(1, Nulls::Default),
                OrderBy::Desc(1, Nulls::Default),
                OrderBy::Asc(1, Nulls::First),
                OrderBy::Desc(1, Nulls::Last),
            ] {
                let mut expected = rows.clone();
                expected
                    .make_contiguous()
                    .sort_by(|a, b| RowOrder::cmp_decoded(&column, a, b, &decoder));
                let mut buffer = Buffer {
                    buffer: rows.clone(),
                    ..Default::default()
                };
                buffer.sort(std::slice::from_ref(&column), &decoder);
                assert_eq!(buffer.buffer, expected, "{} {column:?}", field.type_oid);
            }
        }
    }

    #[test]
    fn sort_by_vector_distance() {
        let embedding = Field {
            type_oid: 16_385, // pgvector's oid differs per database.
            ..Field::text("embedding")
        };
        let decoder = Decoder::from(RowDescription::new(&[
            Field::bigint("grp"),
            embedding,
            Field::bigint("id"),
        ]));
        let mut buf = Buffer::default();
        for (id, embedding) in ["[5,5]", "[1,1]", "[2,2]", "[0,0.5]"]
            .into_iter()
            .enumerate()
        {
            let mut row = DataRow::new();
            row.add(0_i64).add(embedding).add(id as i64);
            buf.add(row.message()).unwrap();
        }

        let query = Vector::from(&[1.0, 1.0][..]);
        buf.sort(&[OrderBy::AscVectorL2(2, query)], &decoder);
        let ids = buf
            .buffer
            .iter()
            .map(|row| row.get::<i64>(2, Format::Text).unwrap())
            .collect::<Vec<_>>();
        // Distances to [1,1]: 5.66, 0, 1.41 and 1.12.
        assert_eq!(ids, [1, 3, 2, 0]);
    }

    #[test]
    fn test_sort_buffer_nulls_default() {
        assert_eq!(
            sorted_with_nulls(OrderBy::Asc(1, Nulls::Default)),
            [Some(1), Some(2), Some(3), None, None]
        );
        assert_eq!(
            sorted_with_nulls(OrderBy::Desc(1, Nulls::Default)),
            [None, None, Some(3), Some(2), Some(1)]
        );
    }

    #[test]
    fn test_sort_buffer_nulls_first_last() {
        assert_eq!(
            sorted_with_nulls(OrderBy::Asc(1, Nulls::First)),
            [None, None, Some(1), Some(2), Some(3)]
        );
        assert_eq!(
            sorted_with_nulls(OrderBy::Asc(1, Nulls::Last)),
            [Some(1), Some(2), Some(3), None, None]
        );
        assert_eq!(
            sorted_with_nulls(OrderBy::Desc(1, Nulls::First)),
            [None, None, Some(3), Some(2), Some(1)]
        );
        assert_eq!(
            sorted_with_nulls(OrderBy::Desc(1, Nulls::Last)),
            [Some(3), Some(2), Some(1), None, None]
        );
    }

    #[test]
    fn test_sort_buffer_nulls_by_column_name() {
        assert_eq!(
            sorted_with_nulls(OrderBy::AscColumn("value".into(), Nulls::First)),
            [None, None, Some(1), Some(2), Some(3)]
        );
        assert_eq!(
            sorted_with_nulls(OrderBy::DescColumn("value".into(), Nulls::Last)),
            [Some(3), Some(2), Some(1), None, None]
        );
    }

    #[test]
    fn test_aggregate_buffer() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::bigint("count")]);
        let agg = Aggregate::new_count(0);

        for _ in 0..6 {
            let mut dr = DataRow::new();
            dr.add(15_i64);
            buf.add(dr.message()).unwrap();
        }

        buf.aggregate(&agg, &Decoder::from(rd), None, None).unwrap();
        buf.mark_full();

        assert_eq!(buf.len(), 1);
        let row = buf.take().unwrap();
        let dr = DataRow::from_bytes(row.to_bytes()).unwrap();
        let count = dr.get::<i64>(0, Format::Text).unwrap();
        assert_eq!(count, 15 * 6);
    }

    #[test]
    fn test_aggregate_buffer_group_by() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::bigint("count"), Field::text("email")]);
        let agg = Aggregate::new_count_group_by(0, &[1]);
        let emails = ["test@test.com", "admin@test.com"];

        for email in emails {
            for _ in 0..6 {
                let mut dr = DataRow::new();
                dr.add(15_i64);
                dr.add(email);
                buf.add(dr.message()).unwrap();
            }
        }

        buf.aggregate(&agg, &Decoder::from(rd), None, None).unwrap();
        buf.mark_full();

        assert_eq!(buf.len(), 2);
        for _ in &emails {
            let row = buf.take().unwrap();
            let dr = DataRow::from_bytes(row.to_bytes()).unwrap();
            let count = dr.get::<i64>(0, Format::Text).unwrap();
            assert_eq!(count, 15 * 6);
        }
    }

    /// Merge `(count, email)` rows with `first`, then sort and return the counts.
    fn first_counts(rows: &[(i64, String)], first: Option<(usize, &[OrderBy])>) -> Vec<i64> {
        let mut buf = Buffer::default();
        let decoder = Decoder::from(RowDescription::new(&[
            Field::bigint("count"),
            Field::text("email"),
        ]));
        for (count, email) in rows {
            let mut dr = DataRow::new();
            dr.add(*count).add(email.as_str());
            buf.add(dr.message()).unwrap();
        }
        buf.aggregate(
            &Aggregate::new_count_group_by(0, &[1]),
            &decoder,
            None,
            first,
        )
        .unwrap();
        if let Some((_, order_by)) = first {
            buf.sort(order_by, &decoder);
        }
        buf.mark_full();
        std::iter::from_fn(|| buf.take())
            .map(|row| {
                DataRow::from_bytes(row.to_bytes())
                    .unwrap()
                    .get::<i64>(0, Format::Text)
                    .unwrap()
            })
            .collect()
    }

    #[test]
    fn aggregate_keeps_the_first_groups() {
        // Group k is on two shards with count k on each.
        let rows = (1..=50_i64)
            .flat_map(|k| [(k, format!("user{k}")), (k, format!("user{k}"))])
            .collect::<Vec<_>>();
        let desc = [OrderBy::Desc(1, Nulls::Default)];

        // Fewer, as many as and more than the groups; the selection runs
        // several times for the smaller ones.
        for count in [0, 1, 3, 50, 100] {
            let expected = (1..=50_i64)
                .rev()
                .map(|k| 2 * k)
                .take(count)
                .collect::<Vec<_>>();
            assert_eq!(
                first_counts(&rows, Some((count, &desc))),
                expected,
                "first {count}"
            );
        }

        // Without ORDER BY, any of the groups.
        let counts = first_counts(&rows, Some((3, &[])));
        assert_eq!(counts.len(), 3);
        assert!(counts.iter().all(|count| count % 2 == 0), "{counts:?}");

        // Rows tied with the last one kept are interchangeable.
        let tied = (1..=10_i64)
            .map(|k| (k.min(4), format!("user{k}")))
            .collect::<Vec<_>>();
        let asc = [OrderBy::Asc(1, Nulls::Default)];
        assert_eq!(first_counts(&tied, Some((5, &asc))), [1, 2, 3, 4, 4]);

        // Without `first`, every group.
        assert_eq!(first_counts(&rows, None).len(), 50);
    }

    #[test]
    fn test_sort_buffer_with_timestamps() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::timestamp("created_at"), Field::text("name")]);
        let columns = [OrderBy::Asc(1, Nulls::Default)]; // Sort by timestamp column

        // Add timestamps in random order
        let timestamps = [
            "2025-01-15 10:30:45.123456",
            "2025-01-14 09:15:30.000000",
            "2025-01-16 14:45:00.987654",
            "2025-01-13 08:00:00.000000",
            "2025-01-15 10:30:45.123455", // 1 microsecond before first
        ];

        for (i, ts) in timestamps.iter().enumerate() {
            let mut dr = DataRow::new();
            dr.add(ts.to_string()).add(format!("item_{}", i));
            buf.add(dr.message()).unwrap();
        }

        let decoder = Decoder::from(rd);

        buf.sort(&columns, &decoder);
        buf.mark_full();

        // Verify timestamps are sorted
        let expected_order = [
            "2025-01-13 08:00:00.000000",
            "2025-01-14 09:15:30.000000",
            "2025-01-15 10:30:45.123455",
            "2025-01-15 10:30:45.123456",
            "2025-01-16 14:45:00.987654",
        ];

        for expected in expected_order {
            let message = buf.take().expect("Should have message");
            let dr = DataRow::from_bytes(message.to_bytes()).unwrap();
            let ts = dr.get::<String>(0, Format::Text).unwrap();
            assert_eq!(ts, expected);
        }
    }

    #[test]
    fn test_sort_buffer_with_numeric() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::numeric("price"), Field::text("product")]);
        let columns = [OrderBy::Desc(1, Nulls::Default)]; // Sort by numeric column descending

        // Add numeric values in random order
        let prices = [
            "199.99", "50.25", "1000.00", "75.50", "199.98", // Very close to first value
            "0.99", "1000.01", // Slightly more than 1000
        ];

        for (i, price) in prices.iter().enumerate() {
            let mut dr = DataRow::new();
            dr.add(price.to_string()).add(format!("product_{}", i));
            buf.add(dr.message()).unwrap();
        }

        let decoder = Decoder::from(rd);

        buf.sort(&columns, &decoder);
        buf.mark_full();

        // Verify numeric values are sorted in descending order
        let expected_order = [
            "1000.01", "1000.00", "199.99", "199.98", "75.50", "50.25", "0.99",
        ];

        for expected in expected_order {
            let message = buf.take().expect("Should have message");
            let dr = DataRow::from_bytes(message.to_bytes()).unwrap();
            let price = dr.get::<String>(0, Format::Text).unwrap();
            assert_eq!(price, expected);
        }
    }

    // Helper function to create PostgreSQL binary NUMERIC data
    fn create_binary_numeric(value: &str) -> Vec<u8> {
        use crate::net::messages::bind::Format;
        use crate::net::messages::data_types::FromDataType;
        use pgdog_postgres_types::Numeric;
        use rust_decimal::Decimal;
        use std::str::FromStr;

        // Use our actual Numeric implementation
        let decimal = Decimal::from_str(value).unwrap();
        let numeric = Numeric::from(decimal);
        numeric.encode(Format::Binary).unwrap().to_vec()
    }

    #[test]
    fn test_sort_buffer_with_numeric_binary() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::numeric_binary("price"), Field::text("product")]);
        let columns = [OrderBy::Desc(1, Nulls::Default)]; // Sort by numeric column descending

        // Test values with their expected binary representations
        let test_cases = [
            ("199.99", "199.99"),
            ("50.25", "50.25"),
            ("1000.00", "1000.00"),
            ("75.50", "75.50"),
            ("199.98", "199.98"),
            ("0.99", "0.99"),
            ("1000.01", "1000.01"),
        ];

        for (i, (price, _)) in test_cases.iter().enumerate() {
            let mut dr = DataRow::new();
            let binary_data = create_binary_numeric(price);
            dr.add(Bytes::from(binary_data))
                .add(format!("product_{}", i));
            buf.add(dr.message()).unwrap();
        }

        let decoder = Decoder::from(rd);
        buf.sort(&columns, &decoder);
        buf.mark_full();

        let expected_order = [
            "1000.01", "1000.00", "199.99", "199.98", "75.50", "50.25", "0.99",
        ];

        for expected in expected_order {
            let message = buf.take().expect("Should have message");
            let dr = DataRow::from_bytes(message.to_bytes()).unwrap();
            // Get the numeric value and convert to string for comparison
            let column = dr.get_column(0, &decoder).unwrap().unwrap();
            if let Datum::Numeric(numeric) = column.value {
                assert_eq!(numeric.to_string(), expected);
            } else {
                panic!("Expected Numeric datum, got {:?}", column.value);
            }
        }
    }

    #[test]
    fn test_sort_buffer_with_numeric_edge_cases() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::numeric("value"), Field::text("description")]);
        let columns = [OrderBy::Asc(1, Nulls::Default)]; // Sort by numeric column ascending

        // Test edge cases: negative numbers, very large numbers, very small decimals, zero
        let values = [
            "-999.99",
            "0",
            "0.001",
            "999999999999.99",
            "-0.001",
            "123.4500000",
            "123.45",
        ];

        for (i, value) in values.iter().enumerate() {
            let mut dr = DataRow::new();
            dr.add(value.to_string()).add(format!("case_{}", i));
            buf.add(dr.message()).unwrap();
        }

        let decoder = Decoder::from(rd);
        buf.sort(&columns, &decoder);
        buf.mark_full();

        // Expected order: ascending numeric sort
        // Note: equal values maintain input order (stable sort)
        let expected_order = [
            "-999.99",
            "-0.001",
            "0",
            "0.001",
            "123.4500000",
            "123.45",
            "999999999999.99",
        ];

        for expected in expected_order {
            let message = buf.take().expect("Should have message");
            let dr = DataRow::from_bytes(message.to_bytes()).unwrap();
            let value = dr.get::<String>(0, Format::Text).unwrap();
            assert_eq!(value, expected);
        }
    }

    #[test]
    fn test_limit() {
        let mut buf = Buffer::default();

        for i in 0..10_i64 {
            let mut dr = DataRow::new();
            dr.add(i);
            buf.add(dr.message()).unwrap();
        }

        // LIMIT 5
        let mut b = buf.clone();
        b.limit(&Limit {
            limit: Some(5),
            offset: None,
        });
        assert_eq!(b.len(), 5);

        // OFFSET 3
        let mut b = buf.clone();
        b.limit(&Limit {
            limit: None,
            offset: Some(3),
        });
        assert_eq!(b.len(), 7);

        // LIMIT 4 OFFSET 2
        let mut b = buf.clone();
        b.limit(&Limit {
            limit: Some(4),
            offset: Some(2),
        });
        b.mark_full();
        assert_eq!(b.len(), 4);
        for expected in 2..6_i64 {
            let dr = DataRow::from_bytes(b.take().unwrap().to_bytes()).unwrap();
            assert_eq!(dr.get::<i64>(0, Format::Text).unwrap(), expected);
        }

        // No limit/offset
        let mut b = buf.clone();
        b.limit(&Limit {
            limit: None,
            offset: None,
        });
        assert_eq!(b.len(), 10);

        // Offset > len
        let mut b = buf.clone();
        b.limit(&Limit {
            limit: None,
            offset: Some(100),
        });
        assert_eq!(b.len(), 0);

        // LIMIT 0
        let mut b = buf.clone();
        b.limit(&Limit {
            limit: Some(0),
            offset: None,
        });
        assert_eq!(b.len(), 0);
    }

    #[test]
    fn test_distinct() {
        let mut buf = Buffer::default();
        let rd = RowDescription::new(&[Field::bigint("id"), Field::text("email")]);
        let decoder = Decoder::from(rd);

        for email in ["test@test.com", "apples@test.com", "domain@test.com"] {
            for i in 0..5 {
                let mut dr = DataRow::new();
                dr.add(i as i64);
                dr.add(email);
                buf.add(dr.message()).unwrap();
            }
        }

        let mut distinct_row = buf.clone();
        distinct_row.distinct();

        assert_eq!(distinct_row.buffer.len(), 15);

        for distinct in [
            DistinctColumn::Index(0),
            DistinctColumn::Name("id".to_string()),
        ] {
            let mut distinct_id = buf.clone();
            distinct_id.distinct_on(&[distinct], &decoder);
            assert_eq!(distinct_id.buffer.len(), 5);
        }

        for distinct in [
            DistinctColumn::Index(1),
            DistinctColumn::Name("email".to_string()),
        ] {
            let mut distinct_id = buf.clone();
            distinct_id.distinct_on(&[distinct], &decoder);
            assert_eq!(distinct_id.buffer.len(), 3);
        }

        // A key that isn't in the rows can't tell them apart: all are kept.
        let mut missing = buf.clone();
        missing.distinct_on(&[DistinctColumn::Name("missing".into())], &decoder);
        assert_eq!(missing.buffer.len(), 15);

        let mut buf = Buffer::default();

        for email in ["test@test.com", "apples@test.com", "domain@test.com"] {
            for _ in 0..5 {
                let mut dr = DataRow::new();
                dr.add(5_i64);
                dr.add(email);
                buf.add(dr.message()).unwrap();
            }
        }

        assert_eq!(buf.buffer.len(), 15);
        buf.distinct();

        assert_eq!(buf.buffer.len(), 3);
    }

    #[test]
    fn distinct_keeps_first_row_and_tells_null_from_empty() {
        let decoder = Decoder::from(RowDescription::new(&[
            Field::text("email"),
            Field::bigint("id"),
        ]));
        let email = |row: &DataRow| {
            row.get_raw(0)
                .filter(|data| !data.is_null)
                .map(|data| data.data.clone())
        };
        let id = |row: &DataRow| row.get::<i64>(1, Format::Text).unwrap();

        // NULL and '' are different keys; NULLs match each other.
        let mut buf = Buffer::default();
        for (email, id) in [
            (None, 1_i64),
            (Some(""), 2),
            (None, 3),
            (Some("a@test.com"), 4),
            (Some(""), 5),
            (Some("a@test.com"), 6),
        ] {
            let mut row = DataRow::new();
            match email {
                Some(email) => row.add(email),
                None => row.insert(0, "", true),
            };
            row.add(id);
            buf.add(row.message()).unwrap();
        }

        let mut on_email = buf.clone();
        on_email.distinct_on(&[DistinctColumn::Index(0)], &decoder);
        assert_eq!(
            on_email
                .buffer
                .iter()
                .map(|row| (email(row), id(row)))
                .collect::<Vec<_>>(),
            [
                (None, 1),
                (Some(Bytes::from_static(b"")), 2),
                (Some(Bytes::from_static(b"a@test.com")), 4),
            ]
        );

        // Whole rows: every id differs, so nothing is removed.
        let mut rows = buf.clone();
        rows.distinct();
        assert_eq!(
            rows.buffer.iter().map(id).collect::<Vec<_>>(),
            [1, 2, 3, 4, 5, 6]
        );

        // A NULL and '' in otherwise equal rows stay apart.
        let mut buf = Buffer::default();
        for email in [None, Some(""), None, Some("")] {
            let mut row = DataRow::new();
            match email {
                Some(email) => row.add(email),
                None => row.insert(0, "", true),
            };
            row.add(7_i64);
            buf.add(row.message()).unwrap();
        }
        buf.distinct();
        assert_eq!(
            buf.buffer.iter().map(email).collect::<Vec<_>>(),
            [None, Some(Bytes::from_static(b""))]
        );
    }
}
