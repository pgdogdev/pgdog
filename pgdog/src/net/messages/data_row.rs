//! DataRow (B) message.

use crate::net::Decoder;
use std::collections::BTreeSet;
use std::hash::{Hash, Hasher};

use super::{Datum, Format, FromDataType, code, prelude::*};
pub(crate) use pgdog_postgres_types::{Data, ToDataRowColumn};
use pgdog_stats::Lsn;

/// DataRow message.
#[derive(Debug, Clone)]
pub(crate) struct DataRow {
    columns: Vec<Data>,
    /// The message the row was parsed from. It's sent as-is until a column
    /// changes, so a row that's only reordered or filtered isn't encoded again.
    /// The columns point into the same buffer, so keeping it costs no memory
    /// beyond this field.
    message: Option<Bytes>,
}

/// Rows are equal when their columns are: whether a row was parsed or built
/// doesn't matter.
impl PartialEq for DataRow {
    fn eq(&self, other: &Self) -> bool {
        self.columns == other.columns
    }
}

impl Eq for DataRow {}

impl Hash for DataRow {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.columns.hash(state);
    }
}

impl Default for DataRow {
    fn default() -> Self {
        Self::new()
    }
}

impl DataRow {
    /// New data row.
    pub(crate) fn new() -> Self {
        Self {
            columns: vec![],
            message: None,
        }
    }

    /// Returns the number of columns in a DataRow message.
    /// DataRow message starts with `'D'`, then a 4-byte length, then the 2-byte column count, so we read bytes 5 and 6, which is cheaper than parsing the whole row with `DataRow::from_bytes`.
    pub(crate) fn column_count(message: &[u8]) -> Result<usize, Error> {
        match message {
            [b'D', _, _, _, _, high, low, ..] => Ok(i16::from_be_bytes([*high, *low]) as usize),
            [b'D', ..] | [] => Err(Error::UnexpectedEof),
            [code, ..] => Err(Error::UnexpectedMessage('D', *code as char)),
        }
    }

    /// Add a column to the data row.
    pub(crate) fn add(&mut self, value: impl ToDataRowColumn) -> &mut Self {
        self.message = None;
        self.columns.push(value.to_data_row_column());
        self
    }

    /// Insert column at index. If row is smaller than index,
    /// columns will be prefilled with NULLs.
    pub(crate) fn insert(
        &mut self,
        index: usize,
        value: impl ToDataRowColumn,
        is_null: bool,
    ) -> &mut Self {
        self.message = None;
        while self.columns.len() <= index {
            self.columns.push(Data::null());
        }
        let mut data = value.to_data_row_column();
        data.is_null = is_null;
        self.columns[index] = data;
        self
    }

    /// Drop columns by 0-based index, ignoring indexes out of bounds.
    // FIXME(sage): Fairly certain this is never a disjoint set of indices,
    // just a number of columns to remove at the end
    pub(crate) fn drop_columns(&mut self, drop: &BTreeSet<usize>) {
        let len = self.columns.len();
        let mut idx = 0;
        self.columns.retain(|_| {
            idx += 1;
            !drop.contains(&(idx - 1))
        });
        if self.columns.len() != len {
            self.message = None;
        }
    }

    /// Create data row from columns.
    pub(crate) fn from_columns(columns: Vec<impl ToDataRowColumn>) -> Self {
        let mut dr = Self::new();
        for column in columns {
            dr.add(column);
        }
        dr
    }

    /// Get data for column at index.
    pub(crate) fn column(&self, index: usize) -> Option<Bytes> {
        self.columns.get(index).cloned().map(|d| d.data)
    }

    /// Get integer at index with text/binary encoding.
    pub(crate) fn get_int(&self, index: usize, text: bool) -> Option<i64> {
        self.get::<i64>(index, if text { Format::Text } else { Format::Binary })
    }

    // Get float at index with text/binary encoding.
    /// Get text value at index.
    pub(crate) fn get_text(&self, index: usize) -> Option<String> {
        self.get::<String>(index, Format::Text)
    }

    /// Get column at index given format encoding.
    ///
    /// This uses 0-index, not 1-index like Postgres parameters/arrays.
    pub(crate) fn get<T: FromDataType>(&self, index: usize, format: Format) -> Option<T> {
        self.column(index)
            .and_then(|col| T::decode(&col, format).ok())
    }

    /// Get raw column data.
    pub(crate) fn get_raw(&self, index: usize) -> Option<&Data> {
        self.columns.get(index)
    }

    /// Get column at index given row description.
    pub(crate) fn get_column(
        &self,
        index: usize,
        decoder: &Decoder,
    ) -> Result<Option<Column>, Error> {
        if let Some(field) = decoder.row_description().field(index)
            && let Some(data) = self.columns.get(index)
        {
            return Ok(Some(Column {
                value: Datum::new(
                    &data.data,
                    field.data_type(),
                    decoder.get_format(index),
                    data.is_null,
                )?,
            }));
        }

        Ok(None)
    }

    /// Get the column at index given row description. Error if not present.
    /// This should only be used when the absence of a column represents a bug
    /// in pgdog.
    pub(crate) fn get_column_checked(
        &self,
        idx: usize,
        decoder: &Decoder,
    ) -> Result<Column, Error> {
        self.get_column(idx, decoder)?
            .ok_or_else(|| Error::RequiredColumnMissing(idx))
    }

    /// How many columns in the data row.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.columns.len()
    }
}

/// Column with data type mapped to a Rust type.
#[derive(Debug, Clone)]
pub(crate) struct Column {
    /// Column value.
    pub(crate) value: Datum,
}

impl FromBytes for DataRow {
    fn from_bytes(mut bytes: Bytes) -> Result<Self, Error> {
        let message = bytes.clone();
        code!(bytes, 'D');
        let _len = bytes.get_i32();
        let columns = (0..bytes.get_i16())
            .map(|_| {
                let len = bytes.get_i32() as isize; // NULL = -1

                if len < 0 {
                    return (Bytes::new(), true);
                }

                let column = bytes.split_to(len as usize);
                (column, false)
            })
            .map(Data::from)
            .collect();

        Ok(Self {
            columns,
            message: Some(message),
        })
    }
}

impl ToBytes for DataRow {
    fn to_bytes(&self) -> Bytes {
        if let Some(message) = &self.message {
            return message.clone();
        }

        // Column count, then each column's length and bytes (none for NULL).
        let size = 2 + self
            .columns
            .iter()
            .map(|column| 4 + if column.is_null { 0 } else { column.len() })
            .sum::<usize>();
        let mut payload = Payload::named_with_capacity(self.code(), size);
        payload.put_i16(self.columns.len() as i16);

        for column in &self.columns {
            if column.is_null {
                payload.put_i32(-1);
            } else {
                payload.put_i32(column.len() as i32);
                payload.put(&column[..]);
            }
        }

        payload.freeze()
    }
}

impl Protocol for DataRow {
    fn code(&self) -> char {
        'D'
    }
}

impl From<DataRow> for Lsn {
    fn from(value: DataRow) -> Self {
        let value = value.get::<Lsn>(0, Format::Text);
        value.unwrap_or_default()
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::net::{Decoder, Field, RowDescription};
    use std::assert_matches;

    #[test]
    fn test_get_u64() {
        let row = DataRow::from_columns(vec![
            "0",
            "9223372036854775808",
            "18446744073709551615",
            "-1",
            "18446744073709551616",
            "invalid",
        ]);
        assert_eq!(row.get::<u64>(0, Format::Text), Some(0));
        assert_eq!(row.get::<u64>(1, Format::Text), Some(1_u64 << 63));
        assert_eq!(row.get::<u64>(2, Format::Text), Some(u64::MAX));
        for index in 3..=6 {
            assert_eq!(row.get::<u64>(index, Format::Text), None);
        }

        let row = DataRow::from_columns(vec![
            Bytes::from_static(&[0; 8]),
            Bytes::from_static(&[255; 8]),
            Bytes::from_static(&[0; 7]),
        ]);
        assert_eq!(row.get::<u64>(0, Format::Binary), Some(0));
        assert_eq!(row.get::<u64>(1, Format::Binary), Some(u64::MAX));
        assert_eq!(row.get::<u64>(2, Format::Binary), None);
    }

    #[test]
    fn test_column_count() {
        let mut dr = DataRow::new();
        dr.add("test").add(123_i64).add(Data::null());
        assert_eq!(DataRow::column_count(&dr.to_bytes()).unwrap(), 3);

        assert_eq!(
            DataRow::column_count(&DataRow::new().to_bytes()).unwrap(),
            0
        );

        assert!(matches!(
            DataRow::column_count(b"D\0\0"),
            Err(Error::UnexpectedEof)
        ));
        assert!(matches!(
            DataRow::column_count(b"C\0\0\0\x06\0\x01"),
            Err(Error::UnexpectedMessage('D', 'C'))
        ));
    }

    #[test]
    fn test_insert() {
        let mut dr = DataRow::new();
        dr.insert(4, "test", false);
        assert_eq!(dr.columns.len(), 5);
        assert_eq!(dr.get::<String>(4, Format::Text).unwrap(), "test");
        assert_eq!(dr.get::<String>(0, Format::Text).unwrap(), "");
    }

    #[test]
    fn test_data_row_serde() {
        let mut dr = DataRow::new();
        dr.add("hello");
        dr.add(42i64);
        dr.add(true);
        dr.add(Data::null());
        dr.add("world");

        let serialized = dr.to_bytes();
        let deserialized = DataRow::from_bytes(serialized).unwrap();

        assert_eq!(deserialized.len(), 5);
        assert_eq!(
            deserialized.get::<String>(0, Format::Text).unwrap(),
            "hello"
        );
        assert_eq!(deserialized.get::<String>(1, Format::Text).unwrap(), "42");
        assert_eq!(deserialized.get::<String>(2, Format::Text).unwrap(), "t");
        assert_eq!(deserialized.column(3), Some(Bytes::new()));
        assert_eq!(
            deserialized.get::<String>(4, Format::Text).unwrap(),
            "world"
        );

        assert_eq!(dr, deserialized);
    }

    #[test]
    fn test_data_row_encodes_into_one_exact_buffer() {
        let mut dr = DataRow::new();
        dr.add("hello").add(Data::null()).add("").add(42i64);

        let bytes = dr.to_bytes();
        // 'D', length, column count, then a length and bytes per column.
        assert_eq!(bytes.len(), 1 + 4 + 2 + (4 + 5) + 4 + 4 + (4 + 2));
        // The buffer was sized once, with no room left over from growing.
        let buffer = bytes.try_into_mut().expect("only reference");
        assert_eq!(buffer.capacity(), buffer.len());
    }

    #[test]
    fn test_drop_columns() {
        let mut dr = DataRow::new();
        dr.add("a");
        dr.add("b");
        dr.add("c");

        dr.drop_columns(&[1, 5].into_iter().collect());

        assert_eq!(dr.len(), 2);
        assert_eq!(dr.get::<String>(0, Format::Text).unwrap(), "a");
        assert_eq!(dr.get::<String>(1, Format::Text).unwrap(), "c");
    }

    #[test]
    fn test_array_field_should_not_decode_as_unknown() {
        let rd = RowDescription::new(&[Field {
            name: "ints".into(),
            table_oid: 0,
            column: 0,
            type_oid: 1007, // int4[]
            type_size: -1,
            type_modifier: -1,
            format: 0,
        }]);
        let decoder = Decoder::from(rd);

        let row = DataRow::from_columns(vec![Bytes::from_static(b"{1,2,3}")]);
        let column = row.get_column(0, &decoder).unwrap().unwrap();

        assert_matches!(
            column.value,
            Datum::Array(_),
            "array columns should participate in typed decoding"
        );
    }

    #[test]
    fn get_column_checked_returns_err_on_missing_field() {
        let rd = RowDescription::new(&[Field::bigint("stuff")]);
        let decoder = Decoder::from(rd);
        let row = DataRow::from_columns(vec![Bytes::from_static(b"1")]);

        let column = row.get_column_checked(0, &decoder);
        assert_matches!(column, Ok(_));

        let column = row.get_column_checked(1, &decoder);
        assert_matches!(column, Err(Error::RequiredColumnMissing(1)));
    }

    #[test]
    fn unchanged_row_is_sent_as_parsed() {
        use std::collections::hash_map::RandomState;
        use std::hash::BuildHasher;

        let mut built = DataRow::new();
        built.add("a").add(Data::null()).add("bc");
        let message = built.to_bytes();
        let parsed = DataRow::from_bytes(message.clone()).unwrap();

        // The same buffer, not a copy.
        assert_eq!(parsed.to_bytes().as_ptr(), message.as_ptr());
        // Parsed and built rows with the same columns are the same row.
        assert_eq!(parsed, built);
        let state = RandomState::new();
        assert_eq!(state.hash_one(&parsed), state.hash_one(&built));

        // Dropping nothing keeps the message.
        let mut row = parsed.clone();
        row.drop_columns(&BTreeSet::from([7]));
        assert_eq!(row.to_bytes().as_ptr(), message.as_ptr());

        // Any change encodes the new columns.
        let mut row = parsed.clone();
        row.drop_columns(&BTreeSet::from([1]));
        let mut expected = DataRow::new();
        expected.add("a").add("bc");
        assert_eq!(row.to_bytes(), expected.to_bytes());

        let mut row = parsed.clone();
        row.insert(1, "x", false);
        let mut expected = DataRow::new();
        expected.add("a").add("x").add("bc");
        assert_eq!(row.to_bytes(), expected.to_bytes());

        let mut row = parsed;
        row.add("d");
        let mut expected = built;
        expected.add("d");
        assert_eq!(row.to_bytes(), expected.to_bytes());
    }
}
