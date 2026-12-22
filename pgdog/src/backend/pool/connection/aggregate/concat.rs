//! `array_agg`, `jsonb_agg` and `string_agg`: the shards' results are joined,
//! as Postgres' combine functions for them do (`array_agg_combine`,
//! `array_agg_array_combine` and `string_agg_combine`). Without `ORDER BY` in
//! the call, Postgres keeps no order, so any order of the shards is valid.
//!
//! The results are joined as they arrive in the wire format, without decoding
//! their elements, so every element type works.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use super::Error;
use crate::net::messages::{Datum, Format};

/// `box` is the only built-in type that doesn't separate array elements with
/// a comma (`typdelim` in pg_type.dat).
const BOX_ARRAY: i32 = 1020;
const BYTEA: i32 = 17;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Function {
    ArrayAgg,
    JsonbAgg,
    StringAgg,
}

impl Function {
    fn name(self) -> &'static str {
        match self {
            Self::ArrayAgg => "array_agg",
            Self::JsonbAgg => "jsonb_agg",
            Self::StringAgg => "string_agg",
        }
    }
}

#[derive(Debug)]
enum Joined {
    /// No shard had a value.
    Null,
    /// One shard did: kept as it arrived.
    One(Bytes),
    /// Results of more than one shard.
    Many(BytesMut),
}

#[derive(Debug)]
pub(super) struct Concat {
    pub(super) column: usize,
    /// The `string_agg` delimiter, from a helper column.
    pub(super) delimiter_column: Option<usize>,
    function: Function,
    joined: Joined,
    /// Sizes of the dimensions after the first one, of a text array of
    /// arrays: every shard's must be the same.
    inner_dims: Vec<usize>,
}

impl Concat {
    pub(super) fn array_agg(column: usize) -> Self {
        Self::new(Function::ArrayAgg, column, None)
    }

    pub(super) fn jsonb_agg(column: usize) -> Self {
        Self::new(Function::JsonbAgg, column, None)
    }

    pub(super) fn string_agg(column: usize, delimiter_column: usize) -> Self {
        Self::new(Function::StringAgg, column, Some(delimiter_column))
    }

    fn new(function: Function, column: usize, delimiter_column: Option<usize>) -> Self {
        Self {
            column,
            delimiter_column,
            function,
            joined: Joined::Null,
            inner_dims: Vec::new(),
        }
    }

    /// Add one shard's result. `type_oid` is the result's type. `delimiter`
    /// is the `string_agg` delimiter, NULL for none.
    pub(super) fn accumulate(
        &mut self,
        value: Option<&Bytes>,
        delimiter: Option<&Bytes>,
        type_oid: i32,
        format: Format,
    ) -> Result<(), Error> {
        if self.function == Function::StringAgg && type_oid == BYTEA {
            return Err(self.unsupported("string_agg(bytea, bytea) is not yet supported"));
        }
        // A shard with no rows of the group, or only NULLs for string_agg.
        let Some(value) = value else {
            return Ok(());
        };
        if let (Function::ArrayAgg, Format::Text) = (self.function, format) {
            self.check_text_array(value)?;
        }

        let joined = match std::mem::replace(&mut self.joined, Joined::Null) {
            Joined::Null => {
                self.joined = Joined::One(value.clone());
                return Ok(());
            }
            Joined::One(first) => {
                let mut joined = BytesMut::with_capacity(first.len() + value.len() + 2);
                joined.extend_from_slice(&first);
                joined
            }
            Joined::Many(joined) => joined,
        };
        self.joined = Joined::Many(joined);
        let Joined::Many(joined) = &mut self.joined else {
            unreachable!("just set");
        };

        match (self.function, format) {
            (Function::ArrayAgg, Format::Text) => {
                // {a,b} and {c} make {a,b,c}.
                joined.truncate(joined.len() - 1);
                joined.put_u8(if type_oid == BOX_ARRAY { b';' } else { b',' });
                joined.extend_from_slice(&value[1..]);
            }
            (Function::ArrayAgg, Format::Binary) => join_binary_arrays(joined, value)?,
            (Function::JsonbAgg, format) => {
                // [a, b] and [c] make [a, b, c]. Binary jsonb is a version
                // byte and the same text.
                let value = match format {
                    Format::Text => &value[..],
                    Format::Binary => value.get(1..).unwrap_or_default(),
                };
                if value.first() != Some(&b'[') {
                    return Err(
                        self.unsupported("jsonb_agg returned something other than an array")
                    );
                }
                joined.truncate(joined.len() - 1);
                joined.extend_from_slice(b", ");
                joined.extend_from_slice(&value[1..]);
            }
            (Function::StringAgg, _) => {
                // Text is the same in both formats.
                if let Some(delimiter) = delimiter {
                    joined.extend_from_slice(delimiter);
                }
                joined.extend_from_slice(value);
            }
        }

        Ok(())
    }

    pub(super) fn finalize(self) -> Datum {
        match self.joined {
            Joined::Null => Datum::Null,
            Joined::One(value) => Datum::Unknown(value),
            Joined::Many(joined) => Datum::Unknown(joined.freeze()),
        }
    }

    /// A text array can be joined to another one: no explicit bounds, and an
    /// array of arrays has the same inner sizes as the others.
    fn check_text_array(&mut self, value: &Bytes) -> Result<(), Error> {
        match value.first() {
            Some(b'{') => {}
            // e.g. [1:1][0:1]={{1,2}}
            Some(b'[') => {
                return Err(self.unsupported(
                    "array_agg of arrays with lower bounds other than 1 is not yet supported in text format",
                ));
            }
            _ => return Err(self.unsupported("array_agg returned something other than an array")),
        }
        if value.get(1) != Some(&b'{') {
            return Ok(());
        }
        let inner_dims = inner_dims(value);
        if self.inner_dims.is_empty() {
            self.inner_dims = inner_dims;
        } else if self.inner_dims != inner_dims {
            return Err(different_dimensionality());
        }
        Ok(())
    }

    fn unsupported(&self, reason: &str) -> Error {
        Error::UnsupportedAggregation {
            function: self.function.name().to_owned(),
            reason: reason.to_owned(),
        }
    }
}

/// Postgres' error for arrays of arrays of different sizes.
fn different_dimensionality() -> Error {
    Error::UnsupportedAggregation {
        function: String::from("array_agg"),
        reason: String::from("cannot accumulate arrays of different dimensionality"),
    }
}

/// Binary arrays: `ndim`, has-NULL flag, element type, then the size and lower
/// bound of every dimension, then the elements. The first dimensions add up,
/// the others must match, as in `array_agg_array_combine()`.
fn join_binary_arrays(joined: &mut BytesMut, value: &Bytes) -> Result<(), Error> {
    let header = |array: &[u8]| -> Result<(i32, usize), Error> {
        let mut array = array;
        if array.len() < 12 {
            return Err(different_dimensionality());
        }
        let ndim = array.get_i32();
        let header = 12 + 8 * usize::try_from(ndim).map_err(|_| different_dimensionality())?;
        if array.len() + 4 < header {
            return Err(different_dimensionality());
        }
        Ok((ndim, header))
    };
    let (ndim, header_len) = header(joined)?;
    if header(value)? != (ndim, header_len) || ndim == 0 {
        return Err(different_dimensionality());
    }
    // Sizes and lower bounds of the dimensions after the first one.
    if joined[20..header_len] != value[20..header_len] {
        return Err(different_dimensionality());
    }

    let size = |array: &[u8]| i32::from_be_bytes(array[12..16].try_into().expect("4 bytes"));
    let total =
        size(joined)
            .checked_add(size(value))
            .ok_or_else(|| Error::UnsupportedAggregation {
                function: String::from("array_agg"),
                reason: String::from("array size exceeds the maximum allowed"),
            })?;
    joined[12..16].copy_from_slice(&total.to_be_bytes());
    // Has NULLs if either does.
    if value[7] == 1 {
        joined[7] = 1;
    }
    joined.extend_from_slice(&value[header_len..]);
    Ok(())
}

/// Sizes of the dimensions after the first one of a text array of arrays,
/// read from its first element: `{{{1,2,3},{4,5,6}}}` is `[2, 3]`.
fn inner_dims(array: &[u8]) -> Vec<usize> {
    let mut dims = Vec::new();
    // Elements so far in the open sub-array of every depth.
    let mut counts: Vec<usize> = Vec::new();
    // The shallowest depth whose size is known.
    let mut known = usize::MAX;
    let mut quoted = false;
    let mut escaped = false;
    for &byte in array {
        if escaped {
            escaped = false;
            continue;
        }
        match byte {
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            _ if quoted => {}
            b'{' => counts.push(1),
            b',' | b';' => {
                if let Some(count) = counts.last_mut() {
                    *count += 1;
                }
            }
            b'}' => {
                let count = counts.pop().unwrap_or_default();
                // The first sub-array to close at a depth sets its size. The
                // deepest closes first, then each shallower one.
                let depth = counts.len() + 1;
                if depth < known {
                    dims.push(count);
                    known = depth;
                }
                // Done when the first element of the outer array closes.
                if counts.len() == 1 {
                    break;
                }
            }
            _ => {}
        }
    }
    dims.reverse();
    dims
}

#[cfg(test)]
mod tests {
    use super::*;

    fn join(
        function: Concat,
        values: &[Option<&str>],
        type_oid: i32,
        format: Format,
    ) -> Result<Datum, Error> {
        let mut state = function;
        let delimiter = Bytes::from_static(b", ");
        for value in values {
            let value = value.map(|value| Bytes::copy_from_slice(value.as_bytes()));
            state.accumulate(value.as_ref(), Some(&delimiter), type_oid, format)?;
        }
        Ok(state.finalize())
    }

    fn text(datum: Datum) -> String {
        match datum {
            Datum::Unknown(bytes) => String::from_utf8(bytes.to_vec()).unwrap(),
            other => panic!("not bytes: {other:?}"),
        }
    }

    #[test]
    fn joins_text_arrays() {
        let joined = join(
            Concat::array_agg(0),
            &[Some("{1,NULL}"), None, Some("{3}")],
            1007,
            Format::Text,
        );
        assert_eq!(text(joined.unwrap()), "{1,NULL,3}");

        let boxes = join(
            Concat::array_agg(0),
            &[Some("{(1,1),(0,0)}"), Some("{(2,2),(1,1)}")],
            BOX_ARRAY,
            Format::Text,
        );
        assert_eq!(text(boxes.unwrap()), "{(1,1),(0,0);(2,2),(1,1)}");

        // Only one shard had rows: its result as is. None had: NULL.
        let one = join(
            Concat::array_agg(0),
            &[None, Some("{\"a,}\"}")],
            1009,
            Format::Text,
        );
        assert_eq!(text(one.unwrap()), "{\"a,}\"}");
        let none = join(Concat::array_agg(0), &[None, None], 1009, Format::Text);
        assert_eq!(none.unwrap(), Datum::Null);
    }

    #[test]
    fn joins_text_arrays_of_arrays_of_the_same_size() {
        let joined = join(
            Concat::array_agg(0),
            &[Some("{{1,2},{3,4}}"), Some("{{\"5,}\",6}}")],
            1009,
            Format::Text,
        );
        assert_eq!(text(joined.unwrap()), "{{1,2},{3,4},{\"5,}\",6}}");

        assert_eq!(inner_dims(b"{{{1,2,3},{4,5,6}}}"), [2, 3]);
        let different = join(
            Concat::array_agg(0),
            &[Some("{{1,2}}"), Some("{{1,2,3}}")],
            1007,
            Format::Text,
        );
        assert!(
            matches!(different, Err(Error::UnsupportedAggregation { reason, .. }) if reason.contains("dimensionality"))
        );

        let bounds = join(
            Concat::array_agg(0),
            &[Some("[1:1][0:1]={{1,2}}")],
            1007,
            Format::Text,
        );
        assert!(matches!(bounds, Err(Error::UnsupportedAggregation { .. })));
    }

    fn binary_array(dims: &[(i32, i32)], has_null: bool, elements: &[Option<i32>]) -> Bytes {
        let mut array = BytesMut::new();
        array.put_i32(dims.len() as i32);
        array.put_i32(has_null as i32);
        array.put_i32(23);
        for (size, lower) in dims {
            array.put_i32(*size);
            array.put_i32(*lower);
        }
        for element in elements {
            match element {
                Some(element) => {
                    array.put_i32(4);
                    array.put_i32(*element);
                }
                None => array.put_i32(-1),
            }
        }
        array.freeze()
    }

    #[test]
    fn joins_binary_arrays() {
        let mut state = Concat::array_agg(0);
        for value in [
            binary_array(&[(2, 1)], false, &[Some(1), Some(2)]),
            binary_array(&[(1, 1)], true, &[None]),
        ] {
            state
                .accumulate(Some(&value), None, 1007, Format::Binary)
                .unwrap();
        }
        assert_eq!(
            state.finalize(),
            Datum::Unknown(binary_array(&[(3, 1)], true, &[Some(1), Some(2), None]))
        );

        // Arrays of arrays: the inner sizes and bounds must match.
        let mut state = Concat::array_agg(0);
        let first = binary_array(&[(1, 1), (2, 1)], false, &[Some(1), Some(2)]);
        state
            .accumulate(Some(&first), None, 1007, Format::Binary)
            .unwrap();
        let other = binary_array(&[(1, 1), (2, 0)], false, &[Some(3), Some(4)]);
        assert!(
            state
                .accumulate(Some(&other), None, 1007, Format::Binary)
                .is_err()
        );
        let wider = binary_array(&[(1, 1), (3, 1)], false, &[Some(3), Some(4), Some(5)]);
        assert!(
            state
                .accumulate(Some(&wider), None, 1007, Format::Binary)
                .is_err()
        );
    }

    #[test]
    fn joins_jsonb_arrays() {
        let joined = join(
            Concat::jsonb_agg(0),
            &[Some(r#"[{"a": 1}, null]"#), None, Some("[[1, 2]]")],
            3802,
            Format::Text,
        );
        assert_eq!(text(joined.unwrap()), r#"[{"a": 1}, null, [1, 2]]"#);

        let joined = join(
            Concat::jsonb_agg(0),
            &[Some("\x01[1]"), Some("\x01[2, 3]")],
            3802,
            Format::Binary,
        );
        assert_eq!(text(joined.unwrap()), "\x01[1, 2, 3]");
    }

    #[test]
    fn joins_strings_with_the_delimiter() {
        let joined = join(
            Concat::string_agg(0, 1),
            &[Some("a, b"), None, Some("c")],
            25,
            Format::Text,
        );
        assert_eq!(text(joined.unwrap()), "a, b, c");

        // A NULL delimiter is none.
        let mut state = Concat::string_agg(0, 1);
        for value in [Bytes::from_static(b"a"), Bytes::from_static(b"b")] {
            state
                .accumulate(Some(&value), None, 25, Format::Binary)
                .unwrap();
        }
        assert_eq!(text(state.finalize()), "ab");

        let bytea = join(
            Concat::string_agg(0, 1),
            &[Some("\\x61")],
            BYTEA,
            Format::Text,
        );
        assert!(matches!(bytea, Err(Error::UnsupportedAggregation { .. })));
    }
}
