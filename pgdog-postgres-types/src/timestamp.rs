use std::{fmt::Display, str::from_utf8};

use super::*;

use super::interval::{FractionalMicros, parse_fractional_micros};
use bytes::{Buf, Bytes};
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

// PostgreSQL epoch is 2000-01-01 00:00:00 UTC, which is 946684800 seconds after Unix epoch
pub(crate) const POSTGRES_EPOCH_MICROS: i64 = 946684800000000; // microseconds

#[derive(Debug, Copy, Clone, PartialEq, Eq, Default, Hash, Serialize, Deserialize, JsonSchema)]
pub struct Timestamp {
    pub year: i64,
    pub month: i8,
    pub day: i8,
    pub hour: i8,
    pub minute: i8,
    pub second: i8,
    pub micros: i32,
    pub offset: Option<i8>,
    /// Special value indicator: None for normal values, Some(true) for infinity, Some(false) for -infinity
    pub special: Option<bool>,
}

impl PartialOrd for Timestamp {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Timestamp {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;

        match (self.special, other.special) {
            (Some(left), Some(right)) => left.cmp(&right),
            (None, None) => self
                .year
                .cmp(&other.year)
                .then_with(|| self.month.cmp(&other.month))
                .then_with(|| self.day.cmp(&other.day))
                .then_with(|| self.hour.cmp(&other.hour))
                .then_with(|| self.minute.cmp(&other.minute))
                .then_with(|| self.second.cmp(&other.second))
                .then_with(|| self.micros.cmp(&other.micros)),
            (Some(false), _) => Ordering::Less,
            (_, Some(false)) => Ordering::Greater,
            (Some(true), _) => Ordering::Greater,
            (_, Some(true)) => Ordering::Less,
        }
    }
}

impl ToDataRowColumn for Timestamp {
    fn to_data_row_column(&self) -> Data {
        self.encode(Format::Text).unwrap().into()
    }
}

impl Display for Timestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(positive) = self.special {
            return f.write_str(if positive { "infinity" } else { "-infinity" });
        }

        write!(
            f,
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        )?;

        // Postgres omits a zero fraction.
        if self.micros != 0 {
            write!(f, ".{}", FractionalMicros(self.micros))?;
        }

        if let Some(offset) = self.offset {
            write!(f, "{:+03}", offset)?;
        }

        Ok(())
    }
}

/// Take the digits at the start of `text`.
fn digits<'a>(text: &mut &'a [u8]) -> &'a [u8] {
    let count = text.iter().take_while(|byte| byte.is_ascii_digit()).count();
    let (digits, rest) = text.split_at(count);
    *text = rest;
    digits
}

/// Take the number at the start of `text`.
fn number<T: TryFrom<i64>>(text: &mut &[u8]) -> Option<T> {
    let digits = digits(text);
    // No part of a timestamp is longer, and this many digits can't overflow.
    if digits.is_empty() || digits.len() > 9 {
        return None;
    }
    let number = digits
        .iter()
        .fold(0, |number, digit| number * 10 + i64::from(digit - b'0'));
    number.try_into().ok()
}

/// Take `separator` from the start of `text`, if it's there.
fn separator(text: &mut &[u8], separator: u8) -> Option<()> {
    *text = text.strip_prefix(&[separator])?;
    Some(())
}

impl Timestamp {
    /// Parse `YYYY-MM-DD[ HH:MM[:SS[.FFFFFF]][+HH]]` in one pass over the text.
    /// Sorting rows by a timestamp does this for every row.
    fn parse(mut text: &[u8]) -> Option<Self> {
        let text = &mut text;
        let mut result = Self {
            year: number(text)?,
            ..Default::default()
        };
        separator(text, b'-')?;
        result.month = number(text)?;
        separator(text, b'-')?;
        result.day = number(text)?;

        if separator(text, b' ').is_some() {
            result.hour = number(text)?;
            separator(text, b':')?;
            result.minute = number(text)?;
            if separator(text, b':').is_some() {
                result.second = number(text)?;
                if separator(text, b'.').is_some() {
                    let fraction = from_utf8(digits(text)).ok()?;
                    result.micros = parse_fractional_micros(fraction).ok()?;
                }
            }
            // Offsets are whole hours; "+05:30" fails to parse here.
            if separator(text, b'+').is_some() {
                result.offset = Some(number(text)?);
            } else if separator(text, b'-').is_some() {
                result.offset = Some(-number::<i8>(text)?);
            }
        }

        // " BC" can follow.
        (text.is_empty() || text.starts_with(b" ")).then_some(result)
    }

    /// Convert Postgres timestamp to timestamp without timezone.
    pub fn to_naive_datetime(&self) -> NaiveDateTime {
        NaiveDateTime::new(
            NaiveDate::from_ymd_opt(self.year as i32, self.month as u32, self.day as u32)
                .unwrap_or_default(),
            NaiveTime::from_hms_micro_opt(
                self.hour as u32,
                self.minute as u32,
                self.second as u32,
                self.micros as u32,
            )
            .unwrap_or_default(),
        )
    }

    /// Create a timestamp representing positive infinity
    pub fn infinity() -> Self {
        Self {
            special: Some(true),
            ..Default::default()
        }
    }

    /// Create a timestamp representing negative infinity
    pub fn neg_infinity() -> Self {
        Self {
            special: Some(false),
            ..Default::default()
        }
    }

    /// Convert to microseconds since PostgreSQL epoch (2000-01-01)
    /// Returns i64::MAX for infinity, i64::MIN for -infinity
    pub fn to_pg_epoch_micros(&self) -> Result<i64, Error> {
        match self.special {
            Some(true) => Ok(i64::MAX),
            Some(false) => Ok(i64::MIN),
            None => {
                // Create NaiveDateTime from components
                #[allow(clippy::unnecessary_lazy_evaluations)]
                let date =
                    NaiveDate::from_ymd_opt(self.year as i32, self.month as u32, self.day as u32)
                        .ok_or_else(|| Error::InvalidTimestamp)?;
                #[allow(clippy::unnecessary_lazy_evaluations)]
                let time = NaiveTime::from_hms_micro_opt(
                    self.hour as u32,
                    self.minute as u32,
                    self.second as u32,
                    self.micros as u32,
                )
                .ok_or_else(|| Error::InvalidTimestamp)?;
                let dt = NaiveDateTime::new(date, time);

                // Get Unix epoch microseconds and subtract PostgreSQL epoch offset
                Ok(dt.and_utc().timestamp_micros() - POSTGRES_EPOCH_MICROS)
            }
        }
    }

    /// Create timestamp from microseconds since PostgreSQL epoch (2000-01-01)
    pub fn from_pg_epoch_micros(micros: i64) -> Result<Self, Error> {
        if micros == i64::MAX {
            return Ok(Self::infinity());
        }
        if micros == i64::MIN {
            return Ok(Self::neg_infinity());
        }

        // Convert PostgreSQL epoch to Unix epoch
        let unix_micros = micros + POSTGRES_EPOCH_MICROS;

        // Create DateTime from Unix microseconds
        #[allow(clippy::unnecessary_lazy_evaluations)]
        let dt = chrono::DateTime::from_timestamp_micros(unix_micros)
            .ok_or_else(|| Error::InvalidTimestamp)?
            .naive_utc();

        // Extract components
        let date = dt.date();
        let time = dt.time();

        Ok(Self {
            year: date.year() as i64,
            month: date.month() as i8,
            day: date.day() as i8,
            hour: time.hour() as i8,
            minute: time.minute() as i8,
            second: time.second() as i8,
            micros: (time.nanosecond() / 1000) as i32,
            offset: None,
            special: None,
        })
    }
}

impl FromDataType for Timestamp {
    fn decode(bytes: &[u8], encoding: Format) -> Result<Self, Error> {
        match encoding {
            Format::Text => {
                match bytes {
                    b"infinity" => return Ok(Self::infinity()),
                    b"-infinity" => return Ok(Self::neg_infinity()),
                    _ => (),
                }
                let Some(result) = Self::parse(bytes) else {
                    return Err(Error::InvalidTimestamp);
                };

                // Validate ranges
                if result.month < 1
                    || result.month > 12
                    || result.day < 1
                    || result.day > 31
                    || result.hour < 0
                    || result.hour > 23
                    || result.minute < 0
                    || result.minute > 59
                    || result.second < 0
                    || result.second > 59
                    || result.micros < 0
                    || result.micros > 999999
                {
                    return Err(Error::InvalidTimestamp);
                }

                Ok(result)
            }
            Format::Binary => {
                if bytes.len() != 8 {
                    return Err(Error::WrongSizeBinary(bytes.len()));
                }

                let mut bytes = bytes;
                let micros = bytes.get_i64();

                // Handle special values
                if micros == i64::MAX {
                    return Ok(Timestamp::infinity());
                }
                if micros == i64::MIN {
                    return Ok(Timestamp::neg_infinity());
                }

                // Convert microseconds to timestamp
                Timestamp::from_pg_epoch_micros(micros)
            }
        }
    }

    fn encode(&self, encoding: Format) -> Result<Bytes, Error> {
        match encoding {
            Format::Text => Ok(Bytes::copy_from_slice(self.to_string().as_bytes())),
            Format::Binary => {
                let micros = self.to_pg_epoch_micros()?;
                Ok(Bytes::copy_from_slice(&micros.to_be_bytes()))
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_timestamp_fractional_seconds() {
        for (fraction, micros) in [
            ("0", 0),
            ("000000", 0),
            ("1", 100_000),
            ("01", 10_000),
            ("001", 1_000),
            ("0001", 100),
            ("00001", 10),
            ("000001", 1),
            ("12345", 123_450),
            ("123456", 123_456),
        ] {
            for offset in ["", "+00", "-08"] {
                let input = format!("2025-03-05 14:51:42.{fraction}{offset}");
                let timestamp = Timestamp::decode(input.as_bytes(), Format::Text)
                    .expect("valid PostgreSQL timestamp");
                assert_eq!(timestamp.micros, micros, "{input}");
                assert_eq!(
                    timestamp.to_pg_epoch_micros().expect("valid timestamp") % 1_000_000,
                    i64::from(micros),
                    "{input}"
                );
            }
        }
    }

    #[test]
    fn test_timestamp_text_fraction_matches_postgres() {
        for (input, expected) in [
            ("2025-03-05 14:51:42", "2025-03-05 14:51:42"),
            ("2025-03-05 14:51:42.000000", "2025-03-05 14:51:42"),
            ("2025-03-05 14:51:42.5", "2025-03-05 14:51:42.5"),
            ("2025-03-05 14:51:42.010", "2025-03-05 14:51:42.01"),
            ("2025-03-05 14:51:42.000001", "2025-03-05 14:51:42.000001"),
            ("2025-03-05 14:51:42.123450", "2025-03-05 14:51:42.12345"),
            ("2025-03-05 14:51:42.123456", "2025-03-05 14:51:42.123456"),
            ("2025-03-05 14:51:42.100000+00", "2025-03-05 14:51:42.1+00"),
            ("2025-03-05 14:51:42-08", "2025-03-05 14:51:42-08"),
        ] {
            let timestamp = Timestamp::decode(input.as_bytes(), Format::Text)
                .expect("valid PostgreSQL timestamp");
            let encoded = timestamp.encode(Format::Text).expect("text encoding");
            assert_eq!(encoded, expected.as_bytes(), "{input}");
        }
    }

    #[test]
    fn test_timestamp_text_forms() {
        let date = Timestamp {
            year: 2026,
            month: 1,
            day: 19,
            ..Default::default()
        };
        let time = Timestamp {
            hour: 23,
            minute: 59,
            ..date
        };
        for (input, expected) in [
            ("2026-01-19", date),
            ("2026-01-19 23:59", time),
            ("2026-01-19 23:59:07", Timestamp { second: 7, ..time }),
            (
                "2026-01-19 23:59:07.25-08",
                Timestamp {
                    second: 7,
                    micros: 250_000,
                    offset: Some(-8),
                    ..time
                },
            ),
            (
                "12026-01-19 23:59:07+14",
                Timestamp {
                    year: 12026,
                    second: 7,
                    offset: Some(14),
                    ..time
                },
            ),
        ] {
            let timestamp = Timestamp::decode(input.as_bytes(), Format::Text).expect(input);
            assert_eq!(timestamp, expected, "{input}");
        }
    }

    #[test]
    fn test_timestamp_rejects_malformed_text() {
        for input in [
            "",
            "2026",
            "2026-01",
            "2026-01-19 ",
            "2026-01-19T23:59:07",
            "2026-01-19 23",
            "2026-01-19 23:",
            "2026-01-19 23:59:07.",
            "2026-01-19 23:59:07+",
            "2026-01-19 23:59:07+00x",
            "2026-01-19- 23:59:07",
            "2026-01-300 23:59:07",
            "99999999999999999999-01-19",
            "\u{0661}-01-19",
        ] {
            assert!(
                Timestamp::decode(input.as_bytes(), Format::Text).is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn test_timestamp_rejects_offset_with_minutes() {
        // Not representable as whole hours; must not be truncated to +05.
        for input in ["2025-01-15 10:00:15+05:30", "2025-01-15 10:00:15.5+05:30"] {
            assert!(
                Timestamp::decode(input.as_bytes(), Format::Text).is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn test_timestamp_rejects_invalid_fraction() {
        for fraction in ["", "0000000", "1234567", "abc"] {
            let input = format!("2025-03-05 14:51:42.{fraction}");
            assert!(Timestamp::decode(input.as_bytes(), Format::Text).is_err());
        }
    }

    #[test]
    fn test_timestamp() {
        let ts = "2025-03-05 14:51:42.798425".as_bytes();
        let ts = Timestamp::decode(ts, Format::Text).unwrap();

        assert_eq!(ts.year, 2025);
        assert_eq!(ts.month, 3);
        assert_eq!(ts.day, 5);
        assert_eq!(ts.hour, 14);
        assert_eq!(ts.minute, 51);
        assert_eq!(ts.second, 42);
        assert_eq!(ts.micros, 798425);
    }

    #[test]
    fn test_binary_decode_pg_epoch() {
        let bytes: [u8; 8] = [0, 0, 0, 0, 0, 0, 0, 0];
        let ts = Timestamp::decode(&bytes, Format::Binary).unwrap();

        assert_eq!(ts.year, 2000);
        assert_eq!(ts.month, 1);
        assert_eq!(ts.day, 1);
        assert_eq!(ts.hour, 0);
        assert_eq!(ts.minute, 0);
        assert_eq!(ts.second, 0);
        assert_eq!(ts.micros, 0);
    }

    #[test]
    fn test_binary_decode_specific_timestamp() {
        let bytes: [u8; 8] = [0x00, 0x02, 0xDC, 0x6C, 0x0E, 0xBC, 0xBE, 0x00];
        let result = Timestamp::decode(&bytes, Format::Binary);
        assert!(result.is_ok());
    }

    #[test]
    fn test_binary_decode_infinity() {
        let bytes: [u8; 8] = [0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
        let ts = Timestamp::decode(&bytes, Format::Binary).unwrap();
        assert_eq!(ts.special, Some(true));
    }

    #[test]
    fn test_binary_decode_neg_infinity() {
        let bytes: [u8; 8] = [0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
        let ts = Timestamp::decode(&bytes, Format::Binary).unwrap();
        assert_eq!(ts.special, Some(false));
    }

    #[test]
    fn test_binary_decode_wrong_size() {
        let bytes: [u8; 4] = [0, 0, 0, 0];
        let result = Timestamp::decode(&bytes, Format::Binary);
        assert!(result.is_err());

        let bytes: [u8; 12] = [0; 12];
        let result = Timestamp::decode(&bytes, Format::Binary);
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_encode_pg_epoch() {
        let ts = Timestamp {
            year: 2000,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        let encoded = ts.encode(Format::Binary).unwrap();
        assert_eq!(encoded.len(), 8);
        assert_eq!(&encoded[..], &[0, 0, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn test_binary_encode_specific_timestamp() {
        let ts = Timestamp {
            year: 2025,
            month: 7,
            day: 18,
            hour: 12,
            minute: 34,
            second: 56,
            micros: 789012,
            offset: None,
            special: None,
        };

        let encoded = ts.encode(Format::Binary).unwrap();
        assert_eq!(encoded.len(), 8);
    }

    #[test]
    fn test_binary_round_trip() {
        let original = Timestamp {
            year: 2023,
            month: 6,
            day: 15,
            hour: 14,
            minute: 30,
            second: 45,
            micros: 123456,
            offset: None,
            special: None,
        };

        let encoded = original.encode(Format::Binary).unwrap();
        let decoded = Timestamp::decode(&encoded, Format::Binary).unwrap();

        assert_eq!(decoded.year, original.year);
        assert_eq!(decoded.month, original.month);
        assert_eq!(decoded.day, original.day);
        assert_eq!(decoded.hour, original.hour);
        assert_eq!(decoded.minute, original.minute);
        assert_eq!(decoded.second, original.second);
        assert_eq!(decoded.micros, original.micros);
    }

    #[test]
    fn test_timestamp_ordering() {
        let ts1 = Timestamp {
            year: 2020,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        let ts2 = Timestamp {
            year: 2021,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        assert!(ts1 < ts2);
        assert!(ts2 > ts1);
        assert_eq!(ts1.cmp(&ts1), std::cmp::Ordering::Equal);
    }

    #[test]
    fn test_timestamp_microsecond_ordering() {
        let ts1 = Timestamp {
            year: 2020,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 100,
            offset: None,
            special: None,
        };

        let ts2 = Timestamp {
            year: 2020,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 200,
            offset: None,
            special: None,
        };

        assert!(ts1 < ts2);
    }

    #[test]
    fn test_to_pg_epoch_micros() {
        let ts = Timestamp {
            year: 2000,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };
        let micros = ts.to_pg_epoch_micros().unwrap();
        assert_eq!(micros, 0);
    }

    #[test]
    fn test_from_pg_epoch_micros() {
        let ts = Timestamp::from_pg_epoch_micros(0).unwrap();
        assert_eq!(ts.year, 2000);
        assert_eq!(ts.month, 1);
        assert_eq!(ts.day, 1);
        assert_eq!(ts.hour, 0);
        assert_eq!(ts.minute, 0);
        assert_eq!(ts.second, 0);
        assert_eq!(ts.micros, 0);
    }

    #[test]
    fn test_infinity_creation() {
        let inf = Timestamp::infinity();
        let neg_inf = Timestamp::neg_infinity();
        assert!(neg_inf < inf);
        assert_eq!(inf.special, Some(true));
        assert_eq!(neg_inf.special, Some(false));
    }

    #[test]
    fn test_invalid_timestamp_components() {
        // Test invalid date components
        let invalid_ts = Timestamp {
            year: 2025,
            month: 13, // Invalid month
            day: 15,
            hour: 12,
            minute: 30,
            second: 45,
            micros: 0,
            offset: None,
            special: None,
        };

        // Should return error, not panic
        assert!(invalid_ts.to_pg_epoch_micros().is_err());

        // Test invalid day
        let invalid_ts2 = Timestamp {
            year: 2025,
            month: 2,
            day: 30, // February 30th doesn't exist
            hour: 12,
            minute: 30,
            second: 45,
            micros: 0,
            offset: None,
            special: None,
        };
        assert!(invalid_ts2.to_pg_epoch_micros().is_err());

        // Test invalid time components
        let invalid_ts3 = Timestamp {
            year: 2025,
            month: 1,
            day: 1,
            hour: 25, // Invalid hour
            minute: 30,
            second: 45,
            micros: 0,
            offset: None,
            special: None,
        };
        assert!(invalid_ts3.to_pg_epoch_micros().is_err());
    }

    #[test]
    fn test_text_parsing_validation() {
        // Test parsing invalid month
        let invalid = "2025-13-05 14:51:42.798425".as_bytes();
        let result = Timestamp::decode(invalid, Format::Text);
        assert!(result.is_err());

        // Test parsing invalid day
        let invalid = "2025-02-32 14:51:42.798425".as_bytes();
        let result = Timestamp::decode(invalid, Format::Text);
        assert!(result.is_err());

        // Test parsing invalid hour
        let invalid = "2025-03-05 25:51:42.798425".as_bytes();
        let result = Timestamp::decode(invalid, Format::Text);
        assert!(result.is_err());

        // Test parsing invalid minute
        let invalid = "2025-03-05 14:61:42.798425".as_bytes();
        let result = Timestamp::decode(invalid, Format::Text);
        assert!(result.is_err());

        // Test parsing invalid second
        let invalid = "2025-03-05 14:51:65.798425".as_bytes();
        let result = Timestamp::decode(invalid, Format::Text);
        assert!(result.is_err());

        // Test parsing invalid microseconds
        let invalid = "2025-03-05 14:51:42.9999999".as_bytes();
        let result = Timestamp::decode(invalid, Format::Text);
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_encoding_with_invalid_components() {
        // Test that binary encoding handles errors properly
        let invalid_ts = Timestamp {
            year: 2025,
            month: 13, // Invalid
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        // encode should propagate the error from to_pg_epoch_micros
        let result = invalid_ts.encode(Format::Binary);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::InvalidTimestamp));
    }

    #[test]
    fn test_from_pg_epoch_micros_special_values() {
        // Test that special values are handled correctly
        let infinity_result = Timestamp::from_pg_epoch_micros(i64::MAX);
        assert!(infinity_result.is_ok());
        assert_eq!(infinity_result.unwrap().special, Some(true));

        let neg_infinity_result = Timestamp::from_pg_epoch_micros(i64::MIN);
        assert!(neg_infinity_result.is_ok());
        assert_eq!(neg_infinity_result.unwrap().special, Some(false));
    }

    #[test]
    fn test_microsecond_parsing_still_works() {
        // This test confirms that microsecond parsing still works after removing
        // the duplicate assign! on line 199
        let ts_with_micros = "2025-03-05 14:51:42.123456".as_bytes();
        let ts = Timestamp::decode(ts_with_micros, Format::Text).unwrap();
        assert_eq!(ts.micros, 123456);

        // Test with timezone offset too
        let ts_with_tz = "2025-03-05 14:51:42.654321-08".as_bytes();
        let ts = Timestamp::decode(ts_with_tz, Format::Text).unwrap();
        assert_eq!(ts.micros, 654321);
        assert_eq!(ts.offset, Some(-8));

        // Test with positive offset
        let ts_with_tz = "2025-03-05 14:51:42.999999+05".as_bytes();
        let ts = Timestamp::decode(ts_with_tz, Format::Text).unwrap();
        assert_eq!(ts.micros, 999999);
        assert_eq!(ts.offset, Some(5));
    }

    #[test]
    fn test_datum_timestamp_comparison() {
        use super::super::Datum;

        let ts1 = Timestamp {
            year: 2020,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        let ts2 = Timestamp {
            year: 2021,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        let d1 = Datum::Timestamp(ts1);
        let d2 = Datum::Timestamp(ts2);

        assert!(d1 < d2);
        assert_eq!(d1.partial_cmp(&d2), Some(std::cmp::Ordering::Less));
    }

    #[test]
    fn test_display_offset_formatting() {
        let ts_utc = Timestamp {
            year: 2024,
            month: 1,
            day: 15,
            hour: 12,
            minute: 30,
            second: 45,
            micros: 123456,
            offset: Some(0),
            special: None,
        };
        assert_eq!(ts_utc.to_string(), "2024-01-15 12:30:45.123456+00");

        let ts_positive = Timestamp {
            year: 2024,
            month: 1,
            day: 15,
            hour: 12,
            minute: 30,
            second: 45,
            micros: 0,
            offset: Some(5),
            special: None,
        };
        assert_eq!(ts_positive.to_string(), "2024-01-15 12:30:45+05");

        let ts_negative = Timestamp {
            year: 2024,
            month: 1,
            day: 15,
            hour: 12,
            minute: 30,
            second: 45,
            micros: 0,
            offset: Some(-8),
            special: None,
        };
        assert_eq!(ts_negative.to_string(), "2024-01-15 12:30:45-08");

        let ts_no_offset = Timestamp {
            year: 2024,
            month: 1,
            day: 15,
            hour: 12,
            minute: 30,
            second: 45,
            micros: 0,
            offset: None,
            special: None,
        };
        assert_eq!(ts_no_offset.to_string(), "2024-01-15 12:30:45");
    }

    #[test]
    fn test_datum_timestamp_encode() {
        use super::super::Datum;

        let ts = Timestamp {
            year: 2024,
            month: 6,
            day: 15,
            hour: 10,
            minute: 30,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        let datum = Datum::Timestamp(ts);
        let encoded = datum.encode(Format::Text).unwrap();
        assert_eq!(
            std::str::from_utf8(&encoded).unwrap(),
            "2024-06-15 10:30:00"
        );
    }

    #[test]
    fn test_datum_timestamp_encode_binary() {
        use super::super::Datum;

        let ts = Timestamp {
            year: 2024,
            month: 6,
            day: 15,
            hour: 10,
            minute: 30,
            second: 0,
            micros: 0,
            offset: None,
            special: None,
        };

        let datum = Datum::Timestamp(ts);
        let encoded = datum.encode(Format::Binary).unwrap();

        let decoded = Timestamp::decode(&encoded, Format::Binary).unwrap();
        assert_eq!(decoded.year, ts.year);
        assert_eq!(decoded.month, ts.month);
        assert_eq!(decoded.day, ts.day);
        assert_eq!(decoded.hour, ts.hour);
        assert_eq!(decoded.minute, ts.minute);
        assert_eq!(decoded.second, ts.second);
        assert_eq!(decoded.micros, ts.micros);
    }

    #[test]
    fn test_timestamp_infinity_text_roundtrip() {
        for (text, timestamp) in [
            (b"infinity".as_slice(), Timestamp::infinity()),
            (b"-infinity".as_slice(), Timestamp::neg_infinity()),
        ] {
            assert_eq!(
                Timestamp::decode(text, Format::Text).expect("valid PostgreSQL timestamp"),
                timestamp
            );
            assert_eq!(timestamp.encode(Format::Text).expect("text encoding"), text);
            let binary = timestamp.encode(Format::Binary).expect("binary encoding");
            assert_eq!(
                Timestamp::decode(&binary, Format::Binary).expect("binary decoding"),
                timestamp
            );
        }
    }

    #[test]
    fn test_timestamp_infinity_total_order() {
        use std::cmp::Ordering;

        let values = [
            Timestamp::neg_infinity(),
            Timestamp::from_pg_epoch_micros(0).expect("PostgreSQL epoch"),
            Timestamp::infinity(),
        ];
        for (left_index, left) in values.iter().enumerate() {
            for (right_index, right) in values.iter().enumerate() {
                assert_eq!(left.cmp(right), left_index.cmp(&right_index));
                assert_eq!(left.cmp(right) == Ordering::Equal, left == right);
            }
        }
    }
}
