pub(crate) mod decoder;
pub(crate) mod ee;
pub(crate) mod error;
pub(crate) mod messages;
pub(crate) mod parameter;
pub(crate) mod protocol_message;
pub(crate) mod stream;
pub(crate) mod tls;
pub(crate) mod tweaks;

pub(crate) use crate::parameters::Parameters;
use bytes::{Buf, Bytes};
pub(crate) use decoder::Decoder;
#[allow(unused_imports)]
pub(crate) use ee::*;
pub(crate) use error::Error;
pub(crate) use messages::*;
pub(crate) use parameter::Parameter;
pub(crate) use protocol_message::ProtocolMessage;
pub(crate) use stream::{Liveness, Stream};
pub(crate) use tweaks::tweak;

use std::{io::Cursor, marker::Unpin};
use tokio::io::{AsyncRead, AsyncReadExt};

static MAX_C_STRING_LEN: usize = 4096;

/// Read a C-style String from the stream.
///
/// The string will be NULL-terminated. If not, this function
/// will read up to `MAX_C_STRING_LEN` bytes.
///
/// UTF-8 encoding is expected and no other encoding is supported.
pub(crate) async fn c_string(stream: &mut (impl AsyncRead + Unpin)) -> Result<String, Error> {
    let mut raw_bytes = Vec::new();

    while raw_bytes.len() < MAX_C_STRING_LEN {
        match stream.read_u8().await {
            Ok(0) | Err(_) => break,
            Ok(b) => raw_bytes.push(b),
        }
    }

    Ok(String::from_utf8_lossy(&raw_bytes).into_owned())
}

/// Read a C-Style String from the buffer.
///
/// See [`c_string`] for how this works.
pub(crate) fn c_string_buf(buf: &mut Bytes) -> String {
    let null_terminator = buf.iter().position(|&b| b == 0);
    let raw_bytes = buf.split_to(null_terminator.unwrap_or(buf.len()));
    // Consume the null terminator if present.
    if null_terminator.is_some() {
        buf.advance(1);
    }

    String::from_utf8_lossy(&raw_bytes).into_owned()
}

/// Get the length of a C-String including terminating NULL.
pub(crate) fn c_string_buf_len(buf: &[u8]) -> usize {
    let mut cursor = Cursor::new(buf);
    let mut len = 0;

    while cursor.has_remaining() {
        let c = cursor.get_u8();
        len += 1;

        if c == 0 {
            break;
        }
    }

    len
}

#[cfg(test)]
mod test {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn test_c_string_buf() {
        let mut buf = Bytes::from("hello\0world\0");
        assert_eq!(c_string_buf(&mut buf), "hello");
        assert_eq!(c_string_buf(&mut buf), "world");
        assert_eq!(c_string_buf(&mut buf), "");
    }

    // Just a helper to be able to call `c_string`, as it reads from a stream.
    fn c_string_sync(mut input: &[u8]) -> (String, Vec<u8>) {
        let decoded = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(c_string(&mut input))
            .unwrap();
        (decoded, input.to_vec())
    }

    #[hegel::test]
    fn utf8_c_strings_are_decoded_correctly(tc: hegel::TestCase) {
        // Generate arbitrary UTF-8 string without NULL terminators, as our
        // decoding only reads up to them. Also keep them smaller than our
        // max length cutoff.
        let text: String = tc.draw(
            hegel::generators::text()
                .exclude_characters("\0")
                .max_size(1000),
        );
        let encoded = [text.as_bytes(), b"\0tail"].concat();

        let mut buf = Bytes::from(encoded.clone());
        assert_eq!(c_string_buf(&mut buf), text);
        assert_eq!(&buf[..], b"tail");

        assert_eq!(c_string_sync(&encoded), (text, b"tail".to_vec()));
    }

    #[test]
    fn test_c_string_buf_len() {
        let buf = Bytes::from("hello\0test");
        let len = c_string_buf_len(&buf);

        assert_eq!(len, buf.len() - 4);
    }
}
