pub(crate) mod decoder;
pub(crate) mod discovery;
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

    #[test]
    fn test_c_string_buf_len() {
        let buf = Bytes::from("hello\0test");
        let len = c_string_buf_len(&buf);

        assert_eq!(len, buf.len() - 4);
    }
}
