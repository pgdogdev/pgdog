//! Frontend errors.

use std::array::TryFromSliceError;

use thiserror::Error;
use tokio_rustls::rustls;

#[derive(Debug, Error)]
pub(crate) enum Error {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("connection closed by peer")]
    UnexpectedEof,

    #[error("unsupported startup request: {0}")]
    UnsupportedStartup(i32),

    #[error("unexpected TLS request")]
    UnexpectedTlsRequest,

    #[error("unexpected message, expected {0} got {1}")]
    UnexpectedMessage(char, char),

    #[error("unexpected payload")]
    UnexpectedPayload,

    #[error("unexpected replication meta message: {0}")]
    UnexpectedReplicationMetaMessage(char),

    #[error("unsupported authentication: {0}")]
    UnsupportedAuthentication(i32),

    #[error("unexpected ssl request reply: {0}")]
    UnexpectedSslReply(char),

    #[error("{0}")]
    TlsCertificate(#[from] rustls::pki_types::pem::Error),

    #[error("{0}")]
    Rustls(#[from] rustls::Error),

    #[error("\"{0}\" parameter is missing")]
    MissingParameter(String),

    #[error("unknown tuple data identifier: {0}")]
    UnknownTupleDataIdentifier(char),

    #[error("unknown transaction state identifier: {0}")]
    UnknownTransactionStateIdentifier(char),

    #[error("not text encoding")]
    NotTextEncoding,

    #[error("not utf-8")]
    Utf8(#[from] std::str::Utf8Error),

    #[error("not an integer")]
    NotInteger(#[from] std::num::ParseIntError),

    #[error("not a float")]
    NotFloat(#[from] std::num::ParseFloatError),

    #[error("not a uuid")]
    NotUuid(#[from] uuid::Error),

    #[error("wrong size slice")]
    WrongSizeSlice(#[from] TryFromSliceError),

    #[error("{0}")]
    TypeError(#[from] pgdog_postgres_types::Error),

    /// Internal invariant violated or API misused — not a network error.
    /// Carry enough context to identify the violation without a debugger.
    #[error("invariant violation: {0}")]
    InvariantViolation(String),

    /// Column that is assumed to exist was not present. This indicates a
    /// bug in PgDog, such as a helper column not being inserted.
    #[error(
        "missing column at index {0} that was assumed to be present (this indicates a bug in pgdog, please open an issue with details about your query)"
    )]
    RequiredColumnMissing(usize),

    #[error("message size {size} bytes exceeds query_size_limit of {limit} bytes")]
    QueryTooLarge { size: usize, limit: usize },

    /// The length field counts itself, so it can never be below 4. A message
    /// declaring less than that can't be framed, and the peer is out of sync.
    #[error("malformed message: declared length {0} is below the minimum of 4 bytes")]
    MalformedMessageLength(i32),

    #[error("invalid length of startup packet: {0} bytes")]
    InvalidStartupLength(i32),

    #[error("protocol message with size {size} bytes exceeds maximum {limit} bytes")]
    MessageTooLarge { size: usize, limit: usize },
}

impl Error {
    /// If this error corresponds to a fatal client-facing condition, return the
    /// `ErrorResponse` to send before disconnecting. Returns `None` for errors
    /// that are not surfaced to the client.
    pub(crate) fn as_fatal_error_response(&self) -> Option<super::messages::ErrorResponse> {
        match self {
            Self::QueryTooLarge { size, limit } => Some(
                super::messages::ErrorResponse::query_too_large(*size, *limit),
            ),
            Self::MalformedMessageLength(len) => Some(
                super::messages::ErrorResponse::protocol_violation(&format!(
                    "declared message length {} is below the minimum of 4 bytes",
                    len
                )),
            ),
            _ => None,
        }
    }

    /// Transient network fault worth retrying.
    pub(crate) fn is_retryable(&self) -> bool {
        matches!(self, Self::Io(_) | Self::UnexpectedEof)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable() {
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        assert!(Error::Io(io).is_retryable());
        assert!(Error::UnexpectedEof.is_retryable());
    }

    #[test]
    fn not_retryable() {
        // TLS and protocol errors are permanent.
        assert!(!Error::UnexpectedMessage('Z', 'Q').is_retryable());
        assert!(!Error::NotTextEncoding.is_retryable());
        assert!(!Error::UnexpectedPayload.is_retryable());
    }

    #[test]
    fn malformed_message_length_is_permanent() {
        // Re-reading a peer that framed a message wrongly just re-reads the
        // same bytes, so this must not be treated as a transient fault.
        let err = Error::MalformedMessageLength(-1);
        assert!(!err.is_retryable());

        // The client gets told why before it is disconnected.
        let response = err.as_fatal_error_response().unwrap();
        assert_eq!(response.code, "08P01");
    }
}
