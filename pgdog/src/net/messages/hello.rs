//! Startup, SSLRequest messages.

use crate::net::{
    Error, c_string,
    messages::{BackendKeyData, ProtocolVersion},
};
use crate::parameters::{ParameterValue, Parameters};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};
use tracing::debug;

use std::{marker::Unpin, ops::Deref};

use super::{super::Parameter, FromBytes, Payload, Protocol, ToBytes};

/// Maximum startup packet payload size, matching PostgreSQL.
const STARTUP_SIZE_LIMIT: i32 = 10_000 + 4; // +4 matches Postgres' implementation, excluding itself.

/// Minimum total startup packet size: 4-byte length prefix plus at least
/// a 4-byte protocol version or request code.
const STARTUP_MIN_PACKET_LEN: i32 = 8;

/// First message a client sends to the server
/// and a server expects from a client.
///
/// See: <https://www.postgresql.org/docs/current/protocol-message-formats.html>
#[derive(Debug, PartialEq)]
pub(crate) enum Startup {
    /// SSLRequest (F)
    Ssl,
    /// GSSENCRequest (F)
    GssEnc,
    /// StartupMessage (F)
    Startup {
        version: ProtocolVersion,
        params: Parameters,
        unrecognized_options: Vec<String>,
    },
    /// CancelRequet (F)
    Cancel { id: BackendKeyData },
}

impl Startup {
    /// Read Startup message from a stream.
    pub(crate) async fn from_stream(stream: &mut (impl AsyncRead + Unpin)) -> Result<Self, Error> {
        let len = stream.read_i32().await?;

        if !(STARTUP_MIN_PACKET_LEN..=STARTUP_SIZE_LIMIT + 4).contains(&len) {
            return Err(Error::InvalidStartupLength(len));
        }

        let code = stream.read_i32().await?;

        debug!("📡 => {}", code);

        match code {
            // SSLRequest (F)
            80877103 => Ok(Startup::Ssl),
            // GSSENCRequest (F)
            80877104 => Ok(Startup::GssEnc),
            // CancelRequest (F)
            80877102 => {
                let pid = stream.read_i32().await?;
                // CancelRequest secrets became variable-length in protocol 3.2.
                let secret_len = usize::try_from(len)
                    .ok()
                    .and_then(|len| len.checked_sub(12))
                    .ok_or_else(|| Error::UnexpectedPayload)?;
                let mut secret = vec![0_u8; secret_len];
                stream.read_exact(&mut secret).await?;

                Ok(Startup::Cancel {
                    id: BackendKeyData {
                        pid,
                        secret: crate::net::messages::backend_key::SecretKey::from_slice(&secret)?,
                    },
                })
            }
            // StartupMessage (F)
            code => {
                let version = ProtocolVersion::from_i32(code)
                    .ok_or_else(|| Error::UnsupportedStartup(code))?;
                if version.major() != 3 {
                    return Err(Error::UnsupportedStartup(code));
                }

                let mut startup = vec![];
                let mut unrecognized_options = vec![];
                loop {
                    let name = c_string(stream).await?;

                    if name.is_empty() {
                        break;
                    }

                    let value = c_string(stream).await?;

                    if name.starts_with("_pq_.") {
                        // Reserved protocol options are reported back via
                        // NegotiateProtocolVersion rather than treated as
                        // normal startup parameters.
                        unrecognized_options.push(name);
                    } else if name == "search_path" {
                        let value = search_path(&value);
                        startup.push((name, value));
                    } else if name == "options" {
                        for (name, value) in parse_options(&value) {
                            if !name.is_empty() && !value.is_empty() {
                                let value = if name == "search_path" {
                                    search_path(&value)
                                } else {
                                    ParameterValue::from(value)
                                };
                                startup.push((name, value));
                            }
                        }
                    } else {
                        startup.push((name, value.into()));
                    }
                }

                let params = Parameters::new(startup);

                Ok(Startup::Startup {
                    version,
                    params,
                    unrecognized_options,
                })
            }
        }
    }

    /// Create new startup message from config.
    pub(crate) fn new(user: &str, database: &str, params: Vec<Parameter>) -> Self {
        Self::new_with_protocol_version(ProtocolVersion::V3_0, user, database, params)
    }

    /// Create new startup message with a specific protocol version.
    pub(crate) fn new_with_protocol_version(
        version: ProtocolVersion,
        user: &str,
        database: &str,
        mut params: Vec<Parameter>,
    ) -> Self {
        params.extend(vec![
            Parameter {
                name: "user".into(),
                value: user.into(),
            },
            Parameter {
                name: "database".into(),
                value: database.into(),
            },
        ]);
        Self::Startup {
            version,
            params: params.into(),
            unrecognized_options: vec![],
        }
    }

    /// Create new startup TLS request.
    pub(crate) fn tls() -> Self {
        Self::Ssl
    }
}

impl super::ToBytes for Startup {
    fn to_bytes(&self) -> bytes::Bytes {
        match self {
            Startup::Ssl => {
                let mut buf = BytesMut::new();

                buf.put_i32(8);
                buf.put_i32(80877103);

                buf.freeze()
            }

            Startup::GssEnc => {
                let mut buf = BytesMut::new();

                buf.put_i32(8);
                buf.put_i32(80877104);

                buf.freeze()
            }

            Startup::Cancel { id } => {
                let mut payload = Payload::new();

                payload.put_i32(80877102);
                payload.put_i32(id.pid);
                payload.put_slice(id.secret.as_slice());

                payload.freeze()
            }

            Startup::Startup {
                version,
                params,
                unrecognized_options: _,
            } => {
                let mut params_buf = BytesMut::new();

                for (name, value) in params.deref() {
                    if let ParameterValue::String(value) = value {
                        params_buf.put_slice(name.as_str().as_bytes());
                        params_buf.put_u8(0);

                        params_buf.put(value.as_bytes());
                        params_buf.put_u8(0);
                    }
                }

                let mut payload = Payload::new();

                payload.put_i32(version.as_i32());
                payload.put(params_buf);
                payload.put_u8(0); // Terminating null character.

                payload.freeze()
            }
        }
    }
}

/// Reply to a SSLRequest (F) message.
#[derive(Debug, PartialEq)]
pub(crate) enum SslReply {
    Yes,
    No,
}

impl ToBytes for SslReply {
    fn to_bytes(&self) -> bytes::Bytes {
        match self {
            SslReply::Yes => Bytes::from("S"),
            SslReply::No => Bytes::from("N"),
        }
    }
}

impl std::fmt::Display for SslReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Yes => "S",
                Self::No => "N",
            }
        )
    }
}

impl Protocol for SslReply {
    fn code(&self) -> char {
        match self {
            SslReply::Yes => 'S',
            SslReply::No => 'N',
        }
    }
}

impl FromBytes for SslReply {
    fn from_bytes(mut bytes: Bytes) -> Result<Self, Error> {
        let answer = bytes.get_u8() as char;
        match answer {
            'S' => Ok(SslReply::Yes),
            'N' => Ok(SslReply::No),
            answer => Err(Error::UnexpectedSslReply(answer)),
        }
    }
}

fn search_path(value: &str) -> ParameterValue {
    let value = value
        .split(",")
        .map(|value| value.to_string())
        .collect::<Vec<_>>();
    ParameterValue::Tuple(value)
}

fn parse_options(options: &str) -> Vec<(String, String)> {
    let mut tokens = vec![];
    let mut current = String::new();
    let mut chars = options.chars();

    // treat the whitespaces with \\ like non-split whitespace
    while let Some(c) = chars.next() {
        match c {
            '\\' => current.extend(chars.next()),
            c if c.is_whitespace() => tokens.push(std::mem::take(&mut current)),
            c => current.push(c),
        }
    }
    tokens.push(current);

    let mut params = vec![];
    let mut tokens = tokens.into_iter().filter(|token| !token.is_empty());

    while let Some(token) = tokens.next() {
        let setting = if let Some(setting) = token.strip_prefix("--") {
            Some(setting.to_string())
        } else if let Some(setting) = token.strip_prefix("-c") {
            if setting.is_empty() {
                tokens.next()
            } else {
                Some(setting.to_string())
            }
        } else {
            None
        };

        if let Some((name, value)) = setting.as_deref().and_then(|s| s.split_once('=')) {
            params.push((name.to_string(), value.to_string()));
        }
    }

    params
}

#[cfg(test)]
mod test {
    impl Startup {
        fn gss_enc() -> Self {
            Self::GssEnc
        }
    }

    use crate::net::FrontendPid;
    use crate::net::messages::{BackendKeyData, ProtocolVersion, ToBytes};

    use super::*;
    use bytes::{Buf, BufMut, BytesMut};
    use tokio::io::AsyncWriteExt;

    #[test]
    fn test_ssl() {
        let ssl = Startup::Ssl;
        let mut bytes = ssl.to_bytes();

        assert_eq!(bytes.get_i32(), 8); // len
        assert_eq!(bytes.get_i32(), 80877103); // request code
    }

    #[test]
    fn test_gssenc() {
        let gss = Startup::gss_enc();
        let mut bytes = gss.to_bytes();

        assert_eq!(bytes.get_i32(), 8); // len
        assert_eq!(bytes.get_i32(), 80877104); // request code
    }

    #[tokio::test]
    async fn test_startup() {
        let startup = Startup::Startup {
            version: ProtocolVersion::V3_0,
            params: vec![
                Parameter {
                    name: "user".into(),
                    value: "postgres".into(),
                },
                Parameter {
                    name: "database".into(),
                    value: "postgres".into(),
                },
            ]
            .into(),
            unrecognized_options: vec![],
        };

        let bytes = startup.to_bytes();

        assert_eq!(bytes.clone().get_i32(), 41);
    }

    #[tokio::test]
    async fn test_read_gssenc_request() {
        let (mut write, mut read) = tokio::io::duplex(64);
        tokio::spawn(async move {
            let mut buf = BytesMut::new();
            buf.put_i32(8);
            buf.put_i32(80877104);
            write.write_all(&buf).await.unwrap();
        });

        let startup = Startup::from_stream(&mut read).await.unwrap();
        assert!(matches!(startup, Startup::GssEnc));
    }

    #[tokio::test]
    async fn test_read_startup_protocol_3_2() {
        let (mut write, mut read) = tokio::io::duplex(128);
        tokio::spawn(async move {
            let startup = Startup::new_with_protocol_version(
                ProtocolVersion::V3_2,
                "postgres",
                "postgres",
                vec![],
            );
            write.write_all(&startup.to_bytes()).await.unwrap();
        });

        let startup = Startup::from_stream(&mut read).await.unwrap();
        assert!(matches!(
            startup,
            Startup::Startup {
                version: ProtocolVersion::V3_2,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn test_read_startup_collects_unrecognized_protocol_options() {
        let (mut write, mut read) = tokio::io::duplex(128);
        tokio::spawn(async move {
            let mut payload = BytesMut::new();
            payload.put_i32(ProtocolVersion::V3_2.as_i32());
            payload.put_slice(b"user\0postgres\0");
            payload.put_slice(b"_pq_.command_tag\0v2\0");
            payload.put_u8(0);

            let mut bytes = BytesMut::new();
            bytes.put_i32(payload.len() as i32 + 4);
            bytes.put(payload);
            write.write_all(&bytes).await.unwrap();
        });

        let startup = Startup::from_stream(&mut read).await.unwrap();
        let Startup::Startup {
            version,
            params,
            unrecognized_options,
        } = startup
        else {
            panic!("expected startup message");
        };

        assert_eq!(version, ProtocolVersion::V3_2);
        assert_eq!(
            params.get("user").and_then(|v| v.as_str()),
            Some("postgres")
        );
        assert_eq!(unrecognized_options, vec!["_pq_.command_tag"]);
    }

    async fn startup_with_options(options: &str) -> Startup {
        let (mut write, mut read) = tokio::io::duplex(128);
        let options = options.to_string();
        tokio::spawn(async move {
            let mut payload = BytesMut::new();
            payload.put_i32(ProtocolVersion::V3_0.as_i32());
            payload.put_slice(b"user\0postgres\0");
            payload.put_slice(b"database\0postgres\0");
            payload.put_slice(b"options\0");
            payload.put_slice(options.as_bytes());
            payload.put_u8(0);
            payload.put_u8(0);

            let mut bytes = BytesMut::new();
            bytes.put_i32(payload.len() as i32 + 4);
            bytes.put(payload);
            write.write_all(&bytes).await.unwrap();
        });
        Startup::from_stream(&mut read).await.unwrap()
    }

    #[tokio::test]
    async fn test_options_space_encoded() {
        // options=-c pgdog.role=replica  (space decoded from %20 by libpq)
        let startup = startup_with_options("-c pgdog.role=replica").await;
        let Startup::Startup { params, .. } = startup else {
            panic!("expected startup message");
        };
        assert_eq!(
            params.get("pgdog.role").and_then(|v| v.as_str()),
            Some("replica")
        );
    }

    #[tokio::test]
    async fn test_options_long_form() {
        let startup =
            startup_with_options("--pgdog.sharding_key=YWJj== --application_name=app=web").await;
        let Startup::Startup { params, .. } = startup else {
            panic!("expected startup message");
        };
        assert_eq!(
            params.get("pgdog.sharding_key").and_then(|v| v.as_str()),
            Some("YWJj==")
        );
        assert_eq!(
            params.get("application_name").and_then(|v| v.as_str()),
            Some("app=web")
        );
    }

    #[test]
    fn test_parse_options() {
        let parsed = parse_options(
            "-c pgdog.sharding_key=270b77fd-c30e-4c1a-9cfe-0d1d2c3b4a5f -capplication_name=my-client --a=b=c -c x=1+2 -c y=two\\ words -c z=a\\\\ -c w=b",
        );
        let expected: Vec<(String, String)> = [
            ("pgdog.sharding_key", "270b77fd-c30e-4c1a-9cfe-0d1d2c3b4a5f"),
            ("application_name", "my-client"),
            ("a", "b=c"),
            ("x", "1+2"),
            ("y", "two words"),
            ("z", "a\\"),
            ("w", "b"),
        ]
        .into_iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
        assert_eq!(parsed, expected);
    }

    #[tokio::test]
    async fn test_startup_packet_size_limit() {
        let (mut write, mut read) = tokio::io::duplex(64);
        tokio::spawn(async move {
            let mut buf = BytesMut::new();
            // One byte over the maximum total packet length (payload limit + 4-byte prefix).
            buf.put_i32(STARTUP_SIZE_LIMIT + 4 + 1);
            buf.put_i32(ProtocolVersion::V3_0.as_i32());
            write.write_all(&buf).await.unwrap();
        });

        let result = Startup::from_stream(&mut read).await;
        assert!(matches!(result, Err(Error::InvalidStartupLength(_))));
    }

    #[tokio::test]
    async fn test_cancel_roundtrip_extended_secret() {
        let cancel = Startup::Cancel {
            id: BackendKeyData::new_frontend(ProtocolVersion::V3_2, FrontendPid::new()),
        };
        let bytes = cancel.to_bytes();

        let (mut write, mut read) = tokio::io::duplex(512);
        tokio::spawn(async move {
            write.write_all(&bytes).await.unwrap();
        });

        let roundtrip = Startup::from_stream(&mut read).await.unwrap();
        assert_eq!(roundtrip, cancel);
    }
}
