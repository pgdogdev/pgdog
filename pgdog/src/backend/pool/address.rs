//! Server address.
use std::net::{SocketAddr, ToSocketAddrs};

use pgdog_config::Role;
use pgdog_config::users::PasswordKind;
use pgdog_util::SharedStr;
use serde::{Deserialize, Serialize};
use url::Url;

use super::{Password, password::PasswordSource};
use crate::backend::Error;
use crate::backend::auth::{azure_workload_identity, gcp_iam, rds_iam, vault};
use crate::backend::pool::dns_cache::DnsCache;
use crate::backend::pool::token_cache::TokenCache;
use crate::config::{Database, ServerAuth, ServerTls, User, config};

/// Server address.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default, Eq, Hash)]
pub(crate) struct Address {
    /// Name of the database in pgdog.toml.
    pub(crate) name: SharedStr,
    /// Server host.
    pub(crate) host: SharedStr,
    /// Server port.
    pub(crate) port: u16,
    /// PostgreSQL database name.
    pub(crate) postgres_database_name: String,
    /// Username.
    pub(crate) user: String,
    /// Password.
    pub(crate) passwords: Vec<Password>,
    /// Server auth mode for backend connections.
    #[serde(default)]
    pub(crate) server_auth: ServerAuth,
    /// Optional IAM region override.
    pub(crate) server_iam_region: Option<String>,
    /// Optional IAM role ARN to assume before minting the RDS IAM token, for
    /// cross-account RDS IAM.
    pub(crate) server_iam_assume_role: Option<String>,
    /// Vault path to fetch dynamic credentials from.
    #[serde(default)]
    pub(crate) vault_path: Option<String>,
    /// Percentage of the Vault lease after which credentials are refreshed.
    #[serde(default)]
    pub(crate) vault_refresh_percent: Option<u8>,
    /// Database number (in the config).
    pub(crate) database_number: usize,
    /// Role given to the database at configuration time.
    /// For automatic roles, this can change at runtime.
    pub(crate) configured_role: Role,
    /// TLS overrides for connections to this server. Unset fields fall
    /// back to the `[general]` settings.
    #[serde(default)]
    pub(crate) tls: ServerTls,
    /// Labels.
    pub(crate) labels: Vec<String>,
    /// Labels are required for this host to be included in the load balancer
    /// target list.
    pub(crate) label_required: bool,
}

impl Address {
    /// Create new address from config values.
    pub(crate) fn new(database: &Database, user: &User, database_number: usize) -> Self {
        let server_auth = user.server_auth;

        Address {
            name: database.name.as_str().into(),
            host: database.host.as_str().into(),
            port: database.port,
            postgres_database_name: if let Some(database_name) = database.database_name.clone() {
                database_name
            } else {
                database.name.clone()
            },
            user: if let Some(user) = database.user.clone() {
                user
            } else if let Some(user) = user.server_user.clone() {
                user
            } else {
                user.name.clone()
            },
            passwords: if server_auth.is_external_identity() {
                vec![]
            } else if let Some(password) = database.password.clone() {
                vec![password.into()]
            } else if let Some(password) = user.server_password.clone() {
                vec![password.into()]
            } else {
                user.passwords()
                    .into_iter()
                    .filter(|p| matches!(p, PasswordKind::Plain(_)))
                    .map(|p| p.to_string().into())
                    .collect()
            },
            server_auth,
            server_iam_region: user.server_iam_region.clone(),
            server_iam_assume_role: user.server_iam_assume_role.clone(),
            vault_path: user.server_vault_path.clone(),
            vault_refresh_percent: user.vault_refresh_percent,
            database_number,
            configured_role: database.role,
            tls: database.tls.clone(),
            labels: database.labels.clone(),
            label_required: database.label_required,
        }
    }

    /// Get address passwords, in valid order.
    ///
    /// For external identity providers the token is served from the global
    /// [`TokenCache`], which is kept warm by the pool monitor. This call
    /// only blocks on the very first connection before the monitor has had
    /// a chance to prime the cache.
    pub(crate) async fn auth_secrets(&self) -> Result<Vec<Password>, Error> {
        Ok(self.auth_credentials().await?.1)
    }

    /// Get the username and passwords to log into the server with.
    ///
    /// The username is the configured one, except for `vault_dynamic` pools
    /// where the database secrets engine generates it together with the
    /// password.
    pub(crate) async fn auth_credentials(&self) -> Result<(String, Vec<Password>), Error> {
        let mut user = self.user.clone();

        let mut secrets = match self.server_auth {
            ServerAuth::Password => self.passwords.clone(),

            ServerAuth::RdsIam => {
                let token = TokenCache::global()
                    .get_or_fetch(self, rds_iam::token)
                    .await?;
                vec![Password::new(&token, PasswordSource::RdsIam)]
            }

            ServerAuth::AzureWorkloadIdentity => {
                let token = TokenCache::global()
                    .get_or_fetch(self, azure_workload_identity::token)
                    .await?;
                vec![Password::new(&token, PasswordSource::AzureIdentity)]
            }

            ServerAuth::GcpIam => {
                let token = TokenCache::global()
                    .get_or_fetch(self, gcp_iam::token)
                    .await?;
                vec![Password::new(&token, PasswordSource::GcpIam)]
            }

            ServerAuth::VaultDynamic => {
                let credentials = TokenCache::global()
                    .credentials_or_fetch(self, vault::credentials)
                    .await?;
                if let Some(username) = credentials.username {
                    user = username;
                }
                vec![Password::new(&credentials.secret, PasswordSource::Vault)]
            }

            ServerAuth::VaultStatic => {
                let password = TokenCache::global()
                    .get_or_fetch_with_refresh(self, vault::static_backend_credentials)
                    .await?;
                vec![Password::new(&password, PasswordSource::Vault)]
            }
        };

        // Give the valid password first.
        secrets.sort_by_cached_key(|p| !p.is_valid());

        Ok((user, secrets))
    }

    /// Get the _actual_ IP address behind this host. Uses DNS resolution
    /// powered by the cache, if configured, and can even bypass DNS TTL.
    ///
    /// You should use this address to connect to the database.
    ///
    pub(crate) async fn addr(&self) -> Result<SocketAddr, Error> {
        let dns_cache_override_enabled = config().config.general.dns_ttl().is_some();

        if dns_cache_override_enabled {
            let ip = DnsCache::global().resolve(&self.host).await?;
            return Ok(SocketAddr::new(ip, self.port));
        }

        let addr_str = format!("{}:{}", self.host, self.port);
        let mut socket_addrs = addr_str.to_socket_addrs()?;

        socket_addrs
            .next()
            .ok_or_else(|| Error::DnsResolutionFailed(self.host.to_string()))
    }

    /// A replacement for [`PartialEq`] which accounts for
    /// differences that do not require us to close connections to Postgres
    /// when reloading the config.
    pub(crate) fn compatible(&self, other: &Self) -> bool {
        if self != other {
            // Requires an allocation, which isn't very efficient
            // but this is an "edge case": how often are you changing passwords anyway?
            let mut other = other.clone();

            // The database number will change if we remove a replica.
            other.database_number = self.database_number;
            other.passwords = self.passwords.clone();
            other.labels = self.labels.clone(); // A change in labels doesn't require a reconnect.
            self == &other
        } else {
            true
        }
    }

    /// Create an instance of the same address, but swap the password
    /// and authentication mechanism so the server is forced to use this password
    /// no matter what `server_auth` is configured.
    ///
    /// This is used for validating RDS IAM tokens we receive from clients.
    pub(super) fn into_client_token(self, token: &str) -> Self {
        Self {
            passwords: vec![Password::new(token, PasswordSource::ClientToken)],
            server_auth: ServerAuth::Password,
            ..self
        }
    }

    /// Test convention: `new_test()` represents a primary. Tests that need
    /// a replica do `Address { configured_role: Role::Replica, ..new_test() }`.
    #[cfg(test)]
    pub(crate) fn new_test() -> Self {
        Self {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 5432,
            user: "pgdog".into(),
            passwords: vec!["pgdog".into()],
            postgres_database_name: "pgdog".into(),
            server_auth: ServerAuth::Password,
            server_iam_region: None,
            server_iam_assume_role: None,
            vault_path: None,
            vault_refresh_percent: None,
            database_number: 0,
            configured_role: Role::Primary,
            tls: ServerTls::default(),
            labels: vec![],
            label_required: false,
        }
    }
}

impl std::fmt::Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}@{}:{}/{}",
            self.user, self.host, self.port, self.postgres_database_name
        )
    }
}

impl TryFrom<Url> for Address {
    type Error = ();

    fn try_from(value: Url) -> Result<Self, Self::Error> {
        #[allow(clippy::unnecessary_lazy_evaluations)]
        let host = value.host().ok_or_else(|| ())?.to_string().into();
        let port = value.port().unwrap_or(5432);
        let user = value.username().to_string();
        #[allow(clippy::unnecessary_lazy_evaluations)]
        let password = value.password().ok_or_else(|| ())?.to_string();
        let database_name = value.path().replace("/", "").to_string();

        // A URL says nothing about role; fall through to `Role::Auto`
        // via the derived `Default`. The PROBE command (the only caller)
        // never reads `configured_role` anyway.
        Ok(Self {
            host,
            port,
            passwords: vec![password.into()],
            user,
            postgres_database_name: database_name,
            server_auth: ServerAuth::Password,
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod test {
    use std::time::{Duration, Instant, SystemTime};

    use crate::config;
    use crate::config::TlsVerifyMode;

    use super::*;

    // ── Address::new ─────────────────────────────────────────────────────────

    #[test]
    fn test_defaults() {
        let mut database = Database {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 6432,
            ..Default::default()
        };

        let user = User {
            name: "pgdog".into(),
            password: Some("hunter2".into()),
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);

        assert_eq!(address.host, "127.0.0.1");
        assert_eq!(address.port, 6432);
        assert_eq!(address.postgres_database_name, "pgdog");
        assert_eq!(address.user, "pgdog");
        assert_eq!(address.passwords.first().unwrap(), "hunter2");

        database.database_name = Some("not_pgdog".into());
        database.password = Some("hunter3".into());
        database.user = Some("alice".into());

        let address = Address::new(&database, &user, 0);

        assert_eq!(address.postgres_database_name, "not_pgdog");
        assert_eq!(address.user, "alice");
        assert_eq!(address.passwords.first().unwrap(), "hunter3");
    }

    #[test]
    fn test_tls_overrides_from_config() {
        let database = Database {
            name: "pgdog".into(),
            host: "replica.internal".into(),
            tls: ServerTls {
                tls_verify: Some(TlsVerifyMode::VerifyCa),
                tls_server_ca_certificate: Some("/certs/replica-ca.pem".into()),
                tls_server_certificate: Some("/certs/replica-client.pem".into()),
                tls_server_private_key: Some("/certs/replica-client.key".into()),
            },
            ..Default::default()
        };

        let user = User {
            name: "pgdog".into(),
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);
        assert_eq!(address.tls, database.tls);

        // TLS overrides are part of pool identity: changing them must
        // recreate server connections on config reload.
        let mut rotated = address.clone();
        rotated.tls.tls_server_certificate = Some("/certs/other-client.pem".into());
        assert!(!address.compatible(&rotated));
    }

    #[test]
    fn test_rds_iam_does_not_use_static_password() {
        let database = Database {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 6432,
            password: Some("db-level-pass".into()),
            ..Default::default()
        };

        let user = User {
            name: "pgdog".into(),
            password: Some("user-pass".into()),
            server_password: Some("server-pass".into()),
            server_auth: ServerAuth::RdsIam,
            server_iam_region: Some("us-east-1".into()),
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);
        assert!(
            address.passwords.is_empty(),
            "RDS IAM addresses must not carry static passwords"
        );
        assert_eq!(address.server_auth, ServerAuth::RdsIam);
        assert_eq!(address.server_iam_region.as_deref(), Some("us-east-1"));
    }

    #[test]
    fn test_azure_workload_identity_does_not_use_static_password() {
        let database = Database {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 6432,
            password: Some("db-level-pass".into()),
            ..Default::default()
        };

        let user = User {
            name: "pgdog".into(),
            password: Some("user-pass".into()),
            server_password: Some("server-pass".into()),
            server_auth: ServerAuth::AzureWorkloadIdentity,
            server_iam_region: None,
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);
        assert!(
            address.passwords.is_empty(),
            "Azure Workload Identity addresses must not carry static passwords"
        );
        assert_eq!(address.server_auth, ServerAuth::AzureWorkloadIdentity);
    }

    #[test]
    fn test_gcp_iam_does_not_use_static_password() {
        let database = Database {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 6432,
            password: Some("db-level-pass".into()),
            ..Default::default()
        };

        let user = User {
            name: "pgdog".into(),
            password: Some("user-pass".into()),
            server_password: Some("server-pass".into()),
            server_auth: ServerAuth::GcpIam,
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);
        assert!(
            address.passwords.is_empty(),
            "GCP IAM addresses must not carry static passwords"
        );
        assert_eq!(address.server_auth, ServerAuth::GcpIam);
    }

    // ── TryFrom<Url> ─────────────────────────────────────────────────────────

    #[test]
    fn test_addr_from_url() {
        let addr =
            Address::try_from(Url::parse("postgres://user:password@127.0.0.1:6432/pgdb").unwrap())
                .unwrap();
        assert_eq!(addr.host, "127.0.0.1");
        assert_eq!(addr.port, 6432);
        assert_eq!(addr.postgres_database_name, "pgdb");
        assert_eq!(addr.user, "user");
        assert_eq!(addr.passwords.first().unwrap(), "password");
        assert_eq!(addr.server_auth, ServerAuth::Password);
        assert!(addr.server_iam_region.is_none());
    }

    #[test]
    fn test_compatible_ignores_password_changes() {
        let address = Address::new_test();
        let mut rotated = address.clone();
        rotated.passwords = vec!["rotated".into()];

        assert!(address.compatible(&rotated));
    }

    #[test]
    fn test_compatible_rejects_other_field_changes() {
        let address = Address::new_test();
        let mut moved = address.clone();
        moved.port += 1;

        assert!(!address.compatible(&moved));
    }

    // ── auth_secrets: password mode ──────────────────────────────────────────

    #[tokio::test]
    async fn test_auth_secret_password_mode() {
        let addr = Address::new_test();
        assert_eq!(addr.auth_secrets().await.unwrap().first().unwrap(), "pgdog");
    }

    #[tokio::test]
    async fn test_auth_secrets_returns_valid_password_first() {
        let mut addr = Address::new_test();
        let invalid1: Password = "invalid1".into();
        let invalid2: Password = "invalid2".into();
        let valid: Password = "valid".into();
        invalid1.valid(false);
        invalid2.valid(false);
        addr.passwords = vec![invalid1, valid, invalid2];

        let secrets = addr.auth_secrets().await.unwrap();
        assert_eq!(secrets.len(), 3);
        assert_eq!(secrets.first().unwrap(), "valid");
        assert!(secrets.first().unwrap().is_valid());

        // Even if the valid password is last, it should still come first.
        let mut addr = Address::new_test();
        let invalid1: Password = "invalid1".into();
        let invalid2: Password = "invalid2".into();
        let valid: Password = "valid".into();
        invalid1.valid(false);
        invalid2.valid(false);
        addr.passwords = vec![invalid1, invalid2, valid];

        let secrets = addr.auth_secrets().await.unwrap();
        assert_eq!(secrets.first().unwrap(), "valid");

        // With multiple valid passwords, a valid one is still first.
        let mut addr = Address::new_test();
        let invalid: Password = "invalid".into();
        invalid.valid(false);
        addr.passwords = vec![invalid, "valid_a".into(), "valid_b".into()];

        let secrets = addr.auth_secrets().await.unwrap();
        let head = secrets.first().unwrap();
        assert!(head.is_valid());
        assert!(head == "valid_a" || head == "valid_b");

        // Flipping validity at runtime changes which password comes first.
        let mut addr = Address::new_test();
        let first: Password = "first".into();
        let second: Password = "second".into();
        addr.passwords = vec![first.clone(), second.clone()];

        // Both valid: order is preserved (sort is stable on the !is_valid key).
        let secrets = addr.auth_secrets().await.unwrap();
        assert_eq!(secrets.first().unwrap(), "first");
        assert_eq!(secrets.get(1).unwrap(), "second");

        // Mark "first" invalid — "second" must now win.
        first.valid(false);
        let secrets = addr.auth_secrets().await.unwrap();
        assert_eq!(secrets.first().unwrap(), "second");
        assert!(secrets.first().unwrap().is_valid());
        assert_eq!(secrets.get(1).unwrap(), "first");
        assert!(!secrets.get(1).unwrap().is_valid());

        // Mark "second" invalid too — no valid password, but order stays stable.
        second.valid(false);
        let secrets = addr.auth_secrets().await.unwrap();
        assert_eq!(secrets.first().unwrap(), "first");
        assert!(!secrets.first().unwrap().is_valid());
        assert_eq!(secrets.get(1).unwrap(), "second");

        // Restore "first" — it should be returned first again.
        first.valid(true);
        let secrets = addr.auth_secrets().await.unwrap();
        assert_eq!(secrets.first().unwrap(), "first");
        assert!(secrets.first().unwrap().is_valid());
        assert_eq!(secrets.get(1).unwrap(), "second");
        assert!(!secrets.get(1).unwrap().is_valid());
    }

    // ── auth_secrets: external identity ──────────────────────────────────────
    //
    // These tests pre-populate the global token cache rather than hitting real
    // cloud endpoints. Each uses a unique (host, port, user) combination and
    // evicts after the test to avoid cross-test interference.

    #[tokio::test]
    async fn test_auth_secret_rds_iam_serves_token_from_cache() {
        let addr = Address {
            host: "auth-secrets-rds.internal".into(),
            port: 15432,
            user: "rds_user".into(),
            server_auth: ServerAuth::RdsIam,
            server_iam_region: Some("us-east-1".into()),
            ..Default::default()
        };

        let expiry = SystemTime::now() + Duration::from_secs(3600);
        TokenCache::global().set(&addr, "rds-token".into(), expiry);

        let secret = addr
            .auth_secrets()
            .await
            .unwrap()
            .first()
            .unwrap()
            .to_string();

        TokenCache::global().evict(&addr);

        assert_eq!(secret, "rds-token");
    }

    #[tokio::test]
    async fn test_auth_secret_azure_workload_identity_serves_token_from_cache() {
        let addr = Address {
            host: "auth-secrets-azure.internal".into(),
            port: 15433,
            user: "azure_user".into(),
            server_auth: ServerAuth::AzureWorkloadIdentity,
            ..Default::default()
        };

        let expiry = SystemTime::now() + Duration::from_secs(3600);
        TokenCache::global().set(&addr, "azure-token".into(), expiry);

        let secret = addr
            .auth_secrets()
            .await
            .unwrap()
            .first()
            .unwrap()
            .to_string();

        TokenCache::global().evict(&addr);

        assert_eq!(secret, "azure-token");
    }

    #[tokio::test]
    async fn test_auth_secret_gcp_iam_serves_token_from_cache() {
        let addr = Address {
            host: "auth-secrets-gcp.internal".into(),
            port: 15437,
            user: "gcp_user".into(),
            server_auth: ServerAuth::GcpIam,
            ..Default::default()
        };

        let expiry = SystemTime::now() + Duration::from_secs(3600);
        TokenCache::global().set(&addr, "gcp-token".into(), expiry);

        let secret = addr
            .auth_secrets()
            .await
            .unwrap()
            .first()
            .unwrap()
            .to_string();

        TokenCache::global().evict(&addr);

        assert_eq!(secret, "gcp-token");
    }

    #[tokio::test]
    async fn test_auth_credentials_vault_serves_username_and_password_from_cache() {
        use crate::backend::pool::token_cache::{Credentials, FetchedCredentials};

        let addr = Address {
            host: "auth-secrets-vault.internal".into(),
            port: 15435,
            user: "configured_user".into(),
            server_auth: ServerAuth::VaultDynamic,
            vault_path: Some("database/creds/pgdog".into()),
            ..Default::default()
        };

        let now = Instant::now();
        TokenCache::global().set_credentials(
            &addr,
            FetchedCredentials {
                credentials: Credentials {
                    username: Some("v-generated-user".into()),
                    secret: "v-generated-pass".into(),
                },
                expires_at: None,
                refresh_at: Some(now + Duration::from_secs(2880)),
            },
        );

        let (user, secrets) = addr.auth_credentials().await.unwrap();

        TokenCache::global().evict(&addr);

        // Vault generates the username — it must override the configured one.
        assert_eq!(user, "v-generated-user");
        assert_eq!(secrets.first().unwrap(), "v-generated-pass");
    }

    #[tokio::test]
    async fn test_auth_credentials_password_mode_uses_configured_user() {
        let addr = Address::new_test();
        let (user, secrets) = addr.auth_credentials().await.unwrap();
        assert_eq!(user, "pgdog");
        assert_eq!(secrets.first().unwrap(), "pgdog");
    }

    #[test]
    fn test_vault_fields_from_config() {
        let database = Database {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 6432,
            ..Default::default()
        };

        let user = User {
            name: "pgdog".into(),
            server_auth: ServerAuth::VaultDynamic,
            server_vault_path: Some("database/creds/pgdog".into()),
            vault_refresh_percent: Some(50),
            password: Some("ignored".into()),
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);
        assert!(
            address.passwords.is_empty(),
            "Vault addresses must not carry static passwords"
        );
        assert_eq!(address.server_auth, ServerAuth::VaultDynamic);
        assert_eq!(address.vault_path.as_deref(), Some("database/creds/pgdog"));
        assert_eq!(address.vault_refresh_percent, Some(50));
    }

    #[tokio::test]
    async fn test_auth_credentials_vault_static_serves_password_from_cache() {
        let addr = Address {
            host: "auth-secrets-vault-static.internal".into(),
            port: 15436,
            user: "pgdog_static".into(),
            server_auth: ServerAuth::VaultStatic,
            vault_path: Some("database/static-creds/pgdog-static".into()),
            ..Default::default()
        };

        let expiry = SystemTime::now() + Duration::from_secs(3600);
        TokenCache::global().set(&addr, "vault-rotated-pass".into(), expiry);

        let (user, secrets) = addr.auth_credentials().await.unwrap();

        TokenCache::global().evict(&addr);

        assert_eq!(user, "pgdog_static");
        assert_eq!(secrets.first().unwrap(), "vault-rotated-pass");
    }

    #[test]
    fn test_vault_static_fields_from_config() {
        let database = Database {
            name: "pgdog".into(),
            host: "127.0.0.1".into(),
            port: 6432,
            ..Default::default()
        };

        let user = User {
            name: "pgdog_static".into(),
            server_auth: ServerAuth::VaultStatic,
            server_vault_path: Some("database/static-creds/pgdog-static".into()),
            vault_refresh_percent: Some(70),
            password: Some("ignored".into()),
            database: "pgdog".into(),
            ..Default::default()
        };

        let address = Address::new(&database, &user, 0);
        assert!(
            address.passwords.is_empty(),
            "VaultStatic addresses must not carry static passwords"
        );
        assert_eq!(address.server_auth, ServerAuth::VaultStatic);
        assert_eq!(
            address.vault_path.as_deref(),
            Some("database/static-creds/pgdog-static")
        );
        assert_eq!(address.vault_refresh_percent, Some(70));
    }

    #[tokio::test]
    async fn test_auth_secret_stale_token_still_returned() {
        // A stale token (past its expiry) is still handed to the server.
        // The monitor is responsible for refreshing it; auth_secrets never
        // blocks on a refresh.
        let addr = Address {
            host: "auth-secrets-stale.internal".into(),
            port: 15434,
            user: "stale_user".into(),
            server_auth: ServerAuth::RdsIam,
            server_iam_region: Some("eu-west-1".into()),
            ..Default::default()
        };

        let stale_expiry = SystemTime::now() - Duration::from_secs(60);
        TokenCache::global().set(&addr, "stale-token".into(), stale_expiry);

        let secret = addr
            .auth_secrets()
            .await
            .unwrap()
            .first()
            .unwrap()
            .to_string();

        TokenCache::global().evict(&addr);

        assert_eq!(secret, "stale-token");
    }

    #[tokio::test]
    async fn test_addr_uses_dns_cache_when_dns_ttl_is_configured() {
        let cache = DnsCache::global();
        let hostname = "localhost";

        let mut test_config = (*config::config()).clone();
        test_config.config.general.dns_ttl = Some(60_000);
        config::set(test_config).expect("set dns_ttl");
        cache.clear_cache_for_testing();

        let addr = Address {
            host: hostname.into(),
            port: 15432,
            ..Address::new_test()
        };

        let socket_addr = addr.addr().await.expect("resolve address");

        assert_eq!(socket_addr.port(), addr.port);
        assert_eq!(
            cache.cached_ip_for_testing(hostname),
            Some(socket_addr.ip())
        );
    }

    #[test]
    fn test_address_carries_assume_role_from_user() {
        let database = Database {
            name: "db".into(),
            host: "db.example.com".into(),
            port: 5432,
            ..Default::default()
        };
        let user = User {
            name: "app".into(),
            database: "db".into(),
            server_auth: ServerAuth::RdsIam,
            server_iam_assume_role: Some("arn:aws:iam::111122223333:role/pgdog-rds-connect".into()),
            ..Default::default()
        };

        let addr = Address::new(&database, &user, 0);

        assert_eq!(addr.server_auth, ServerAuth::RdsIam);
        assert_eq!(
            addr.server_iam_assume_role.as_deref(),
            Some("arn:aws:iam::111122223333:role/pgdog-rds-connect")
        );
        // External-identity server auth carries no static password.
        assert!(addr.passwords.is_empty());
    }
}
