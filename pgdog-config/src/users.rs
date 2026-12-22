use pgdog_util::deserialize::{UnknownFields, WithUnknownFields};
use serde::{Deserialize, Serialize};
use std::env;
use std::fmt::Display;
use std::path::PathBuf;
use std::sync::LazyLock;
use tracing::warn;

use super::core::Config;
use super::pooling::{PoolerMode, PreparedStatementsLevel};
use crate::util::random_string;
use crate::{AuthType, LoadBalancer, ReadWriteSplit, RoleConfig};
use schemars::JsonSchema;

/// Plugins are dynamically loaded at PgDog startup. These settings control which plugins are loaded.
///
/// Note: Plugins can only be configured at PgDog startup. They cannot be changed after the process is running.
///
/// <https://docs.pgdog.dev/configuration/pgdog.toml/plugins/>
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct Plugin {
    /// Name of the plugin to load. This is used by PgDog to look up the shared library object in `LD_LIBRARY_PATH`. For example, if your plugin name is `router`, PgDog will look for `librouter.so` on Linux, `librouter.dll` on Windows, and `librouter.dylib` on Mac OS.
    ///
    /// **Note:** Make sure the user running PgDog has read & execute permissions on the library.
    ///
    /// <https://docs.pgdog.dev/configuration/pgdog.toml/plugins/#name>
    pub name: String,

    /// Path to the configuration file for the plugin, if any. Plugin-specific settings can be
    /// placed there. It's completely plugin-specific and any fomrat is acceptable.
    pub config: Option<PathBuf>,
}

/// This configuration controls which users are allowed to connect to PgDog. This is a TOML list so for each user, add a `[[users]]` section to `users.toml`.
///
/// <https://docs.pgdog.dev/configuration/users.toml/users/>
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct Users {
    /// Admin database configuration.
    pub admin: Option<Admin>,
    /// Users and passwords.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/>
    #[serde(default)]
    pub users: Vec<User>,
}

impl WithUnknownFields for Users {
    fn unknown_fields(&self) -> impl Iterator<Item = String> + '_ {
        self.users.iter().enumerate().flat_map(|(index, user)| {
            user.unknown_fields()
                .map(move |field| format!("users.{index}.{field}"))
        })
    }
}

impl Users {
    /// Run configuration checks.
    pub fn check(&mut self, config: &Config) {
        for user in &mut self.users {
            if user.passwords().is_empty() {
                if user.requires_password(config) {
                    warn!(
                        r#"user "{}" (database "{}") doesn't have a password, while passthrough auth, external token, and mTLS auth are disabled"#,
                        user.name, user.database,
                    );
                }

                if let Some(min_pool_size) = user.min_pool_size {
                    let databases = if user.database.is_empty() {
                        user.databases.clone()
                    } else {
                        vec![user.database.clone()]
                    };

                    for database in databases {
                        if min_pool_size > 0
                            && user.server_password.is_none()
                            && user.server_auth == ServerAuth::Password
                            && !config.general.passthrough_auth()
                        {
                            warn!(
                                r#"user "{}" (database "{}") does not have a password configured, PgDog cannot connect to the server to maintain "min_pool_size" of {}, setting it to 0"#,
                                user.name, database, min_pool_size
                            );
                            user.min_pool_size = Some(0);
                        }
                    }
                }
            }

            #[allow(deprecated)]
            if user.read_write_split == Some(ReadWriteSplit::IncludePrimaryIfReplicaLag) {
                warn!(
                    r#"user "{}" (database "{}"): "read_write_split" = "include_primary_if_replica_lag" is deprecated, use "load_balancer.lsn_fallback" to choose what happens when no replica has reached the requested LSN"#,
                    user.name, user.database
                );
            }

            if user.server_password.is_none()
                && user.server_auth == ServerAuth::Password
                && user.password_hash.is_some()
            {
                warn!(
                    r#"user "{}" (database "{}") is using hash authentication but does not specify a "server_password""#,
                    user.name, user.database
                );
            }

            if user.vault_path.is_some() && config.vault.is_none() {
                warn!(
                    r#"user "{}" (database "{}") uses Vault client auth but the [vault] section is missing from pgdog.toml"#,
                    user.name, user.database
                );
            }

            if matches!(
                user.server_auth,
                ServerAuth::VaultDynamic | ServerAuth::VaultStatic
            ) {
                if user.server_vault_path.is_none() {
                    warn!(
                        r#"user "{}" (database "{}") uses "server_auth" = "{}" but "server_vault_path" is not set"#,
                        user.name, user.database, user.server_auth
                    );
                }

                if config.vault.is_none() {
                    warn!(
                        r#"user "{}" (database "{}") uses "server_auth" = "{}" but the [vault] section is missing from pgdog.toml"#,
                        user.name, user.database, user.server_auth
                    );
                }

                if let Some(percent) = user.vault_refresh_percent
                    && (percent == 0 || percent > 80)
                {
                    warn!(
                        r#"user "{}" (database "{}") has "vault_refresh_percent" of {}, expected 1-80, using default"#,
                        user.name, user.database, percent
                    );
                    user.vault_refresh_percent = None;
                }
            }

            if user.server_iam_assume_role.is_some() && user.server_auth != ServerAuth::RdsIam {
                warn!(
                    r#"user "{}" (database "{}") sets "server_iam_assume_role" but "server_auth" is not "rds_iam"; the assume-role will be ignored"#,
                    user.name, user.database
                );
            }

            if !user.database.is_empty() && !user.databases.is_empty() {
                warn!(
                    r#"user "{}" is configured for both "{}" and "{:?}", defaulting to "{:?}""#,
                    user.name, user.database, user.databases, user.databases,
                );
            }

            if user.all_databases && (!user.databases.is_empty() || !user.database.is_empty()) {
                warn!(
                    r#"user "{}" is configured for all databases and a specific database, defaulting to all databases""#,
                    user.name
                );
            }
        }
    }

    /// Swap user database references between source and destination.
    /// Users on source become users on destination, and vice versa.
    pub fn cutover(&mut self, source: &str, destination: &str) {
        let tmp = format!("__tmp_{}__", random_string(12));

        crate::swap_field!(self.users.iter_mut(), database, source, destination, tmp);
    }

    /// Remove user with the same name and database.
    ///
    /// Add new user in its place.
    pub fn add_or_replace(&mut self, user: &User) {
        self.users
            .retain(|existing| !(existing.name == user.name && existing.database == user.database));
        self.users.push(user.clone());
    }

    pub fn find(&self, user: &PassthroughUser) -> Option<User> {
        self.users
            .iter()
            .find(|existing| existing.name == user.name && existing.database == user.database)
            .cloned()
    }
}

/// User specified via passthrough authentication.
#[derive(Debug, Clone)]
pub struct PassthroughUser<'a> {
    pub name: &'a str,
    pub database: &'a str,
    pub password: &'a str,
}

impl From<PassthroughUser<'_>> for User {
    fn from(value: PassthroughUser) -> Self {
        User {
            name: value.name.to_string(),
            password: Some(value.password.to_string()),
            database: value.database.to_string(),
            ..Default::default()
        }
    }
}

/// Backend authentication mode used by PgDog for server connections.
#[derive(
    Serialize,
    Deserialize,
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Ord,
    PartialOrd,
    Hash,
    JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ServerAuth {
    /// Use configured static password.
    #[default]
    Password,
    /// Generate an AWS RDS IAM auth token per connection attempt.
    RdsIam,
    /// Generate an Azure Workload Identity auth token per connection attempt.
    AzureWorkloadIdentity,
    /// Use a Google Cloud SQL IAM auth token per connection attempt.
    GcpIam,
    /// Fetch dynamic credentials from HashiCorp Vault (database secrets engine).
    /// Vault generates a new username and password on each lease.
    VaultDynamic,
    /// Fetch credentials for a Vault static database role.
    /// Vault manages password rotation; the username is fixed.
    VaultStatic,
}

impl Display for ServerAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Self::Password => "password",
            Self::RdsIam => "rds_iam",
            Self::AzureWorkloadIdentity => "azure_workload_identity",
            Self::GcpIam => "gcp_iam",
            Self::VaultDynamic => "vault_dynamic",
            Self::VaultStatic => "vault_static",
        };
        write!(f, "{}", s)
    }
}

impl ServerAuth {
    pub fn is_external_identity(&self) -> bool {
        matches!(
            self,
            Self::RdsIam
                | Self::AzureWorkloadIdentity
                | Self::GcpIam
                | Self::VaultDynamic
                | Self::VaultStatic
        )
    }
}

/// The kind of password configured on the user.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PasswordKind {
    Plain(String),
    Hashed(String),
    /// Verify the client's password against a Vault static database role.
    ///
    /// The inner `String` is the Vault path (e.g. `database/static-creds/my-role`).
    /// Resolved to a [`Plain`](Self::Plain) password at authentication time;
    /// never passed to the underlying md5 / SCRAM / plain verifiers directly.
    VaultStaticRole(String),
}

impl PasswordKind {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Plain(plain) => plain.as_str(),
            Self::Hashed(hash) => hash.as_str(),
            Self::VaultStaticRole(path) => path.as_str(),
        }
    }
}

impl Display for PasswordKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain(plain) => write!(f, "{}", plain),
            Self::Hashed(hashed) => write!(f, "{}", hashed),
            Self::VaultStaticRole(path) => write!(f, "{}", path),
        }
    }
}

/// User allowed to connect to pgDog.
/// A user entry in `users.toml`, controlling which users are allowed to connect to PgDog.
///
/// <https://docs.pgdog.dev/configuration/users.toml/users/>
#[derive(
    Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq, Ord, PartialOrd, JsonSchema,
)]
#[schemars(deny_unknown_fields)]
pub struct User {
    /// User identity used for mTLS.
    pub identity: Option<String>,
    /// Require this user to present a client TLS certificate. Defaults to `true`.
    ///
    /// Only enforced when `tls_client_ca_certificate` is configured and the client
    /// connected over TLS. Set to `false` to let password and mTLS users share a listener.
    pub tls_client_certificate_required: Option<bool>,
    /// Name of the user. Clients that connect to PgDog will need to use this username.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#name>
    pub name: String,
    /// Name of the database cluster this user belongs to. This refers to `name` setting in [`pgdog.toml`](https://docs.pgdog.dev/configuration/pgdog.toml/databases/), databases section.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#database>
    #[serde(default)]
    pub database: String,
    /// List of database clusters this user has access to.
    #[serde(default)]
    pub databases: Vec<String>,
    /// User belongs to all databases.
    #[serde(default)]
    pub all_databases: bool,
    /// The password for the user. Clients will need to provide this when connecting to PgDog.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#password>
    pub password: Option<String>,
    /// Multiple passwords for this user, all of which will be attempted during auth to server and client.
    #[serde(default)]
    pub passwords: Vec<String>,
    /// Passwords hash. Can be used to validate user logins without storing passwords in users.toml.
    /// Server authentication must use RDS IAM or some other passwordless authentication, e.g. trust.
    pub password_hash: Option<String>,
    /// Overrides [`default_pool_size`](https://docs.pgdog.dev/configuration/pgdog.toml/general/) for this user. No more than this many server connections will be open at any given time to serve requests for this connection pool.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#pool_size>
    pub pool_size: Option<usize>,
    /// Overrides [`min_pool_size`](https://docs.pgdog.dev/configuration/pgdog.toml/general/#min_pool_size) for this user. Opens at least this many connections on pooler startup and keeps them open despite [`idle_timeout`](https://docs.pgdog.dev/configuration/pgdog.toml/general/#idle_timeout).
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#min_pool_size>
    pub min_pool_size: Option<usize>,
    /// Overrides [`pooler_mode`](https://docs.pgdog.dev/configuration/pgdog.toml/general/) for this user. This allows users in [session mode](https://docs.pgdog.dev/features/session-mode/) to connect to the same PgDog instance as users in [transaction mode](https://docs.pgdog.dev/features/transaction-mode/).
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#pooler_mode>
    pub pooler_mode: Option<PoolerMode>,
    /// Overrides which prepared statement protocols PgDog rewrites for this user.
    /// When omitted, inherits the general `prepared_statements` setting.
    ///
    /// <https://docs.pgdog.dev/configuration/pgdog.toml/general/#prepared_statements>
    pub prepared_statements: Option<PreparedStatementsLevel>,
    /// Which user to connect with when creating backend connections from PgDog to PostgreSQL. By default, the user configured in `name` is used. This setting allows you to override this configuration and use a different user.
    ///
    /// **Note:** Values specified in `pgdog.toml` take priority over this configuration.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#server_user>
    pub server_user: Option<String>,
    /// Which password to connect with when creating backend connections from PgDog to PostgreSQL. By default, the password configured in `password` is used. This setting allows you to override this configuration and use a different password, decoupling server passwords from user passwords given to clients.
    ///
    /// **Note:** Values specified in `pgdog.toml` take priority over this configuration.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#server_password>
    pub server_password: Option<String>,
    /// Backend auth mode for server connections.
    #[serde(default)]
    pub server_auth: ServerAuth,
    /// Optional region override for RDS IAM token generation.
    pub server_iam_region: Option<String>,
    /// IAM role ARN to assume (in the backend database's AWS account) before
    /// generating the RDS IAM auth token. Enables cross-account RDS IAM: the token
    /// is signed with the assumed role's credentials instead of PgDog's own
    /// ambient identity. Only used when `server_auth = "rds_iam"`.
    pub server_iam_assume_role: Option<String>,
    /// Vault path used to fetch backend (server-side) database credentials,
    /// e.g. `database/creds/my-role` for `server_auth = "vault_dynamic"` or
    /// `database/static-creds/my-role` for `server_auth = "vault_static"`.
    pub server_vault_path: Option<String>,
    /// Percentage of the Vault credential lease after which credentials are refreshed.
    ///
    /// _Default:_ `80`
    pub vault_refresh_percent: Option<u8>,
    /// Vault path to a static database role used to verify client passwords,
    /// e.g. `database/static-creds/my-role`. When set, PgDog fetches the
    /// current password from Vault and compares it to what the client
    /// provides instead of using a statically configured password.
    pub vault_path: Option<String>,
    /// Statement timeout.
    ///
    /// Sets the `statement_timeout` on all server connections at connection creation. This allows you to set a reasonable default for each user without modifying `postgresql.conf` or using `ALTER USER`.
    ///
    /// **Note:** Nothing is preventing the user from manually changing this setting at runtime, e.g., by running `SET statement_timeout TO 0`;
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#statement_timeout>
    pub statement_timeout: Option<u64>,
    /// Lock timeout.
    ///
    /// Sets the `lock_timeout` on all server connections at connection creation.
    /// Aborts any statement that waits longer than the specified duration to acquire a lock.
    /// Unlike `statement_timeout`, this only counts time spent waiting for locks, not execution time.
    /// Recommended for replication destination connections to prevent cross-shard deadlocks
    /// from hanging indefinitely.
    ///
    /// **Note:** Nothing is preventing the user from manually changing this setting at runtime,
    /// e.g., by running `SET lock_timeout TO 0`;
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#lock_timeout>
    pub lock_timeout: Option<u64>,
    /// Sets the `replication=database` parameter on user connections to Postgres. Allows this user to use replication commands.
    ///
    /// _Default:_ `false`
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#replication_mode>
    #[serde(default)]
    pub replication_mode: bool,
    /// Sharding target database for replication.
    pub replication_sharding: Option<String>,
    /// Overrides [`idle_timeout`](https://docs.pgdog.dev/configuration/pgdog.toml/general/#idle_timeout) for this user. Server connections that have been idle for this long, without affecting [`min_pool_size`](https://docs.pgdog.dev/configuration/pgdog.toml/general/#min_pool_size), will be closed.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#idle_timeout>
    pub idle_timeout: Option<u64>,
    /// Sets `default_transaction_read_only` to `on` for all connections.
    pub read_only: Option<bool>,
    /// Schema owner with elevated DDL privileges.
    #[serde(default)]
    pub schema_admin: bool,
    /// Disable cross-shard queries for this user.
    pub cross_shard_disabled: Option<bool>,
    /// Overrides [`two_phase_commit`](https://docs.pgdog.dev/configuration/pgdog.toml/general/#two_phase_commit) for this user.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#two_phase_commit>
    pub two_phase_commit: Option<bool>,
    /// Overrides [`two_phase_commit_auto`](https://docs.pgdog.dev/configuration/pgdog.toml/general/#two_phase_commit_auto) for this user.
    ///
    /// <https://docs.pgdog.dev/configuration/users.toml/users/#two_phase_commit_auto>
    pub two_phase_commit_auto: Option<bool>,
    /// Server connections older than this (in milliseconds) will be closed when returned to the pool.
    pub server_lifetime: Option<u64>,
    /// Maximum random adjustment applied to `server_lifetime` per backend connection (milliseconds).
    /// Overrides the database-level and general-level `server_lifetime_jitter` setting for this user.
    pub server_lifetime_jitter: Option<u64>,

    /// Role-specific configuration settings.
    ///
    /// These are flattened, so they appear directly in the [[users]] entry, e.g.,
    ///
    /// ```toml
    /// [[users]]
    /// name = "pgdog"
    /// database = "pgdog"
    /// pool_size_primary = 10
    /// ```
    ///
    #[serde(flatten, default)]
    pub role_config: RoleConfig,

    /// Client auth type, overrides the same setting in [general].
    pub auth_type: Option<AuthType>,

    /// Read-write split algorithm to use for this user.
    pub read_write_split: Option<ReadWriteSplit>,

    /// Load balancer settings for this user. Keys set here win over `[load_balancer]`.
    #[serde(default)]
    pub load_balancer: LoadBalancer,

    /// Keys that no field of this struct recognized.
    #[serde(flatten)]
    #[schemars(skip)]
    pub unknown: UnknownFields,
}

impl WithUnknownFields for User {
    fn unknown_fields(&self) -> impl Iterator<Item = String> + '_ {
        self.unknown.unknown_fields()
    }
}

impl User {
    /// The user can't log in without a password: no passthrough auth,
    /// external token or mTLS identity.
    fn requires_password(&self, config: &Config) -> bool {
        !config.general.passthrough_auth()
            && self.identity.is_none()
            && !self
                .auth_type
                .unwrap_or(config.general.auth_type)
                .external_token()
    }

    fn password(&self) -> &str {
        if let Some(ref s) = self.password {
            s.as_str()
        } else {
            ""
        }
    }

    pub fn passwords(&self) -> Vec<PasswordKind> {
        let mut passwords: Vec<_> = self
            .passwords
            .clone()
            .into_iter()
            .map(PasswordKind::Plain)
            .collect();
        if !self.password().is_empty() {
            passwords.push(PasswordKind::Plain(self.password().to_string()));
        }
        if let Some(hash) = self.password_hash.clone() {
            passwords.push(PasswordKind::Hashed(hash));
        }
        if let Some(path) = self.vault_path.clone() {
            passwords.push(PasswordKind::VaultStaticRole(path));
        }
        passwords
    }

    /// New user from user, password and database.
    pub fn new(user: &str, password: &str, database: &str) -> Self {
        Self {
            name: user.to_owned(),
            database: database.to_owned(),
            password: Some(password.to_owned()),
            ..Default::default()
        }
    }

    pub fn is_external_identity(&self) -> bool {
        self.server_auth.is_external_identity()
    }

    pub fn has_database(&self, name: &str) -> bool {
        if self.all_databases {
            true
        } else if !self.databases.is_empty() {
            self.databases.iter().any(|database| database == name)
        } else {
            self.database == name
        }
    }
}

/// Admin database settings control access to the [admin](https://docs.pgdog.dev/administration/) database which contains real time statistics about internal operations of PgDog.
///
/// <https://docs.pgdog.dev/configuration/pgdog.toml/admin/>
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct Admin {
    /// Admin database name.
    ///
    /// _Default:_ `admin`
    ///
    /// <https://docs.pgdog.dev/configuration/pgdog.toml/admin/#name>
    #[serde(default = "Admin::name")]
    pub name: String,
    /// User allowed to connect to the admin database. This user doesn't have to be configured in `users.toml`.
    ///
    /// _Default:_ `admin`
    ///
    /// <https://docs.pgdog.dev/configuration/pgdog.toml/admin/#user>
    #[serde(default = "Admin::user")]
    pub user: String,
    /// Password the user needs to provide when connecting to the admin database. By default, this is randomly generated so the admin database is locked out unless this value is set.
    ///
    /// **Note:** If this value is not set, admin database access will be restricted.
    ///
    /// _Default:_ random
    ///
    /// <https://docs.pgdog.dev/configuration/pgdog.toml/admin/#password>
    #[serde(default = "Admin::password")]
    #[schemars(default = "Admin::schemars_password_stub")]
    pub password: String,
}

impl Default for Admin {
    fn default() -> Self {
        Self {
            name: Self::name(),
            user: Self::user(),
            password: admin_password(),
        }
    }
}

impl Admin {
    fn name() -> String {
        "admin".into()
    }

    fn user() -> String {
        "admin".into()
    }

    fn password() -> String {
        admin_password()
    }

    /// Generate stable password stub for jsonschema
    fn schemars_password_stub() -> String {
        "_autogenerated_password_".to_string()
    }

    /// The password has been randomly generated.
    pub fn random(&self) -> bool {
        let prefix = "_pgdog_";
        self.password.starts_with(prefix) && self.password.len() == prefix.len() + 12
    }
}

impl Admin {
    pub(crate) fn schemars_default_stub() -> Admin {
        Self {
            name: Self::name(),
            user: Self::user(),
            password: Self::schemars_password_stub(),
        }
    }
}

fn admin_password() -> String {
    if let Ok(password) = env::var("PGDOG_ADMIN_PASSWORD") {
        return password;
    }
    static AUTOGEN: LazyLock<String> = LazyLock::new(|| format!("_pgdog_{}", random_string(12)));
    AUTOGEN.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cutover_swaps_user_database_references() {
        let mut users = Users {
            users: vec![
                User::new("alice", "pass1", "source_db"),
                User::new("bob", "pass2", "source_db"),
                User::new("alice", "pass3", "destination_db"),
                User::new("bob", "pass4", "destination_db"),
            ],
            ..Default::default()
        };

        // cutover swaps user database references
        users.cutover("source_db", "destination_db");

        assert_eq!(users.users.len(), 4);

        // Users that were on source_db should now be on destination_db
        let alice_dest = users
            .users
            .iter()
            .find(|u| u.name == "alice" && u.database == "destination_db")
            .unwrap();
        assert_eq!(alice_dest.password(), "pass1");

        let bob_dest = users
            .users
            .iter()
            .find(|u| u.name == "bob" && u.database == "destination_db")
            .unwrap();
        assert_eq!(bob_dest.password(), "pass2");

        // Users that were on destination_db should now be on source_db
        let alice_source = users
            .users
            .iter()
            .find(|u| u.name == "alice" && u.database == "source_db")
            .unwrap();
        assert_eq!(alice_source.password(), "pass3");

        let bob_source = users
            .users
            .iter()
            .find(|u| u.name == "bob" && u.database == "source_db")
            .unwrap();
        assert_eq!(bob_source.password(), "pass4");
    }

    #[test]
    fn admin_password_is_stable_within_process() {
        assert_eq!(Admin::default().password, Admin::default().password);
        assert_eq!(Admin::password(), Admin::password());
    }

    #[test]
    fn test_user_server_auth_defaults_to_password() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
password = "secret"
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.server_auth, ServerAuth::Password);
        assert!(user.server_iam_region.is_none());
    }

    #[test]
    fn test_add_or_replace_adds_new_user() {
        let mut users = Users::default();
        let user = User::new("alice", "pass", "db1");
        users.add_or_replace(&user);

        assert_eq!(users.users.len(), 1);
        assert_eq!(users.users[0], user);
    }

    #[test]
    fn test_add_or_replace_replaces_same_name_and_database() {
        let mut users = Users::default();
        users.add_or_replace(&User::new("alice", "old_pass", "db1"));
        users.add_or_replace(&User::new("alice", "new_pass", "db1"));

        assert_eq!(users.users.len(), 1);
        assert_eq!(users.users[0].password(), "new_pass");
    }

    #[test]
    fn test_add_or_replace_keeps_different_database() {
        let mut users = Users::default();
        users.add_or_replace(&User::new("alice", "pass1", "db1"));
        users.add_or_replace(&User::new("alice", "pass2", "db2"));

        assert_eq!(users.users.len(), 2);
    }

    #[test]
    fn test_add_or_replace_keeps_different_name() {
        let mut users = Users::default();
        users.add_or_replace(&User::new("alice", "pass1", "db1"));
        users.add_or_replace(&User::new("bob", "pass2", "db1"));

        assert_eq!(users.users.len(), 2);
    }

    #[test]
    fn test_add_or_replace_multiple_replaces() {
        let mut users = Users::default();
        users.add_or_replace(&User::new("alice", "pass1", "db1"));
        users.add_or_replace(&User::new("alice", "pass2", "db1"));
        users.add_or_replace(&User::new("alice", "pass3", "db1"));

        assert_eq!(users.users.len(), 1);
        assert_eq!(users.users[0].password(), "pass3");
    }

    #[test]
    fn test_add_or_replace_preserves_ordering_of_other_users() {
        let mut users = Users::default();
        users.add_or_replace(&User::new("alice", "pass1", "db1"));
        users.add_or_replace(&User::new("bob", "pass2", "db1"));
        users.add_or_replace(&User::new("charlie", "pass3", "db1"));

        // Replace bob — alice stays, charlie stays, new bob appended at end
        users.add_or_replace(&User::new("bob", "new_pass", "db1"));

        assert_eq!(users.users.len(), 3);
        assert_eq!(users.users[0].name, "alice");
        assert_eq!(users.users[1].name, "charlie");
        assert_eq!(users.users[2].name, "bob");
        assert_eq!(users.users[2].password(), "new_pass");
    }

    #[test]
    fn test_find_returns_matching_user() {
        let mut users = Users::default();
        let alice = User::new("alice", "pass1", "db1");
        users.add_or_replace(&alice);

        let needle = PassthroughUser {
            name: "alice",
            database: "db1",
            password: "",
        };
        let found = users.find(&needle).unwrap();
        assert_eq!(found, alice);
    }

    #[test]
    fn test_find_returns_none_when_no_match() {
        let users = Users::default();
        let needle = PassthroughUser {
            name: "alice",
            database: "db1",
            password: "",
        };
        assert!(users.find(&needle).is_none());
    }

    #[test]
    fn test_find_matches_on_name_and_database() {
        let mut users = Users::default();
        users.add_or_replace(&User::new("alice", "pass1", "db1"));
        users.add_or_replace(&User::new("alice", "pass2", "db2"));

        let needle = PassthroughUser {
            name: "alice",
            database: "db2",
            password: "",
        };
        let found = users.find(&needle).unwrap();
        assert_eq!(found.password(), "pass2");

        let needle = PassthroughUser {
            name: "bob",
            database: "db1",
            password: "",
        };
        assert!(users.find(&needle).is_none());
    }

    #[test]
    fn test_user_server_auth_rds_iam_with_region() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
password = "secret"
server_auth = "rds_iam"
server_iam_region = "us-east-1"
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.server_auth, ServerAuth::RdsIam);
        assert_eq!(user.server_iam_region.as_deref(), Some("us-east-1"));
    }

    #[test]
    fn test_user_server_auth_azure_workload_identity() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
password = "secret"
server_auth = "azure_workload_identity"
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.server_auth, ServerAuth::AzureWorkloadIdentity);
    }

    #[test]
    fn test_user_server_auth_gcp_iam() {
        let source = r#"
[[users]]
name = "my-sa@my-project.iam"
database = "db"
password = "secret"
server_auth = "gcp_iam"
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.server_auth, ServerAuth::GcpIam);
    }

    #[test]
    fn test_tls_client_certificate_required_unset() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
password = "secret"
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        // Unset resolves to `true` when the cluster is built.
        assert_eq!(user.tls_client_certificate_required, None);
    }

    #[test]
    fn test_tls_client_certificate_required_opt_out() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
password = "secret"
tls_client_certificate_required = false
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.tls_client_certificate_required, Some(false));
    }

    #[test]
    fn test_user_server_auth_vault_dynamic() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
server_auth = "vault_dynamic"
server_vault_path = "database/creds/pgdog"
vault_refresh_percent = 75
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.server_auth, ServerAuth::VaultDynamic);
        assert!(user.server_auth.is_external_identity());
        assert_eq!(
            user.server_vault_path.as_deref(),
            Some("database/creds/pgdog")
        );
        assert_eq!(user.vault_refresh_percent, Some(75));
    }

    #[test]
    fn test_user_server_auth_vault_static() {
        let source = r#"
[[users]]
name = "alice"
database = "db"
server_auth = "vault_static"
server_vault_path = "database/static-creds/my-role"
vault_refresh_percent = 60
"#;

        let users: Users = toml::from_str(source).unwrap();
        let user = users.users.first().unwrap();
        assert_eq!(user.server_auth, ServerAuth::VaultStatic);
        assert!(user.server_auth.is_external_identity());
        assert_eq!(
            user.server_vault_path.as_deref(),
            Some("database/static-creds/my-role")
        );
        assert_eq!(user.vault_refresh_percent, Some(60));
    }

    #[test]
    fn test_vault_path_appears_in_passwords_as_vault_static_role() {
        let user = User {
            name: "alice".into(),
            database: "db".into(),
            vault_path: Some("database/static-creds/alice-role".into()),
            ..Default::default()
        };

        let passwords = user.passwords();
        assert_eq!(passwords.len(), 1);
        assert!(
            matches!(&passwords[0], PasswordKind::VaultStaticRole(p) if p == "database/static-creds/alice-role")
        );
    }

    #[test]
    fn test_vault_path_combined_with_static_password() {
        let user = User {
            name: "alice".into(),
            database: "db".into(),
            password: Some("fallback".into()),
            vault_path: Some("database/static-creds/alice-role".into()),
            ..Default::default()
        };

        let passwords = user.passwords();
        assert_eq!(passwords.len(), 2);
        assert!(
            passwords
                .iter()
                .any(|p| matches!(p, PasswordKind::Plain(s) if s == "fallback"))
        );
        assert!(passwords.iter().any(|p| matches!(p, PasswordKind::VaultStaticRole(s) if s == "database/static-creds/alice-role")));
    }

    #[test]
    fn test_vault_static_is_external_identity() {
        assert!(ServerAuth::VaultStatic.is_external_identity());
        assert!(ServerAuth::VaultDynamic.is_external_identity());
    }

    #[test]
    fn test_requires_password_uses_user_auth_type() {
        let mut config = crate::Config::default();
        let user = |auth_type| User {
            name: "alice".into(),
            database: "db".into(),
            auth_type,
            ..Default::default()
        };

        config.general.auth_type = AuthType::Scram;
        assert!(user(None).requires_password(&config));
        assert!(!user(Some(AuthType::ExternalToken)).requires_password(&config));

        config.general.auth_type = AuthType::ExternalToken;
        assert!(!user(None).requires_password(&config));
        assert!(user(Some(AuthType::Scram)).requires_password(&config));
    }

    #[test]
    fn test_vault_refresh_percent_out_of_range_resets_to_default() {
        let mut users = Users {
            users: vec![User {
                name: "alice".into(),
                database: "db".into(),
                server_auth: ServerAuth::VaultDynamic,
                server_vault_path: Some("database/creds/pgdog".into()),
                vault_refresh_percent: Some(150),
                ..Default::default()
            }],
            ..Default::default()
        };

        users.check(&crate::Config::default());
        assert!(users.users.first().unwrap().vault_refresh_percent.is_none());
    }
}
