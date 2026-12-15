// Submodules
pub mod auth;
pub mod core;
pub mod cross_shard_fetch;
pub mod data_types;
pub mod database;
pub mod error;
pub mod general;
pub mod load_balancer;
pub mod memory;
pub mod networking;
pub mod otel;
pub mod overrides;
pub mod pool;
pub mod pooling;
pub mod prepared_statements;
pub mod replication;
pub mod resharding;
pub mod rewrite;
pub mod role_config;
pub mod server_tls;
pub mod sharding;
pub mod system_catalogs;
#[cfg(test)]
#[path = "../../pgdog/src/test_utils.rs"]
pub(crate) mod test_utils;
pub mod url;
pub mod users;
pub mod util;
pub mod vault;

pub use auth::{AuthType, PassthroughAuth};
pub use core::{Config, ConfigAndUsers};
pub use cross_shard_fetch::CrossShardFetch;
pub use data_types::*;
pub use database::{
    Database, EnumeratedDatabase, LoadBalancingStrategy, ReadWriteSplit, ReadWriteStrategy, Role,
};
pub use error::Error;
pub use general::{General, LogFormat, QuerySizeLimitAction};
pub use load_balancer::{LabelFallback, LoadBalancer, LsnFallback, LsnWait};
pub use memory::*;
pub use networking::{MultiTenant, Tcp, TlsVerifyMode};
pub use otel::{Otel, OtelTemporality};
pub use overrides::Overrides;
pub use pooling::{PoolerMode, PreparedStatementsLevel};
pub use replication::*;
pub use rewrite::{Rewrite, RewriteMode};
pub use role_config::RoleConfig;
pub use server_tls::ServerTls;
pub use sharding::*;
pub use system_catalogs::system_catalogs;
pub use users::{Admin, Plugin, ServerAuth, User, Users};
pub use vault::{Vault, VaultAuthMethod};

use std::time::Duration;

// Make sure all duration fields
// are at least TOML-serializable.
pub const MAX_DURATION: Duration = Duration::from_millis(i64::MAX as u64);

#[cfg(test)]
mod test {
    use std::time::Duration;

    use serde::Serialize;

    use crate::{ConfigAndUsers, MAX_DURATION};

    #[test]
    fn test_max_duration() {
        assert!(MAX_DURATION > Duration::from_secs(24 * 7 * 52 * 100 * 3600)); // 100 years
        assert_eq!(MAX_DURATION.as_millis() as i64, i64::MAX);

        #[derive(Serialize)]
        struct SerTest {
            value: u64,
        }

        let instance = SerTest {
            value: MAX_DURATION.as_millis() as u64,
        };

        toml::to_string(&instance).unwrap();
    }

    #[test]
    fn test_default_config_serializable() {
        let config = ConfigAndUsers::default();
        toml::to_string(&config.config).unwrap();
        toml::to_string(&config.users).unwrap();
    }
}
