use pgdog_util::SharedStr;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Database/user pair that identifies a database cluster pool.
#[derive(Debug, PartialEq, Hash, Eq, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct User {
    /// User name.
    pub user: SharedStr,
    /// Database name.
    pub database: SharedStr,
}

impl std::fmt::Display for User {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.user, self.database)
    }
}
