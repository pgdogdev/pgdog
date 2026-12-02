use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{User, users::PasswordKind};

#[derive(
    Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq, Ord, PartialOrd, JsonSchema,
)]
#[schemars(deny_unknown_fields)]
pub struct VirtualUser {
    /// User name provided by client at login.
    pub name: String,
    /// Actual connection pool user.
    pub virtual_of: String,
    /// Actual connection pool database.
    pub database: String,
    /// Password for the virtual user. If none set, the password
    /// of the real user is used.
    pub password: Option<String>,
    /// Passwords of the virtual user. If none set, passwords of the actual
    /// user are used.
    #[serde(default)]
    pub passwords: Vec<String>,
}

impl VirtualUser {
    /// Resolve the virtual user's client credentials from its overrides and the parent user.
    /// With neither override set, inherit all of the parent's credentials.
    pub fn hydrate(&self, parent: &User) -> Vec<PasswordKind> {
        if self.password.is_none() && self.passwords.is_empty() {
            return parent.passwords();
        }

        let passwords = if self.passwords.is_empty() {
            &parent.passwords
        } else {
            &self.passwords
        };
        let password = self
            .password
            .as_ref()
            .or(parent.password.as_ref())
            .filter(|password| !password.is_empty());

        passwords
            .iter()
            .chain(password)
            .cloned()
            .map(PasswordKind::Plain)
            .collect()
    }
}
