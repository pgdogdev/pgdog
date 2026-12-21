use pgdog_config::users::PassthroughUser;
use pgdog_stats::User;

/// Convert to a database/user pair.
pub(crate) trait ToUser {
    /// Perform the conversion.
    fn to_user(&self) -> User;
}

impl ToUser for (&str, &str) {
    fn to_user(&self) -> User {
        User {
            user: self.0.into(),
            database: self.1.into(),
        }
    }
}

impl ToUser for (&str, Option<&str>) {
    fn to_user(&self) -> User {
        User {
            user: self.0.into(),
            database: self.1.unwrap_or(self.0).into(),
        }
    }
}

impl ToUser for &pgdog_config::User {
    fn to_user(&self) -> User {
        User {
            user: self.name.as_str().into(),
            database: self.database.as_str().into(),
        }
    }
}

impl ToUser for &PassthroughUser<'_> {
    fn to_user(&self) -> User {
        User {
            user: self.name.into(),
            database: self.database.into(),
        }
    }
}
