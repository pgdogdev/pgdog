use pgdog_config::users::PassthroughUser;
use pgdog_stats::User;

/// Access a database/user pair without cloning it.
pub(crate) trait UserKey {
    /// User name.
    fn user(&self) -> &str;

    /// Database name.
    fn database(&self) -> &str;
}

impl UserKey for (&str, &str) {
    fn user(&self) -> &str {
        self.0
    }

    fn database(&self) -> &str {
        self.1
    }
}

impl UserKey for (&String, &String) {
    fn user(&self) -> &str {
        self.0.as_str()
    }

    fn database(&self) -> &str {
        self.1.as_str()
    }
}

impl UserKey for (&str, Option<&str>) {
    fn user(&self) -> &str {
        self.0
    }

    fn database(&self) -> &str {
        self.1.unwrap_or(self.0)
    }
}

impl UserKey for &pgdog_config::User {
    fn user(&self) -> &str {
        &self.name
    }

    fn database(&self) -> &str {
        &self.database
    }
}

impl UserKey for &PassthroughUser<'_> {
    fn user(&self) -> &str {
        self.name
    }

    fn database(&self) -> &str {
        self.database
    }
}

impl UserKey for User {
    fn user(&self) -> &str {
        &self.user
    }

    fn database(&self) -> &str {
        &self.database
    }
}
