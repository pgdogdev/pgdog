use derive_more::Display;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What to do with a read when no replica has reached the LSN from its `pgdog_lsn` comment.
#[derive(
    Serialize,
    Deserialize,
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    JsonSchema,
    Display,
)]
#[serde(rename_all = "snake_case")]
#[display(rename_all = "snake_case")]
pub enum LsnFallback {
    /// Send the read to the primary (default), ignoring `read_write_split` setting
    #[default]
    Primary,
    /// Fail the read, unless other settings enable primary for reads.
    Error,
}

/// Load balancer settings.
#[derive(
    Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[schemars(deny_unknown_fields)]
pub struct LoadBalancer {
    /// What to do with a read when no replica has reached the LSN from its `pgdog_lsn` comment.
    ///
    /// _Default:_ `primary`
    pub lsn_fallback: Option<LsnFallback>,
}

impl LoadBalancer {
    /// Merge settings together
    pub fn or(&self, fallback: &Self) -> Self {
        Self {
            lsn_fallback: self.lsn_fallback.or(fallback.lsn_fallback),
        }
    }

    pub fn lsn_fallback(&self) -> LsnFallback {
        self.lsn_fallback.unwrap_or_default()
    }
}

#[cfg(test)]
mod test {
    use crate::core::parse_toml;
    use crate::{Config, ConfigAndUsers, User, Users};

    use super::*;

    #[test]
    fn test_section_and_user_override() {
        let config = parse_toml::<Config>(
            r#"
[load_balancer]
lsn_fallback = "error"
"#,
        )
        .unwrap();
        assert!(config.unknown_fields.is_empty());

        let users = parse_toml::<Users>(
            r#"
[[users]]
name = "app"
database = "prod"

[users.load_balancer]
lsn_fallback = "primary"

[[users]]
name = "reports"
database = "prod"
"#,
        )
        .unwrap();
        assert!(users.unknown_fields.is_empty());

        let section = &config.value.load_balancer;
        assert_eq!(section.lsn_fallback(), LsnFallback::Error);

        let [app, reports] = users.value.users.as_slice() else {
            panic!("expected two users");
        };
        assert_eq!(
            app.load_balancer.or(section).lsn_fallback(),
            LsnFallback::Primary
        );
        assert_eq!(
            reports.load_balancer.or(section).lsn_fallback(),
            LsnFallback::Error
        );
    }

    #[test]
    fn test_default_is_primary() {
        let config = parse_toml::<Config>("").unwrap();
        assert_eq!(
            config.value.load_balancer.lsn_fallback(),
            LsnFallback::Primary
        );
    }

    #[test]
    fn test_unknown_keys_are_reported() {
        let config = parse_toml::<Config>(
            r#"
[load_balancer]
lsn_fallbak = "error"
"#,
        )
        .unwrap();
        assert_eq!(config.unknown_fields, vec!["load_balancer.lsn_fallbak"]);

        let users = parse_toml::<Users>(
            r#"
[[users]]
name = "app"
database = "prod"

[users.load_balancer]
lsn_fallbak = "error"
"#,
        )
        .unwrap();
        assert_eq!(
            users.unknown_fields,
            vec!["users.0.load_balancer.lsn_fallbak"]
        );
    }

    fn config_and_users(
        lsn_checks: bool,
        section: Option<LsnFallback>,
        user: Option<LsnFallback>,
    ) -> ConfigAndUsers {
        let mut config = ConfigAndUsers::default();
        if lsn_checks {
            config.config.general.lsn_check_delay = 0;
        }
        config.config.load_balancer.lsn_fallback = section;
        config.users.users.push(User {
            name: "app".into(),
            database: "prod".into(),
            password: Some("secret".into()),
            load_balancer: LoadBalancer { lsn_fallback: user },
            ..Default::default()
        });
        config
    }

    #[test]
    fn test_error_fallback_requires_lsn_checks() {
        use LsnFallback::*;

        for (lsn_checks, section, user, valid) in [
            (false, None, None, true),
            (false, Some(Primary), Some(Primary), true),
            (false, Some(Error), None, false),
            (false, Some(Error), Some(Primary), false),
            (false, None, Some(Error), false),
            (true, Some(Error), Some(Error), true),
        ] {
            let result = config_and_users(lsn_checks, section, user).check();
            assert_eq!(
                result.is_ok(),
                valid,
                "lsn_checks={lsn_checks} section={section:?} user={user:?}: {result:?}"
            );
        }
    }
}
