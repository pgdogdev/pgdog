use std::time::{Duration, SystemTime};

use google_cloud_auth::credentials::{AccessTokenCredentials, Builder};
use parking_lot::Mutex;

use crate::backend::{Error, pool::Address};

/// Scope that only allows logging into Cloud SQL.
const SQL_LOGIN_SCOPE: &str = "https://www.googleapis.com/auth/sqlservice.login";

/// `google-cloud-auth` doesn't expose token expiry, but it refreshes
/// tokens 4 minutes before they expire, so stay under that.
const TOKEN_LIFETIME: Duration = Duration::from_mins(3);

/// Shared by all pools so they reuse the library's token cache.
/// Cleared on error: the library stops refreshing after a permanent error.
static CREDENTIALS: Mutex<Option<AccessTokenCredentials>> = Mutex::new(None);

fn credentials() -> Result<AccessTokenCredentials, Error> {
    let mut guard = CREDENTIALS.lock();

    if let Some(credentials) = guard.as_ref() {
        return Ok(credentials.clone());
    }

    let credentials = Builder::default()
        .with_scopes([SQL_LOGIN_SCOPE])
        .build_access_token_credentials()
        .map_err(|error| {
            Error::GcpIamToken(format!(
                "failed to load Application Default Credentials: {}",
                error
            ))
        })?;
    *guard = Some(credentials.clone());

    Ok(credentials)
}

/// Fetch a GCP IAM access token for `addr`.
///
/// This is the raw fetcher passed to [`TokenCache::get_or_fetch`] and
/// called by the monitor's refresh loop. Callers should never invoke it
/// directly — go through [`TokenCache::global`] instead.
pub(crate) async fn token(addr: Address) -> Result<(String, SystemTime), Error> {
    let access_token = credentials()?.access_token().await.map_err(|error| {
        CREDENTIALS.lock().take();
        Error::GcpIamToken(format!(
            "failed to get access token for {}@{}:{}: {}",
            addr.user, addr.host, addr.port, error
        ))
    })?;

    Ok((access_token.token, expires_at()))
}

pub(crate) fn expires_at() -> SystemTime {
    SystemTime::now() + TOKEN_LIFETIME
}

/// Hardcode token expiration used by frontend token cache to 15min,
/// same as Azure. Google access tokens expire after an hour.
pub(crate) fn hardcoded_expires_at() -> SystemTime {
    SystemTime::now() + Duration::from_mins(15)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ServerAuth;

    #[tokio::test]
    #[ignore = "requires Google Application Default Credentials"]
    async fn test_token_from_application_default_credentials() {
        let addr = Address {
            host: "10.0.0.1".into(),
            port: 5432,
            postgres_database_name: "postgres".into(),
            user: "my-sa@my-project.iam".into(),
            server_auth: ServerAuth::GcpIam,
            ..Default::default()
        };

        let (token, expires_at) = token(addr).await.unwrap();

        assert!(!token.is_empty());
        assert!(expires_at > SystemTime::now());
    }
}
