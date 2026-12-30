use std::time::{Duration, SystemTime};

use azure_core::credentials::TokenCredential;
use azure_identity::WorkloadIdentityCredential;

use crate::backend::{Error, pool::Address};

/// Fetch a fresh Azure Workload Identity token for `addr`.
///
/// This is the raw fetcher passed to [`TokenCache::get_or_fetch`] and
/// called by the monitor's refresh loop. Callers should never invoke it
/// directly — go through [`TokenCache::global`] instead.
pub(crate) async fn token(addr: Address) -> Result<(String, SystemTime), Error> {
    let credential = WorkloadIdentityCredential::new(None).map_err(|error| {
        Error::AzureWorkloadIdentityToken(format!(
            "failed to build workload identity credential for {}@{}:{}: {}",
            addr.user, addr.host, addr.port, error
        ))
    })?;

    let access_token = credential
        .get_token(
            &["https://ossrdbms-aad.database.windows.net/.default"],
            None,
        )
        .await
        .map_err(|error| {
            Error::AzureWorkloadIdentityToken(format!(
                "failed to get Azure AD token for {}@{}:{}: {}",
                addr.user, addr.host, addr.port, error
            ))
        })?;

    let expires_at = SystemTime::from(access_token.expires_on);
    Ok((access_token.token.secret().to_string(), expires_at))
}

/// Hardcode token expiration used by frontend token cache to 15min.
/// Azure docs say their tokens expire after an hour, so this is conservatively secure
/// and won't cause a connection storm to validate it.
pub(crate) fn hardcoded_expires_at() -> SystemTime {
    SystemTime::now() + Duration::from_mins(15)
}

#[cfg(test)]
mod tests {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    use super::*;
    use crate::config::ServerAuth;
    use crate::test_utils::set_env_var;
    use pgdog_config::Role;

    #[tokio::test]
    #[ignore = "requires AKS environment with Workload Identity injection"]
    async fn test_token_contains_expected_query_fields() {
        let _azure_client_id = set_env_var("AZURE_CLIENT_ID", "EXAMPLE");
        let _azure_tenant_id = set_env_var("AZURE_TENANT_ID", "EXAMPLE");
        let _azure_token_file_path = set_env_var("AZURE_FEDERATED_TOKEN_FILE", "/tmp/example");

        let addr = Address {
            host: "my-awesome-db.postgres.database.azure.com".into(),
            port: 5432,
            postgres_database_name: "postgres".into(),
            user: "db_user".into(),
            passwords: vec![],
            database_number: 0,
            server_auth: ServerAuth::AzureWorkloadIdentity,
            server_iam_region: None,
            server_iam_assume_role: None,
            vault_path: Default::default(),
            vault_refresh_percent: None,
            configured_role: Role::Auto,
            ..Default::default()
        };

        let (b64_token, expires_at) = token(addr).await.unwrap();

        assert!(expires_at > std::time::SystemTime::now());

        let payload = b64_token
            .split('.')
            .nth(1)
            .map(|p| URL_SAFE_NO_PAD.decode(p))
            .transpose()
            .expect("invalid JWT format")
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .expect("failed to parse JWT payload as UTF-8 JSON");

        assert!(payload.contains("https://sts.windows.net/"));
        assert!(payload.contains("https://management.azure.com"));
        assert!(payload.contains("appid"));
    }
}
