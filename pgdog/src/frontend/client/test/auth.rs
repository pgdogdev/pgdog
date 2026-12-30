//! Client authentication tests.

use pgdog_config::{AuthType, PassthroughAuth};
use tokio::net::{TcpListener, TcpStream};

use crate::{
    config::{config, load_test, set},
    expect_message,
    frontend::Client,
    net::{
        Authentication, ErrorResponse, Parameters, Password, ProtocolVersion, Query, Stream,
        Terminate,
    },
    stats::logins::{LoginStats, LoginTimer},
};

use super::{
    SpawnedClient,
    test_client::{read_message, send_message},
};

/// Connect to the admin database and answer the plaintext password
/// request with the given password.
async fn login_admin(password: &str) -> SpawnedClient {
    let cfg = config();
    let mut params = Parameters::default();
    params.insert("user", cfg.config.admin.user.as_str());
    params.insert("database", cfg.config.admin.name.as_str());

    let mut client = SpawnedClient::new_with_login(params).await;

    // Both the admin and the passthrough branches request the password
    // in plaintext; what matters is what happens with the answer.
    let request = expect_message!(client.read().await, Authentication);
    assert!(matches!(request, Authentication::ClearTextPassword));

    client.send(Password::new_password(password)).await;
    client
}

/// Admin connections must be authenticated against the admin password even
/// when passthrough auth is enabled. Regression test for the passthrough
/// branch running first and accepting any password for the admin database.
#[tokio::test]
async fn test_admin_password_checked_with_passthrough_auth() {
    crate::logger();
    crate::config::load_test();

    let mut cfg = (*config()).clone();
    cfg.config.general.auth_type = AuthType::Plain;
    cfg.config.general.passthrough_auth = PassthroughAuth::EnabledPlain;
    cfg.config.admin.password = "admin-password".into();
    set(cfg).unwrap();

    // The wrong password is rejected instead of being passed through.
    let mut client = login_admin("not-the-admin-password").await;
    let error = ErrorResponse::try_from(client.read().await).unwrap();
    assert_eq!(error.code, "28000");
    client.join().await;

    // The correct password is accepted.
    let mut client = login_admin("admin-password").await;
    let response = expect_message!(client.read().await, Authentication);
    assert!(matches!(response, Authentication::Ok));
    client.read_until('Z').await;
    client.join().await;
}

/// A client that disconnects in the middle of the SCRAM exchange abandoned
/// its login. It must not be mistaken for one we rejected.
#[tokio::test]
async fn test_scram_disconnect_is_abandoned_login() {
    crate::logger();
    load_test();

    let mut cfg = (*config()).clone();
    cfg.config.general.auth_type = AuthType::Scram;
    set(cfg).unwrap();

    // The admin database doesn't need a server connection.
    let mut params = Parameters::default();
    params.insert("user", config().config.admin.user.as_str());
    params.insert("database", config().config.admin.name.as_str());

    let stats = LoginStats::new_test();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut conn = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, addr) = listener.accept().await.unwrap();

    let mut login_timer = LoginTimer::with_stats(stats);
    login_timer.engage();
    let login = tokio::spawn(Client::spawn(
        Stream::plain(stream, 4096),
        params,
        addr,
        config(),
        ProtocolVersion::V3_0,
        login_timer,
    ));

    let request = expect_message!(read_message(&mut conn).await, Authentication);
    assert!(matches!(request, Authentication::Sasl(_)));
    send_message(&mut conn, Password::sasl_initial("n,,n=,r=nonce")).await;
    let request = expect_message!(read_message(&mut conn).await, Authentication);
    assert!(matches!(request, Authentication::SaslContinue(_)));
    assert_eq!(stats.counts(), (1, 0, 0));

    drop(conn);

    assert!(login.await.unwrap().unwrap_err().disconnect());
    assert_eq!(stats.counts(), (0, 0, 1));
}

/// Wrong credentials get an explicit answer, so the login isn't abandoned.
#[tokio::test]
async fn test_rejected_login_is_not_abandoned() {
    crate::logger();
    load_test();

    let mut cfg = (*config()).clone();
    cfg.config.general.auth_type = AuthType::Plain;
    set(cfg).unwrap();

    let mut params = Parameters::default();
    params.insert("user", config().config.admin.user.as_str());
    params.insert("database", config().config.admin.name.as_str());

    let stats = LoginStats::new_test();
    let mut login_timer = LoginTimer::with_stats(stats);
    login_timer.engage();
    let mut client = SpawnedClient::new_with_login_timer(params, login_timer).await;

    client.read_until('R').await;
    client.send(Password::new_password("wrong")).await;
    let error = ErrorResponse::try_from(client.read().await).unwrap();
    assert_eq!(error.code, "28000");
    client.join().await;

    assert_eq!(stats.counts(), (0, 0, 0));
}

/// A login stops being in flight once it completes, even though the client
/// stays connected.
#[tokio::test]
async fn test_connected_client_is_not_login_in_flight() {
    crate::logger();
    load_test();

    let mut cfg = (*config()).clone();
    cfg.config.general.auth_type = AuthType::Trust;
    set(cfg).unwrap();
    crate::backend::databases::reload_from_existing();

    let mut params = Parameters::default();
    params.insert("user", "pgdog");
    params.insert("database", "pgdog");

    let stats = LoginStats::new_test();
    let mut login_timer = LoginTimer::with_stats(stats);
    login_timer.engage();
    let mut client = SpawnedClient::new_with_login_timer(params, login_timer).await;
    client.read_until('Z').await;

    // The first response proves the client is past login and in its main loop.
    client.send(Query::new("SELECT 1")).await;
    client.read_until('Z').await;
    assert_eq!(stats.counts(), (0, 1, 0));

    client.send(Terminate).await;
    client.join().await;
    assert_eq!(stats.counts(), (0, 1, 0));
}
