use crate::{
    config::config,
    frontend::{
        Command,
        router::parser::{
            Shard,
            route::{OverrideReason, ShardSource},
        },
    },
    net::{Format, messages::bind::Parameter, parameter::ParameterValue},
};

use super::Error;
use super::setup::*;

#[test]
fn test_set_pgdog_role_label() {
    let mut test = QueryParserTest::new().with_param("pgdog.role", "analytics");
    let command = test.execute(vec![Query::new("SELECT 1").into()]);
    assert_eq!(command.route().label.as_deref(), Some("analytics"));
}

#[test]
fn test_set_local_default_preserves_local() {
    let mut test = QueryParserTest::new();
    for sql in [
        "SET LOCAL statement_timeout TO DEFAULT",
        "SET LOCAL statement_timeout = DEFAULT; RESET lock_timeout",
    ] {
        let command = test.execute(vec![Query::new(sql).into()]);
        let Command::Set { params, .. } = command else {
            panic!("expected Command::Set, got {command:?}");
        };
        assert_eq!(params[0].name, "statement_timeout");
        assert_eq!(params[0].value, None);
        assert!(params[0].local);
        if let Some(reset) = params.get(1) {
            assert!(!reset.local);
        }
    }
}

#[test]
fn test_set_default_and_reset_remain_session_scoped() {
    let mut test = QueryParserTest::new();
    for sql in [
        "SET statement_timeout TO DEFAULT",
        "SET SESSION statement_timeout = DEFAULT",
        "RESET statement_timeout",
    ] {
        let command = test.execute(vec![Query::new(sql).into()]);
        let Command::Set { params, .. } = command else {
            panic!("expected Command::Set, got {command:?}");
        };
        assert_eq!(params.len(), 1);
        assert_eq!(params[0].name, "statement_timeout");
        assert_eq!(params[0].value, None);
        assert!(!params[0].local);
    }
}

#[test]
fn test_npgsql_reset_is_split() {
    for mut test in [
        QueryParserTest::new(),
        QueryParserTest::new_single_shard(&config()),
    ] {
        let command = test.execute(vec![Query::new(
            "SET SESSION AUTHORIZATION DEFAULT;RESET ALL;CLOSE ALL;UNLISTEN *;SELECT pg_advisory_unlock_all();DISCARD SEQUENCES;DISCARD TEMP",
        ).into()]);

        let Command::Split(queries) = command else {
            panic!("expected Npgsql reset batch to split, got {command:?}");
        };
        assert_eq!(
            queries,
            [
                "SET session_authorization TO DEFAULT",
                "RESET ALL",
                "CLOSE ALL",
                "UNLISTEN *",
                "SELECT pg_advisory_unlock_all()",
                "DISCARD SEQUENCES",
                "DISCARD TEMP",
            ],
        );
    }
}

#[test]
fn test_mixed_set_passthrough_in_session_mode() {
    let mut test = QueryParserTest::new_session_mode(&config());

    // In session mode, mixed SET + non-SET multi-statement queries must not be rejected.
    // This is the exact batch psqlODBC sends during connection startup (issue #1087).
    let command = test.execute(vec![
        Query::new("SET DateStyle='ISO';SET extra_float_digits = 2;show transaction_isolation")
            .into(),
    ]);
    assert!(
        matches!(command, Command::Query(_)),
        "expected Command::Query passthrough in session mode, got {command:#?}",
    );
}

#[test]
fn test_mixed_set_split_in_transaction_mode() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SET DateStyle='ISO'; show transaction_isolation").into(),
    ]);
    assert!(matches!(command, Command::Split(queries) if queries.len() == 2));
}

#[test]
fn test_mixed_set_multiple_queries_error() {
    let mut test = QueryParserTest::new();

    let result = test
        .try_execute(vec![
            Query::new("SET application_name TO 'test'; SELECT 1; SELECT 2;").into(),
        ])
        .unwrap_err();

    assert!(matches!(result, Error::MultiStatementSafety));
}

#[test]
fn test_mixed_set_reset_query_works() {
    let mut test = QueryParserTest::new();

    let command = test
        .execute(vec![
            Query::new("SET application_name TO 'test'; SELECT 1; RESET application_name; SHOW application_name;").into(),
        ]);

    assert!(matches!(command, Command::Split(queries) if queries.len() == 4));
}

#[test]
fn test_set_comment() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("/* pgdog_sharding_key: 1234 */ SET statement_timeout TO 1").into(),
    ]);

    assert!(
        matches!(command.clone(), Command::Set { ref params, ref route, ..} if params.len() == 1 && params[0].name == "statement_timeout" && !params[0].local && params[0].value == Some(ParameterValue::String("1".into())) && route.shard().is_direct()),
        "expected Command::Set, got {:#?}",
        command,
    );
}

#[test]
fn test_set_config_null_value() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SELECT set_config('lock_timeout', NULL, false)").into(),
    ]);

    match command {
        Command::Set {
            params, set_config, ..
        } => {
            assert_eq!(params.len(), 1);
            assert_eq!(params[0].name, "lock_timeout");
            assert_eq!(params[0].value, None);
            assert!(!params[0].local);
            assert!(set_config);
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_multi_statement() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SET statement_timeout TO 1; SET work_mem TO '64MB'").into(),
    ]);

    match command {
        Command::Set { ref params, .. } => {
            assert_eq!(params.len(), 2);
            assert_eq!(params[0].name, "statement_timeout");
            assert_eq!(params[0].value, Some(ParameterValue::String("1".into())));
            assert!(!params[0].local);
            assert_eq!(params[1].name, "work_mem");
            assert_eq!(params[1].value, Some(ParameterValue::String("64MB".into())));
            assert!(!params[1].local);
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_multi_statement_mixed_local() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SET statement_timeout TO 1; SET LOCAL work_mem TO '64MB'").into(),
    ]);

    match command {
        Command::Set { ref params, .. } => {
            assert_eq!(params.len(), 2);
            assert!(!params[0].local);
            assert!(params[1].local);
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_multi_statement_mixed_returns_split() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SET statement_timeout TO 1; SELECT 1").into(),
    ]);

    assert!(matches!(command, Command::Split(queries) if queries.len() == 2));
}

#[test]
fn test_multi_statement_no_set_falls_through() {
    let mut test = QueryParserTest::new_single_shard(&config());

    let command = test.execute(vec![Query::new("SELECT 1; SELECT 2").into()]);
    assert!(
        matches!(command, Command::Query(_)),
        "multi-statement without SET should fall through, got {command:#?}",
    );
}

#[test]
fn test_multi_statement_no_set_cross_shard_requires_transaction() {
    let mut test = QueryParserTest::new();

    let result = test
        .try_execute(vec![Query::new("SELECT 1; SELECT 2").into()])
        .unwrap_err();
    assert!(matches!(result, Error::MultiStatementSafety))
}

#[test]
fn test_set_multi_statement_with_timezone_interval() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new(
            "SET client_min_messages TO warning;SET TIME ZONE INTERVAL '+00:00' HOUR TO MINUTE",
        )
        .into(),
    ]);

    match command {
        Command::Set { ref params, .. } => {
            assert_eq!(params.len(), 2);
            assert_eq!(params[0].name, "client_min_messages");
            assert_eq!(
                params[0].value,
                Some(ParameterValue::String("warning".into()))
            );
            assert_eq!(params[1].name, "timezone");
            assert_eq!(
                params[1].value,
                Some(ParameterValue::String("+00:00".into()))
            );
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_transaction_level() {
    let mut test = QueryParserTest::new();

    for query in [
        "SET TRANSACTION SNAPSHOT '00000003-0000001B-1'",
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "set transaction isolation level repeatable read",
        "set transaction snapshot '00000003-0000001B-1'",
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        "SET SESSION CHARACTERISTICS AS TRANSACTION DEFERRABLE",
    ] {
        let command = test.execute(vec![Query::new(query).into()]);
        match &command {
            Command::Query(route) => {
                assert_eq!(
                    route.shard(),
                    &Shard::All,
                    "SET TRANSACTION should route to all shards for '{query}'"
                );
                assert!(
                    route.is_write(),
                    "SET TRANSACTION should be a write for '{query}'"
                );
            }
            _ => panic!("expected Command::Query for '{query}', got {command:#?}"),
        }
    }
}

#[test]
fn test_reset() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![Query::new("RESET statement_timeout").into()]);
    match &command {
        Command::Set { params, .. } => {
            assert_eq!(params.len(), 1);
            assert_eq!(params[0].name, "statement_timeout");
            assert_eq!(params[0].value, None);
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }

    let command = test.execute(vec![Query::new("RESET ALL").into()]);
    assert!(
        matches!(command, Command::ResetAll),
        "expected Command::ResetAll, got {command:#?}",
    );
}

#[test]
fn test_set_single_primary() {
    let mut test = QueryParserTest::new_single_primary(&config());
    let command = test.execute(vec![Query::new("SET statement_timeout TO 1").into()]);
    assert!(matches!(command, Command::Set { .. }));

    let mut config = (*config()).clone();
    config.config.general.query_parser = pgdog_config::QueryParserLevel::Off;

    let mut test = QueryParserTest::new_single_primary(&config);
    let command = test.execute(vec![Query::new("SET statement_timeout TO 1").into()]);
    match command {
        Command::Query(query) => assert_eq!(
            query.shard_with_priority().source(),
            &ShardSource::Override(OverrideReason::ParserDisabled)
        ),
        _ => panic!("expected Query, got {:?}", command),
    };
}

#[test]
fn test_single_shard_set() {
    let mut test = QueryParserTest::new_single_shard(&config());
    let command = test.execute(vec![Query::new("SET lock_timeout TO '1s'").into()]);

    match command {
        Command::Set { route, .. } => assert!(!route.is_cross_shard()),
        _ => panic!("not a set"),
    }
}

#[test]
fn test_set_config_bound_params() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Parse::named(
            "__test_set_config",
            "SELECT pg_catalog.set_config($1, $2, $3)",
        )
        .into(),
        Bind::new_params(
            "__test_set_config",
            &[
                Parameter::new(b"search_path"),
                Parameter::new(b""),
                Parameter::new(b"f"),
            ],
        )
        .into(),
        Execute::new().into(),
        Sync.into(),
    ]);

    match command {
        Command::Set {
            ref params,
            set_config,
            ..
        } => {
            assert_eq!(params.len(), 1);
            assert_eq!(params[0].name, "search_path");
            assert_eq!(params[0].value, Some(ParameterValue::String("".into())));
            assert!(!params[0].local);
            assert!(set_config);
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_config_bound_null_value() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Parse::named("__test_set_config_null", "SELECT set_config($1, $2, false)").into(),
        Bind::new_params(
            "__test_set_config_null",
            &[Parameter::new(b"lock_timeout"), Parameter::new_null()],
        )
        .into(),
        Execute::new().into(),
        Sync.into(),
    ]);

    match command {
        Command::Set { ref params, .. } => {
            assert_eq!(params[0].name, "lock_timeout");
            assert_eq!(params[0].value, None);
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_config_unresolvable_args_stay_a_query() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SELECT pg_catalog.set_config($1, $2, false)").into(),
    ]);

    assert!(
        matches!(command, Command::Query(_)),
        "expected Command::Query, got {command:#?}",
    );
    assert!(command.route().is_write());
}

#[test]
fn test_set_config_expression_stays_a_query() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Query::new("SELECT set_config('search_path', current_setting('search_path'), false)")
            .into(),
    ]);

    assert!(
        matches!(command, Command::Query(_)),
        "expected Command::Query, got {command:#?}",
    );
    assert!(command.route().is_write());
}

#[test]
fn test_set_config_bound_binary_is_local() {
    let mut test = QueryParserTest::new();

    let command = test.execute(vec![
        Parse::named("__test_set_config_bin", "SELECT set_config($1, $2, $3)").into(),
        Bind::new_params_codes(
            "__test_set_config_bin",
            &[
                Parameter::new(b"statement_timeout"),
                Parameter::new(b"1000"),
                Parameter::new(&[1]),
            ],
            &[Format::Text, Format::Text, Format::Binary],
        )
        .into(),
        Execute::new().into(),
        Sync.into(),
    ]);

    match command {
        Command::Set { ref params, .. } => {
            assert_eq!(params[0].name, "statement_timeout");
            assert_eq!(params[0].value, Some(ParameterValue::String("1000".into())));
            assert!(params[0].local, "binary true must be read as SET LOCAL");
        }
        _ => panic!("expected Command::Set, got {command:#?}"),
    }
}

#[test]
fn test_set_config_bound_non_utf8_stays_a_query() {
    let mut test = QueryParserTest::new();

    // set_config() takes text; what we can't read as text we can't track.
    let command = test.execute(vec![
        Parse::named(
            "__test_set_config_bytes",
            "SELECT set_config($1, $2, false)",
        )
        .into(),
        Bind::new_params(
            "__test_set_config_bytes",
            &[
                Parameter::new(b"search_path"),
                Parameter::new(&[0xff, 0xfe]),
            ],
        )
        .into(),
        Execute::new().into(),
        Sync.into(),
    ]);

    assert!(
        matches!(command, Command::Query(_)),
        "expected Command::Query, got {command:#?}",
    );
    assert!(command.route().is_write());
}
