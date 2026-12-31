use pgdog_config::SystemCatalogsBehavior;
use pgdog_stats::Lsn;

use crate::backend::ShardedTables;
use crate::backend::ShardingSchema;
use crate::config::database::Role;
use crate::frontend::router::sharding::ShardOrLookup;

use super::super::Shard;
use super::parse_edge_comment;

fn test_schema() -> ShardingSchema {
    ShardingSchema {
        shards: 2,
        tables: ShardedTables::new(vec![], vec![], false, SystemCatalogsBehavior::default()),
        ..Default::default()
    }
}

#[test]
fn test_txn_marker_directive() {
    let schema = test_schema();
    for (query, expected) in [
        ("/* pgdog_txn_marker: req42 */ SELECT 1", Some("req42")),
        ("SELECT 1 /*pgdog_txn_marker:A42*/", Some("A42")),
        ("/* pgdog_txn_marker: req-42 */ SELECT 1", Some("req-42")),
        ("/* pgdog_txn_marker: req_42 */ SELECT 1", Some("req_42")),
        ("/* pgdog_txn_marker: ,first */ SELECT 1", None),
        ("/* pgdog_txn_marker: first, */ SELECT 1", None),
        ("/* pgdog_txn_marker: first,,second */ SELECT 1", None),
        ("/* pgdog_txn_marker: first,req.42 */ SELECT 1", None),
        ("SELECT 1 /*pgdog_txn_marker:東京/a*b:c_1+=*/", None),
        (
            "SELECT 1 /*pgdog_txn_marker:'東京/a*b:c_1+=,req-42'*/",
            Some("東京/a*b:c_1+=,req-42"),
        ),
        (
            "/* pgdog_txn_marker: \"first, second\" */ SELECT 1",
            Some("first, second"),
        ),
        (
            "SELECT 1 /* pgdog_txn_marker: 'third fourth' */",
            Some("third fourth"),
        ),
        (
            "/* pgdog_txn_marker: first second */ SELECT 1",
            Some("first"),
        ),
        (
            "/* pgdog_txn_marker: first\tsecond */ SELECT 1",
            Some("first"),
        ),
        (
            "/* pgdog_txn_marker: first\nsecond */ SELECT 1",
            Some("first"),
        ),
        ("/* pgdog_txn_marker: */ SELECT 1", None),
        ("SELECT 1 /*pgdog_txn_marker:*/", None),
    ] {
        let result = parse_edge_comment(query, &schema).expect("valid query");
        assert_eq!(
            result.comment.txn_marker,
            expected.map(|marker| vec![marker.into()].into()),
            "{query}"
        );
    }
}

#[test]
fn test_bare_txn_marker_list() {
    let schema = test_schema();
    for markers in ["a1,B-2,c_3", "a1, B-2, c_3", "a1 , B-2 , c_3"] {
        let query = format!("SELECT 1 /*pgdog_txn_marker:{markers}*/");
        let result = parse_edge_comment(&query, &schema).expect("valid query");
        assert_eq!(
            result.comment.txn_marker.expect("markers").as_slice(),
            ["a1", "B-2", "c_3"]
        );
    }
}

#[test]
fn test_txn_marker_precedence() {
    let result = parse_edge_comment(
        "/* pgdog_txn_marker: a,b pgdog_role: replica pgdog_txn_marker: second */
         SELECT 1 /* pgdog_txn_marker: third pgdog_lsn: 0/1 */",
        &test_schema(),
    )
    .expect("valid directives");
    assert_eq!(
        result.comment.txn_marker.expect("markers").as_slice(),
        ["a", "b"]
    );
    assert_eq!(result.comment.role, Some(Role::Replica));
    assert_eq!(result.comment.lsn, Some(Lsn::from_u64(1)));
}

#[test]
fn test_lsn_directive() {
    let schema = test_schema();
    for query in [
        "/* pgdog_lsn: 0/16B6C50 */ SELECT 1",
        "SELECT 1 /* pgdog_lsn:0/16b6c50*/",
        "/* pgdog_role: replica */ SELECT 1 /* pgdog_lsn: 0/16B6C50 */",
        "/* pgdog_shard: 1 pgdog_lsn: 0/16B6C50 */ SELECT 1",
    ] {
        let result = parse_edge_comment(query, &schema).expect("valid directive");
        assert_eq!(result.query, "SELECT 1");
        assert_eq!(result.comment.lsn, Some(Lsn::from_u64(0x16B6C50)));
    }

    let result = parse_edge_comment("/* pgdog_lsn: FFFFFFFF/FFFFFFFF */ SELECT 1", &schema)
        .expect("valid maximum LSN");
    assert_eq!(result.comment.lsn, Some(Lsn::from_u64(u64::MAX)));
}

#[test]
fn test_leading_lsn_takes_precedence() {
    let result = parse_edge_comment(
        "/* pgdog_lsn: 1/0 */ SELECT 1 /* pgdog_lsn: 2/0 */",
        &test_schema(),
    )
    .expect("valid directives");
    assert_eq!(result.comment.lsn, Some(Lsn::from_u64(1 << 32)));
}

#[test]
fn test_invalid_or_missing_lsn_directive() {
    let schema = test_schema();
    for value in [
        "",
        "invalid",
        "0",
        "0/",
        "/0",
        "0/G",
        "0/1G",
        "0/1/2",
        "100000000/0",
        "0/100000000",
        "-1/0",
    ] {
        let query = format!("/* pgdog_lsn: {value} */ SELECT 1");
        let result = parse_edge_comment(&query, &schema).expect("invalid directive is ignored");
        assert_eq!(result.comment.lsn, None, "{value}");
    }
    let result = parse_edge_comment("SELECT 1", &schema).expect("valid query");
    assert_eq!(result.comment.lsn, None);
}

#[test]
fn test_sharding_key_values() {
    let schema = lookup_schema();
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    for (value, expected) in [
        ("123", "123"),
        ("user123", "user123"),
        (uuid, uuid),
        (r#""user with spaces""#, "user with spaces"),
        ("'another user'", "another user"),
        ("'pgdog_role: primary '", "pgdog_role: primary "),
        (r#""550e8400-e29b-41d4-a716-446655440000""#, uuid),
        ("'550e8400-e29b-41d4-a716-446655440000'", uuid),
        ("  abc-123  ", "abc-123"),
    ] {
        let query = format!("/* pgdog_sharding_key: {value} */ SELECT 1");
        let result = parse_edge_comment(&query, &schema).expect("valid sharding key");
        assert_eq!(result.comment.sharding_key.as_deref(), Some(expected));
        assert_eq!(result.comment.role, None);
        assert_eq!(result.comment.label, None);
    }
}

#[test]
fn test_mixed_directives_keep_first_values_and_prefer_key() {
    let schema = lookup_schema();
    for directives in [
        "pgdog_shard: 1 pgdog_sharding_key: 'org child' pgdog_role: replica pgdog_lsn: 1/0",
        "pgdog_lsn: 1/0 pgdog_role: replica pgdog_sharding_key: 'org child' pgdog_shard: 1",
    ] {
        let query = format!(
            "/* {directives} pgdog_role: analytics pgdog_lsn: 2/0 pgdog_sharding_key: other */ SELECT 1"
        );
        let result = parse_edge_comment(&query, &schema).expect("valid directives");
        assert_eq!(result.comment.role, Some(Role::Replica));
        assert_eq!(result.comment.label, None);
        assert_eq!(result.comment.lsn, Some(Lsn::from_u64(1 << 32)));
        assert_eq!(result.comment.sharding_key.as_deref(), Some("org child"));
        assert!(matches!(
            result.comment.shard,
            Some(ShardOrLookup::Lookup(_))
        ));
    }
}

#[test]
fn test_primary_role_detection() {
    let schema = test_schema();
    let query = "SELECT * FROM users /* pgdog_role: primary */";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(result.comment.role, Some(Role::Primary));
}

#[test]
fn test_role_and_shard_detection() {
    let schema = ShardingSchema {
        shards: 3,
        tables: ShardedTables::new(vec![], vec![], false, SystemCatalogsBehavior::default()),
        ..Default::default()
    };

    let query = "SELECT * FROM users /* pgdog_role: replica pgdog_shard: 2 */";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(
        result.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(2)))
    );
    assert_eq!(result.comment.role, Some(Role::Replica));
}

#[test]
fn test_replica_role_detection() {
    let schema = test_schema();
    let query = "SELECT * FROM users /* pgdog_role: replica */";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(result.comment.role, Some(Role::Replica));
}

#[test]
fn test_label_detection() {
    let schema = lookup_schema();
    for label in [
        "analytics",
        "primary-us",
        "replica_2",
        "eu/west",
        "a*b",
        "東京",
    ] {
        for query in [
            format!("/* pgdog_role: {label} */ SELECT 1"),
            format!("SELECT 1 /* pgdog_role:{label}*/"),
            format!("/* pgdog_role: {label}\tpgdog_shard: 1 */ SELECT 1"),
            format!("/* pgdog_role: {label} pgdog_sharding_key: 42 */ SELECT 1"),
        ] {
            let result = parse_edge_comment(&query, &schema).expect("valid label directive");
            assert_eq!(result.comment.role, None, "{query}");
            assert_eq!(result.comment.label.as_deref(), Some(label), "{query}");
        }
    }
}

#[test]
fn test_role_value_boundaries() {
    for (value, role, label) in [
        ("primary", Some(Role::Primary), None),
        ("replica", Some(Role::Replica), None),
        ("", None, None),
        ("analytics extra", None, Some("analytics")),
        ("analytics\nextra", None, Some("analytics")),
    ] {
        let query = format!("/* pgdog_role:{value}*/ SELECT 1");
        let result = parse_edge_comment(&query, &test_schema()).expect("valid directive");
        assert_eq!(result.comment.role, role);
        assert_eq!(result.comment.label.as_deref(), label);
    }
}

#[test]
fn test_leading_label_takes_precedence() {
    let result = parse_edge_comment(
        "/* pgdog_role: analytics */ SELECT 1 /* pgdog_role: reporting */",
        &test_schema(),
    )
    .expect("valid label directives");
    assert_eq!(result.comment.label.as_deref(), Some("analytics"));
}

#[test]
fn test_no_role_comment() {
    let schema = test_schema();
    let query = "SELECT * FROM users";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(result.comment.role, None);
}

#[test]
fn test_remove_comment_leading() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* hello */ SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* hello */");
}

#[test]
fn test_remove_comment_trailing() {
    let schema = test_schema();
    let qac = parse_edge_comment("SELECT 1 /* hello */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* hello */");
}

#[test]
fn test_remove_comment_no_surrounding_whitespace() {
    let schema = test_schema();
    let qac = parse_edge_comment("/*a*/SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/*a*/");

    let qac = parse_edge_comment("SELECT 1/*b*/", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/*b*/");
}

#[test]
fn test_remove_comment_none() {
    let schema = test_schema();
    assert_eq!(
        parse_edge_comment("SELECT 1", &schema).unwrap().raw_comment,
        ""
    );
    assert_eq!(parse_edge_comment("", &schema).unwrap().raw_comment, "");
    assert_eq!(parse_edge_comment("   ", &schema).unwrap().raw_comment, "");
}

#[test]
fn test_remove_comment_in_middle_not_matched() {
    let schema = test_schema();
    // Comment sandwiched between query content is not at the start or end
    // so the regex must not match it.
    assert_eq!(
        parse_edge_comment("SELECT /* inline */ 1", &schema)
            .unwrap()
            .raw_comment,
        ""
    );
    assert_eq!(
        parse_edge_comment("SELECT 1 /* a */ FROM t", &schema)
            .unwrap()
            .raw_comment,
        ""
    );
}

#[test]
fn test_remove_comment_multiline_block() {
    let schema = test_schema();
    let query = "/* line1\n line2\n line3 */ SELECT 1";
    let qac = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* line1\n line2\n line3 */");
}

#[test]
fn test_remove_comment_with_surrounding_newlines() {
    let schema = test_schema();
    let qac = parse_edge_comment("\n\t/* hi */\n SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* hi */");

    let qac = parse_edge_comment("SELECT 1\n /* hi */\n\t", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* hi */");
}

#[test]
fn test_remove_comment_only_comment() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* only */", &schema).unwrap();
    assert_eq!(qac.query, "");
    assert_eq!(qac.raw_comment, "/* only */");
}

#[test]
fn test_remove_comment_preserves_inner_content() {
    let schema = test_schema();
    let qac = parse_edge_comment("SELECT 'a/*b*/c' /* pgdog_shard: 1 */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 'a/*b*/c'");
    assert_eq!(qac.raw_comment, "/* pgdog_shard: 1 */");
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

#[test]
fn test_remove_comment_non_greedy() {
    let schema = test_schema();
    // Ensure the regex doesn't greedily span across two separate comments.
    let qac = parse_edge_comment("/* first */ SELECT /* mid */ 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT /* mid */ 1");
    assert_eq!(qac.raw_comment, "/* first */");

    let qac = parse_edge_comment("SELECT /* mid */ 1 /* last */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT /* mid */ 1");
    assert_eq!(qac.raw_comment, "/* last */");
}

#[test]
fn test_remove_comment_empty_body() {
    let schema = test_schema();
    let qac = parse_edge_comment("/**/ SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/**/");
}

#[test]
fn test_remove_comment_multiple_leading() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* a */ /* b */ SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a */ /* b */");

    let qac = parse_edge_comment("/* a *//* b */SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a *//* b */");

    let qac = parse_edge_comment("/* a */ /* pgdog_shard: 1 */ SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a */ /* pgdog_shard: 1 */");
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

#[test]
fn test_remove_comment_multiple_trailing() {
    let schema = test_schema();
    let qac = parse_edge_comment("SELECT 1 /* a */ /* b */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a */ /* b */");

    let qac = parse_edge_comment(
        "SELECT 1 /* pgdog_role: primary *//* pgdog_shard: 1 */",
        &schema,
    )
    .unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(
        qac.raw_comment,
        "/* pgdog_role: primary *//* pgdog_shard: 1 */"
    );
    assert_eq!(qac.comment.role, Some(Role::Primary));
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

#[test]
fn test_remove_comment_unterminated_leading() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* no end here SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "/* no end here SELECT 1");
    assert_eq!(qac.raw_comment, "");
}

#[test]
fn test_remove_comment_valid_then_unterminated() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* ok */ /* oops SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "/* oops SELECT 1");
    assert_eq!(qac.raw_comment, "/* ok */");
}

#[test]
fn test_remove_comment_trailing_interior_poison() {
    let schema = test_schema();
    // The final `*/` has no matching `/*` — the body of a would-be trailing
    // comment already contains a `*/`, so nothing is extracted.
    let qac = parse_edge_comment("SELECT /* a */ b */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT /* a */ b */");
    assert_eq!(qac.raw_comment, "");
}

#[test]
fn test_remove_comment_trailing_clean_after_poison() {
    let schema = test_schema();
    // A clean trailing comment should still be consumed even if an earlier
    // part of the query looks poisoned.
    let qac = parse_edge_comment("SELECT /* a */ b */ /* c */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT /* a */ b */");
    assert_eq!(qac.raw_comment, "/* c */");
}

#[test]
fn test_remove_comment_three_leading() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* a */ /* b */ /* c */ SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a */ /* b */ /* c */");
}

#[test]
fn test_remove_comment_three_trailing() {
    let schema = test_schema();
    let qac = parse_edge_comment("SELECT 1 /* a */ /* b */ /* c */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a */ /* b */ /* c */");
}

#[test]
fn test_strips_both_leading_and_trailing() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* lead */ SELECT 1 /* trail */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* lead */ /* trail */");
}

#[test]
fn test_strips_datadog_trailing_with_pgdog_leading() {
    let schema = test_schema();
    let qac = parse_edge_comment(
        "/* pgdog_shard: 0 */ SELECT 1 /*dddbs='postgres',dde='prod',traceparent='00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'*/",
        &schema,
    )
    .unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(0)))
    );
}

#[test]
fn test_strips_directive_in_trailing_with_leading_noise() {
    let schema = test_schema();
    let qac = parse_edge_comment(
        "/*traceparent='00-abc-01'*/ SELECT 1 /* pgdog_shard: 1 */",
        &schema,
    )
    .unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

#[test]
fn test_leading_wins_on_conflicting_shard() {
    let schema = test_schema();
    let qac = parse_edge_comment(
        "/* pgdog_shard: 0 */ SELECT 1 /* pgdog_shard: 1 */",
        &schema,
    )
    .unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(0)))
    );
}

#[test]
fn test_role_and_shard_split_across_sides() {
    let schema = test_schema();
    let qac = parse_edge_comment(
        "/* pgdog_role: primary */ SELECT 1 /* pgdog_shard: 1 */",
        &schema,
    )
    .unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.comment.role, Some(Role::Primary));
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

#[test]
fn test_strips_stacked_comments_on_both_sides() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* a */ /* b */ SELECT 1 /* c */ /* d */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* a */ /* b */ /* c */ /* d */");
}

#[test]
fn test_remove_comment_delimiter_only_input() {
    let schema = test_schema();
    let qac = parse_edge_comment("/*", &schema).unwrap();
    assert_eq!(qac.query, "/*");
    assert_eq!(qac.raw_comment, "");

    let qac = parse_edge_comment("*/", &schema).unwrap();
    assert_eq!(qac.query, "*/");
    assert_eq!(qac.raw_comment, "");
}

#[test]
fn test_remove_comment_directive_in_first_of_stack() {
    let schema = test_schema();
    let qac = parse_edge_comment("/* pgdog_shard: 1 */ /* noise */ SELECT 1", &schema).unwrap();
    assert_eq!(qac.query, "SELECT 1");
    assert_eq!(qac.raw_comment, "/* pgdog_shard: 1 */ /* noise */");
    assert_eq!(
        qac.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

#[test]
fn test_remove_comment_pgdog_directive() {
    let schema = test_schema();
    let qac = parse_edge_comment("SELECT * FROM users /* pgdog_role: primary */", &schema).unwrap();
    assert_eq!(qac.query, "SELECT * FROM users");
    assert_eq!(qac.raw_comment, "/* pgdog_role: primary */");
    assert_eq!(qac.comment.role, Some(Role::Primary));
}

#[test]
fn test_sharding_key_with_schema_name() {
    use crate::backend::replication::ShardedSchemas;
    use pgdog_config::sharding::ShardedSchema;

    let sales_schema = ShardedSchema {
        database: "test".to_string(),
        name: Some("sales".to_string()),
        shard: 1,
        all: false,
    };

    let schema = ShardingSchema {
        shards: 2,
        tables: ShardedTables::new(vec![], vec![], false, SystemCatalogsBehavior::default()),
        schemas: ShardedSchemas::new(vec![sales_schema]),
        ..Default::default()
    };

    let query = "SELECT * FROM users /* pgdog_sharding_key: sales pgdog_lsn: 1/0 */";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(result.comment.lsn, Some(Lsn::from_u64(1 << 32)));
    assert_eq!(
        result.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1)))
    );
}

fn lookup_schema() -> ShardingSchema {
    use crate::frontend::router::sharding::ShardedTable;
    use pgdog_config::DataType;

    ShardingSchema {
        shards: 3,
        tables: ShardedTables::new(
            vec![ShardedTable {
                database: "pgdog".into(),
                name: None,
                column: "organization_id".into(),
                data_type: DataType::Varchar,
                lookup_query: Some(
                    "SELECT COALESCE(parent_organization_id, id) FROM organizations WHERE id = $1"
                        .into(),
                ),
                ..Default::default()
            }],
            vec![],
            false,
            SystemCatalogsBehavior::default(),
        ),
        ..Default::default()
    }
}

#[test]
fn test_sharding_key_comment_misses_lookup_cache() {
    let schema = lookup_schema();
    let result = parse_edge_comment(
        "/* pgdog_sharding_key: 'org_child' pgdog_lsn: 1/0 */ SELECT 1",
        &schema,
    )
    .unwrap();
    assert_eq!(result.comment.lsn, Some(Lsn::from_u64(1 << 32)));

    match result.comment.shard {
        Some(ShardOrLookup::Lookup(pending)) => {
            assert_eq!(pending.value, "org_child");
            assert_eq!(pending.table.column, "organization_id");
            assert!(pending.query.contains("FROM organizations"));
        }
        other => panic!("expected pending lookup, got {:?}", other),
    }
}

#[test]
fn test_sharding_key_comment_translates_through_lookup() {
    use crate::frontend::router::sharding::{LookupTable, shard_value};
    use pgdog_config::DataType;

    let schema = lookup_schema();
    let key = LookupTable {
        schema: None,
        name: None,
        column: "organization_id".into(),
    };
    schema
        .tables
        .lookup_cache()
        .insert(key, "org_child".into(), "org_root".into());

    let result =
        parse_edge_comment("/* pgdog_sharding_key: 'org_child' */ SELECT 1", &schema).unwrap();

    let expected = shard_value("org_root", &DataType::Varchar, 3, &vec![], 0);
    assert_eq!(result.comment.shard, Some(ShardOrLookup::Shard(expected)));
}

#[test]
fn spans_locate_edge_comments() {
    use super::CommentSpans;

    let schema = test_schema();

    let query = "  /* a */ /* b */ SELECT 1 /* c */\n";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(result.spans.leading_comment(query), Some("/* a */ /* b */"));
    assert_eq!(result.spans.trailing_comment(query), Some("/* c */"));

    let query = "SELECT 1 /*module='M',op='o'*/ /*traceparent='00-abc'*/";
    let result = parse_edge_comment(query, &schema).unwrap();
    assert_eq!(result.spans.leading_comment(query), None);
    assert_eq!(
        result.spans.trailing_comment(query),
        Some("/*module='M',op='o'*/ /*traceparent='00-abc'*/")
    );

    let result = parse_edge_comment("SELECT 1", &schema).unwrap();
    assert_eq!(result.spans, CommentSpans::default());
}
