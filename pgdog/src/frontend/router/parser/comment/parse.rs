use once_cell::sync::Lazy;
use regex::Regex;

use crate::backend::ShardingSchema;
use crate::config::database::Role;
use crate::frontend::RoutingComment;
use crate::frontend::router::parser::TransactionMarker;
use crate::frontend::router::sharding::{ShardOrLookup, lookup::shard_for_bare_key};

use super::super::{Error, Shard};

static DIRECTIVE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(
        r#"(?x)pgdog_(?:
            shard:\x20*        (?<shard>[0-9]+)
          | sharding_key:\x20* (?:
                "(?<double_quoted>[^"]*)"
              | '(?<single_quoted>[^']*)'
              | (?<bare>[0-9a-zA-Z-]+)
            )
          | role:\x20*         (?<role>\S*?)(?:\s|\*/|$)
          | txn_marker:\x20*   (?:
                "(?<txn_marker_double_quoted>[^"]*)"
              | '(?<txn_marker_single_quoted>[^']*)'
              | (?<txn_marker_bare>[0-9a-zA-Z_-]+(?:\s*,\s*[0-9a-zA-Z_-]+)*)(?:\s|\*/|$)
            )
          | lsn:\x20*          (?<lsn>[0-9a-fA-F]{1,8}/[0-9a-fA-F]{1,8})(?:\s|\*/|$)
        )"#,
    )
    .expect("valid routing directive regex")
});

pub(super) fn directives(comment: &str, schema: &ShardingSchema) -> Result<RoutingComment, Error> {
    let mut shard = None;
    let mut sharding_key = None;
    let mut role = None;
    let mut txn_marker = None;
    let mut lsn = None;

    // Keep the first match for each directive, regardless of their order.
    for caps in DIRECTIVE.captures_iter(comment) {
        let value = |name| caps.name(name).map(|m| m.as_str());
        shard = shard.or_else(|| value("shard"));
        sharding_key = sharding_key.or_else(|| {
            value("double_quoted")
                .or_else(|| value("single_quoted"))
                .or_else(|| value("bare"))
        });
        role = role.or_else(|| value("role"));
        txn_marker = txn_marker.or_else(|| {
            if let Some(bare) = value("txn_marker_bare") {
                return Some(bare.split(',').map(|marker| marker.trim().into()).collect());
            }
            value("txn_marker_double_quoted")
                .or_else(|| value("txn_marker_single_quoted"))
                .filter(|v| !v.is_empty())
                .map(|marker| vec![marker.into()])
        });
        lsn = lsn.or_else(|| value("lsn"));
    }

    let (role, label) = match role {
        Some("primary") => (Some(Role::Primary), None),
        Some("replica") => (Some(Role::Replica), None),
        Some("") | None => (None, None),
        Some(value) => (None, Some(value.to_owned())),
    };

    let shard = if let Some(key) = sharding_key {
        Some(match schema.schemas.get(Some(key.into())) {
            Some(schema) => ShardOrLookup::Shard(schema.shard().into()),
            None => shard_for_bare_key(key, schema, None)?,
        })
    } else {
        shard.map(|value| {
            ShardOrLookup::Shard(value.parse().map(Shard::Direct).unwrap_or(Shard::All))
        })
    };

    Ok(RoutingComment {
        shard,
        role,
        label,
        sharding_key: sharding_key.map(str::to_owned),
        lsn: lsn.and_then(|value| value.parse().ok()),
        txn_marker: txn_marker.map(TransactionMarker::new),
    })
}
