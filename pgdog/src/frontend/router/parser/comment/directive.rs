use once_cell::sync::Lazy;
use regex::Regex;

use crate::backend::ShardingSchema;
use crate::config::database::Role;
use crate::frontend::RoutingComment;
use crate::frontend::router::sharding::{ShardOrLookup, lookup::shard_for_bare_key};

use super::super::Error;
use super::super::Shard;

static DIRECTIVE: Lazy<Regex> = Lazy::new(|| {
    // In extended mode, \x20 matches a literal space after the colon.
    Regex::new(
        r#"(?x)pgdog_(?:
            shard:        \x20* (?<shard>[0-9]+)
          | sharding_key: \x20* (?:
                "(?<double>[^"]*)"
              | '(?<single>[^']*)'
              | (?<bare>[0-9a-zA-Z-]+)
            )
          | role: \x20* (?<role>\S*?) (?:\s|\*/|$)
          | txn_id: \x20* (?<txn_id>\S*?) (?:\s|\*/|$)
          | lsn:  \x20* (?<lsn>[0-9a-fA-F]{1,8}/[0-9a-fA-F]{1,8}) (?:\s|\*/|$)
        )"#,
    )
    .expect("valid directive regex")
});

pub(super) fn parse(comment: &str, schema: &ShardingSchema) -> Result<RoutingComment, Error> {
    let mut shard = None;
    let mut sharding_key = None;
    let mut role = None;
    let mut lsn = None;
    let mut txn_id = None;

    for cap in DIRECTIVE.captures_iter(comment) {
        if let Some(m) = cap.name("shard") {
            shard.get_or_insert(m.as_str());
        } else if let Some(m) = cap.name("role") {
            role.get_or_insert(m.as_str());
        } else if let Some(m) = cap.name("lsn") {
            lsn.get_or_insert(m.as_str());
        } else if let Some(m) = cap.name("txn_id").filter(|m| !m.is_empty()) {
            txn_id.get_or_insert(m.as_str());
        } else if let Some(m) = cap
            .name("double")
            .or_else(|| cap.name("single"))
            .or_else(|| cap.name("bare"))
        {
            sharding_key.get_or_insert(m.as_str());
        }
    }

    let (role, label) = match role {
        Some("primary") => (Some(Role::Primary), None),
        Some("replica") => (Some(Role::Replica), None),
        Some("") | None => (None, None),
        Some(value) => (None, Some(value.to_owned())),
    };

    // A sharding key takes precedence over an explicit shard in either order.
    let shard_or_lookup = if let Some(key) = sharding_key {
        Some(match schema.schemas.get(Some(key.into())) {
            Some(schema) => ShardOrLookup::Shard(schema.shard().into()),
            None => shard_for_bare_key(key, schema, None)?,
        })
    } else {
        shard.map(|value| {
            ShardOrLookup::Shard(
                value
                    .parse::<usize>()
                    .map(Shard::Direct)
                    .unwrap_or(Shard::All),
            )
        })
    };

    Ok(RoutingComment {
        shard: shard_or_lookup,
        role,
        label,
        sharding_key: sharding_key.map(str::to_owned),
        lsn: lsn.and_then(|value| value.parse().ok()),
        txn_id: txn_id.map(str::to_owned),
    })
}
