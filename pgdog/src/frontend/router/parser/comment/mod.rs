mod directive;
mod strip;

#[cfg(test)]
mod tests;

use std::ops::Range;

use crate::backend::ShardingSchema;

use super::Error;
use crate::frontend::RoutingComment;
pub(crate) use strip::{leading_block_comment, trailing_block_comment};

#[derive(Default, Debug, Clone)]
pub(crate) struct QueryAndComment<'a> {
    pub(crate) query: &'a str,
    #[cfg(test)]
    pub(crate) raw_comment: String,
    pub(in crate::frontend) comment: RoutingComment,
    /// Where the edge comments sit in the original query.
    pub(crate) spans: CommentSpans,
}

/// Byte ranges of the leading and trailing block comments in a query, so
/// their text can be read later without scanning the query again.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommentSpans {
    leading: Option<Range<usize>>,
    trailing: Option<Range<usize>>,
}

#[allow(dead_code)] // used by ee
impl CommentSpans {
    /// Leading comments, read from `query`: the string the spans were taken from.
    pub(crate) fn leading_comment<'a>(&self, query: &'a str) -> Option<&'a str> {
        query.get(self.leading.clone()?)
    }

    /// Trailing comments, read from `query`: the string the spans were taken from.
    pub(crate) fn trailing_comment<'a>(&self, query: &'a str) -> Option<&'a str> {
        query.get(self.trailing.clone()?)
    }
}

/// Byte range of `part` inside `query`. `part` must be a sub-slice of `query`,
/// as returned by the strip helpers.
fn span_of(query: &str, part: &str) -> Range<usize> {
    let start = part.as_ptr() as usize - query.as_ptr() as usize;
    debug_assert!(
        start + part.len() <= query.len(),
        "part is not inside query"
    );
    start..start + part.len()
}

/// Extract SQL C-style block comments from both the beginning and the end
/// of the query, returning the stripped query string and directives found
/// in either side. Leading takes precedence when both sides carry the same
/// directive (e.g. shard or role).
///
/// This algorithm uses a heuristic, and not the real Postgres parser, because the heuristic
/// is 2x faster and will work most of the time.
///
pub(crate) fn parse_edge_comment<'a>(
    query: &'a str,
    schema: &ShardingSchema,
) -> Result<QueryAndComment<'a>, Error> {
    let (after_leading, leading) = match leading_block_comment(query) {
        Some((rest, c)) => (rest, Some(c)),
        None => (query, None),
    };
    let (stripped, trailing) = match trailing_block_comment(after_leading) {
        Some((rest, c)) => (rest, Some(c)),
        None => (after_leading, None),
    };

    if leading.is_none() && trailing.is_none() {
        return Ok(QueryAndComment {
            query,
            ..Default::default()
        });
    }

    let spans = CommentSpans {
        leading: leading.map(|comment| span_of(query, comment)),
        trailing: trailing.map(|comment| span_of(query, comment)),
    };

    // Leading wins per-field: extract from leading first, then fill in any
    // fields the leading didn't provide from trailing.
    let mut comment = match leading {
        Some(c) => directive::parse(c, schema)?,
        None => RoutingComment::default(),
    };
    if let Some(c) = trailing {
        let tail = directive::parse(c, schema)?;
        comment.shard = comment.shard.or(tail.shard);
        comment.role = comment.role.or(tail.role);
        comment.label = comment.label.or(tail.label);
        comment.sharding_key = comment.sharding_key.or(tail.sharding_key);
        comment.lsn = comment.lsn.or(tail.lsn);
        comment.txn_id = comment.txn_id.or(tail.txn_id);
    }

    Ok(QueryAndComment {
        query: stripped,
        #[cfg(test)]
        raw_comment: match (leading, trailing) {
            (Some(l), Some(t)) => format!("{} {}", l, t),
            (Some(l), None) => l.to_string(),
            (None, Some(t)) => t.to_string(),
            (None, None) => String::new(),
        },
        comment,
        spans,
    })
}
