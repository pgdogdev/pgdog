//! Route-dependent SELECT rewrites.
//!
//! The cached AST stays in its base form so one statement can safely alternate
//! between direct and cross-shard execution. Cross-shard SQL is built from that
//! AST only after routing and cached independently from per-execution Bind values.

use super::Error;
use super::aggregate::{
    AggregatesRewrite, HelperKind, disjoint_distinct, groups_stay_on_one_shard,
    windows_stay_on_one_shard,
};
use super::distinct_on::{self, DistinctOnRewrite};
use super::group_by::{self, GroupByRewrite};
use super::having;
use super::offset::{self, OffsetPlan};
use super::order_by;
use crate::backend::ShardedTables;
use crate::backend::schema::Schema;
use crate::frontend::router::parser::{
    Aggregate, AggregateFunction, Function, HavingRewritePlan, OrderBy, aggregate::GroupByKey,
};
use crate::frontend::{ClientRequest, PreparedStatements};
use crate::net::{ProtocolMessage, RowDescription};
use pg_raw_parse::{Node, StmtList, make, nodes};
use pgdog_util::SharedStr;
use smallvec::SmallVec;
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AggregateHelper {
    pub(crate) target_column: usize,
    pub(crate) distinct: bool,
    pub(crate) kind: HelperKind,
    pub(crate) alias: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OrderByHelper {
    pub(crate) sort_position: usize,
    pub(crate) source: OrderBySource,
    pub(crate) alias: String,
    /// False when the SELECT list already has this unique name and we only
    /// remap the route. Those columns must stay in the client result.
    pub(crate) injected: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OrderBySource {
    Column(String),
    Vector(String),
}

impl OrderByHelper {
    fn matches(&self, order_by: &OrderBy) -> bool {
        match (&self.source, order_by) {
            (OrderBySource::Column(source), OrderBy::AscColumn(column, _))
            | (OrderBySource::Column(source), OrderBy::DescColumn(column, _))
            | (OrderBySource::Vector(source), OrderBy::AscVectorL2Column(column, _)) => {
                source == column
            }
            _ => false,
        }
    }
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct ProjectionRewritePlan {
    pub(crate) aggregate_helpers: Vec<AggregateHelper>,
    pub(crate) order_by_helpers: Vec<OrderByHelper>,
    pub(crate) having: Option<Box<HavingRewriteResult>>,
    pub(crate) group_by: Option<Box<GroupByRewrite>>,
    pub(crate) distinct_on: Option<Box<DistinctOnRewrite>>,
    /// SELECT list positions of `DISTINCT` aggregates over the sharding key.
    /// Shards never share a key, so these merge like the plain aggregate.
    pub(crate) disjoint_distinct: Positions,
    /// `GROUP BY` includes the sharding key, so each shard returns complete
    /// groups and there is nothing to merge.
    pub(crate) groups_on_one_shard: bool,
    /// The aggregate including hidden `ORDER BY` aggregates, when neither
    /// HAVING nor GROUP BY rewrites carry one.
    pub(crate) sort_aggregate: Option<Box<Aggregate>>,
}

/// What a query with complete groups on every shard has to merge.
static NOTHING_TO_MERGE: Aggregate = Aggregate::empty();

/// A set of SELECT list positions, kept in one word so that a plan
/// carrying none costs no allocation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Positions(u64);

impl Positions {
    /// Positions past the last bit are never in the set.
    fn bit(position: usize) -> Option<u64> {
        1u64.checked_shl(u32::try_from(position).ok()?)
    }

    pub(crate) fn contains(self, position: usize) -> bool {
        Self::bit(position).is_some_and(|bit| self.0 & bit != 0)
    }

    pub(crate) fn is_empty(self) -> bool {
        self.0 == 0
    }
}

impl FromIterator<usize> for Positions {
    fn from_iter<I: IntoIterator<Item = usize>>(positions: I) -> Self {
        Self(
            positions
                .into_iter()
                .filter_map(Self::bit)
                .fold(0, |set, bit| set | bit),
        )
    }
}

/// The filter and aggregate metadata produced by rewriting a HAVING query.
#[derive(Debug, PartialEq)]
pub(crate) struct HavingRewriteResult {
    rewrite: HavingRewritePlan,
    aggregate: Aggregate,
}

impl HavingRewriteResult {
    pub(crate) fn new(rewrite: HavingRewritePlan, aggregate: Aggregate) -> Self {
        Self { rewrite, aggregate }
    }

    pub(crate) fn rewrite(&self) -> &HavingRewritePlan {
        &self.rewrite
    }

    pub(crate) fn hidden_aliases(&self) -> &[String] {
        self.rewrite.hidden_aliases()
    }

    pub(crate) fn aggregate(&self) -> &Aggregate {
        &self.aggregate
    }
}

impl ProjectionRewritePlan {
    pub(crate) fn is_noop(&self) -> bool {
        self.aggregate_helpers.is_empty()
            && self.order_by_helpers.is_empty()
            && self.having.is_none()
            && self.group_by.is_none()
            && self.distinct_on.is_none()
            && self.disjoint_distinct.is_empty()
            && !self.groups_on_one_shard
    }

    /// The aggregate of the rewritten query, if it differs from the client's.
    pub(crate) fn aggregate(&self) -> Option<&Aggregate> {
        if self.groups_on_one_shard {
            return Some(&NOTHING_TO_MERGE);
        }
        self.having
            .as_deref()
            .map(HavingRewriteResult::aggregate)
            .or_else(|| self.group_by.as_deref().map(GroupByRewrite::aggregate))
            .or(self.sort_aggregate.as_deref())
    }

    pub(crate) fn drop_columns(&self, row_description: &RowDescription) -> BTreeSet<usize> {
        self.aggregate_helpers
            .iter()
            .map(|helper| helper.alias.as_str())
            .chain(
                self.order_by_helpers
                    .iter()
                    .filter(|helper| helper.injected)
                    .map(|helper| helper.alias.as_str()),
            )
            .chain(
                self.having
                    .iter()
                    .flat_map(|plan| plan.hidden_aliases().iter().map(String::as_str)),
            )
            .chain(
                self.group_by
                    .iter()
                    .flat_map(|plan| plan.aliases().iter().map(String::as_str)),
            )
            .chain(self.distinct_on.iter().flat_map(|plan| plan.aliases()))
            .filter_map(|alias| row_description.field_index(alias))
            .collect()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PostRouteRewrite {
    sql: SharedStr,
    plan: Option<Arc<ProjectionRewritePlan>>,
}

pub(crate) fn finalize_after_route(
    request: &mut ClientRequest,
    schema: &Schema,
    tables: &ShardedTables,
    offset_plan: Option<&OffsetPlan>,
) -> Result<(), Error> {
    if !request.route().is_cross_shard() {
        return Ok(());
    }

    let Some(ast) = request.ast.as_ref() else {
        return Ok(());
    };
    let rewrite_offset = offset_plan.is_some_and(|plan| !plan.prepare_execute);
    let Some(rewrite) = ast
        .post_route_rewrite
        .get_or_try_init(|| build(&ast.ast, schema, tables, rewrite_offset))?
    else {
        return Ok(());
    };
    let base_name = request.messages.iter().find_map(|message| match message {
        ProtocolMessage::Parse(parse) if !parse.anonymous() => Some(parse.name()),
        ProtocolMessage::Bind(bind) if !bind.anonymous() => Some(bind.statement()),
        ProtocolMessage::Describe(describe) if describe.is_statement() && !describe.anonymous() => {
            Some(describe.statement())
        }
        _ => None,
    });
    let variant =
        base_name.and_then(|name| PreparedStatements::cross_shard_variant(name, &rewrite.sql));

    for message in &mut request.messages {
        match message {
            ProtocolMessage::Query(query) => query.set_query(&rewrite.sql),
            ProtocolMessage::Parse(parse) => {
                parse.set_query(&rewrite.sql);
                if let Some(variant) = &variant {
                    parse.rename(variant);
                }
            }
            ProtocolMessage::Bind(bind) => {
                if let Some(variant) = &variant {
                    bind.rename(variant);
                }
            }
            ProtocolMessage::Describe(describe) if describe.is_statement() => {
                if let Some(variant) = &variant {
                    describe.rename(variant);
                }
            }
            _ => {}
        }
    }
    // Parse/Describe-only requests must keep the saved anonymous Parse in its
    // base form; the later Bind/Execute request will finalize its injected copy.
    if request.is_executable()
        && let Some(parse) = request.last_parse.as_mut()
    {
        parse.set_query(&rewrite.sql);
    }
    // The merged groups of one statement are filtered with one internal query.
    if rewrite
        .plan
        .as_ref()
        .is_some_and(|plan| plan.having.is_some())
        && request
            .messages
            .iter()
            .filter(|message| matches!(message, ProtocolMessage::Execute(_)))
            .count()
            > 1
    {
        return Err(Error::UnsupportedHaving(
            "pipelined statements are unsupported",
        ));
    }
    if let Some(plan) = &rewrite.plan
        && let Some(route) = request.route.as_mut()
    {
        route.projection_rewrite_plan = Some(Arc::clone(plan));
        let mut order_by = route.order_by().to_vec();
        for helper in &plan.order_by_helpers {
            // Prefer the structural position. The source fallback handles a
            // bind-dependent vector sort omitted from this execution's route.
            let position = order_by
                .get(helper.sort_position)
                .filter(|sort| helper.matches(sort))
                .map(|_| helper.sort_position)
                .or_else(|| order_by.iter().position(|sort| helper.matches(sort)));
            let Some(sort) = position.and_then(|position| order_by.get_mut(position)) else {
                continue;
            };
            let nulls = sort.nulls();
            *sort = if sort.asc() {
                OrderBy::AscColumn(helper.alias.clone(), nulls)
            } else {
                OrderBy::DescColumn(helper.alias.clone(), nulls)
            };
        }
        route.set_order_by(order_by);
    }

    Ok(())
}

/// Query shapes that would return wrong rows once HAVING moves after the merge.
fn unsupported_with_having(select: &nodes::SelectStmt, schema: &Schema) -> Option<&'static str> {
    // Aggregates are merged by SELECT list position, which star expansion shifts.
    if expands_star(select) {
        return Some("SELECT * is unsupported");
    }
    // Only whole aggregate calls are merged; an expression over them keeps one shard's value.
    let wraps_aggregate = select.target_list().iter().any(|target| {
        order_by::contains_aggregate(target.val(), schema)
            && !Function::try_from(target.val())
                .is_ok_and(|function| AggregateFunction::from_name(function.name, schema).is_some())
    });
    if wraps_aggregate {
        return Some("expressions over aggregates in the SELECT list are unsupported");
    }
    // Only whole-row DISTINCT is applied after the filter.
    if !matches!(select.distinct_clause().first(), None | Some(Node::None)) {
        return Some("DISTINCT ON is unsupported");
    }
    None
}

/// Whether shards would page their own partial groups, which keeps the wrong ones.
pub(crate) fn pages_merged_groups(select: &nodes::SelectStmt, aggregate: &Aggregate) -> bool {
    !aggregate.targets().is_empty()
        && !select.group_clause().is_empty()
        && (!matches!(select.limit_count(), Node::None)
            || !matches!(select.limit_offset(), Node::None))
}

fn build(
    ast: &StmtList,
    schema: &Schema,
    tables: &ShardedTables,
    rewrite_offset: bool,
) -> Result<Option<PostRouteRewrite>, Error> {
    let Some(Node::SelectStmt(select)) = ast.stmts().next() else {
        return Ok(None);
    };
    // Each shard runs window functions over its own rows only.
    if !windows_stay_on_one_shard(select, schema, tables) {
        return Err(Error::UnsupportedWindowFunction);
    }
    // Shards return complete groups: aggregates and HAVING are final as each
    // shard computed them, and PgDog only sorts and pages the rows.
    let groups_on_one_shard = groups_stay_on_one_shard(select, schema, tables);
    // Otherwise HAVING has to wait until PgDog has merged the groups.
    let has_having = !groups_on_one_shard && !matches!(select.having_clause(), Node::None);
    if has_having && let Some(reason) = unsupported_with_having(select, schema) {
        return Err(Error::UnsupportedHaving(reason));
    }
    // Shards page their own rows, so PgDog pages the merged ones again and
    // needs the values to do it.
    if let Some(reason) = offset::unsupported_limit(select) {
        return Err(Error::UnsupportedLimit(reason));
    }

    // A computed sort key gets a helper column, which isn't merged. Each shard
    // runs an aggregate only on its own rows, e.g. Shard A counts 2 rows and
    // Shard B counts 3, so a helper `count(*)` would sort by 2 instead of 5.
    // ORDER BY aggregates are added as hidden SELECT-list entries instead and
    // merged like visible ones. DISTINCT can't take a helper column, as it
    // would change which rows are distinct. With complete groups on every
    // shard nothing is merged, so the helper already holds the final value.
    let mut hidden_sort_aggregates = SmallVec::<[usize; 2]>::new();
    for (sort_position, sort_by) in select.sort_clause().iter().enumerate() {
        let sort_key = sort_by.node();
        if !order_by::is_computed_sort_key(sort_key) {
            continue;
        }
        if !select.distinct_clause().is_empty() {
            return Err(Error::OrderByExpressionUnsupported);
        }
        if groups_on_one_shard || !order_by::contains_aggregate(sort_key, schema) {
            continue;
        }
        // Expressions over aggregates aren't merged. HAVING merges through its
        // own rewrite, and star expansion shifts SELECT-list positions.
        if has_having || expands_star(select) || !order_by::is_aggregate_call(sort_key, schema) {
            return Err(Error::OrderByExpressionUnsupported);
        }
        hidden_sort_aggregates.push(sort_position);
    }
    // Checked on the client's SELECT list, before hidden columns join it.
    let sort_checked = order_by::checked_in_select_list(select);
    let with_hidden_sort_aggregates = (!hidden_sort_aggregates.is_empty()).then(|| {
        make::owned(|mem| {
            let mut select = mem.make_unique(select);
            order_by::append_hidden_aggregates(&mut select.as_mut(), mem, &hidden_sort_aggregates);
            select
        })
    });
    let select: &nodes::SelectStmt = with_hidden_sort_aggregates.as_deref().unwrap_or(select);

    // HAVING classifies the GROUP BY keys in its own rewrite.
    // Kept on the stack: this runs for every cross-shard SELECT.
    let group_keys: SmallVec<[GroupByKey; 4]> = if has_having || groups_on_one_shard {
        SmallVec::new()
    } else {
        GroupByKey::parse(select, schema).collect()
    };
    let aggregate = if has_having || groups_on_one_shard {
        None
    } else {
        let aggregate = Aggregate::with_keys(select, schema, group_keys.iter().copied());
        if aggregate.targets().is_empty()
            && select.group_clause().is_empty()
            && select.sort_clause().is_empty()
            && !rewrite_offset
            && !distinct_on::is_distinct_on(select)
        {
            return Ok(None);
        }
        Some(aggregate)
    };
    // Shards return every group; PgDog applies LIMIT and OFFSET after the merge.
    let remove_limit = aggregate
        .as_ref()
        .is_some_and(|aggregate| pages_merged_groups(select, aggregate));
    // Complete groups are paged like plain rows: each shard returns its first
    // LIMIT + OFFSET groups, which include every group the client gets. A LIMIT
    // alone is sent as it is. The route holds the values PgDog pages with.
    let page_on_shards =
        rewrite_offset || (groups_on_one_shard && !matches!(select.limit_offset(), Node::None));
    // PgDog merges groups in a hash table and sorts them again, so shards needn't
    // sort them, unless they still page the groups. DISTINCT ON keys must lead
    // the ORDER BY.
    let unsorted_on_shards = (has_having
        || aggregate
            .as_ref()
            .is_some_and(|aggregate| !aggregate.is_empty()))
        && !select.sort_clause().is_empty()
        && (has_having
            || remove_limit
            || (matches!(select.limit_count(), Node::None)
                && matches!(select.limit_offset(), Node::None)))
        && !distinct_on::is_distinct_on(select)
        && sort_checked;

    let mut plan = ProjectionRewritePlan {
        disjoint_distinct: if groups_on_one_shard {
            Positions::default()
        } else {
            disjoint_distinct(select, tables)
        },
        groups_on_one_shard,
        ..Default::default()
    };
    let rewritten = make::try_owned(|mem| {
        let mut select = mem.make_unique(select);
        if has_having {
            let (having, group_by) = having::rewrite_select(&mut select.as_mut(), mem, schema)?;
            // The rewrite has a position for every GROUP BY item, so unrelated
            // groups are never merged together.
            let rewritten_aggregate =
                Aggregate::with_keys(&select, schema, []).with_group_by(group_by);
            if rewritten_aggregate.targets().is_empty() {
                return Err(Error::UnsupportedHaving(
                    "at least one aggregate function is required",
                ));
            }
            plan.having = Some(Box::new(HavingRewriteResult::new(
                having,
                rewritten_aggregate,
            )));
        } else if let Some(aggregate) = &aggregate {
            plan.group_by =
                group_by::rewrite_select(&mut select, mem, aggregate, &group_keys)?.map(Box::new);
            // The route merges the client's aggregate otherwise, which lacks
            // the hidden ORDER BY aggregates.
            if !hidden_sort_aggregates.is_empty() && plan.group_by.is_none() {
                plan.sort_aggregate = Some(Box::new(aggregate.clone()));
            }
        }
        let aggregate = plan
            .aggregate()
            .or(aggregate.as_ref())
            .expect("non-HAVING aggregate parsed before projection rewrite");
        let merges_aggregates = !aggregate.is_empty();
        if merges_aggregates {
            let aggregate_plan = AggregatesRewrite::rewrite_select(
                &mut select.as_mut(),
                mem,
                aggregate,
                plan.disjoint_distinct,
            );
            plan.aggregate_helpers = aggregate_plan.aggregate_helpers;
        }
        order_by::rewrite_select(
            &mut select.as_mut(),
            mem,
            &mut plan,
            &hidden_sort_aggregates,
        );
        plan.distinct_on =
            distinct_on::rewrite_select(&mut select.as_mut(), mem, schema, merges_aggregates)?
                .map(Box::new);
        // After the sort keys were projected, which reads them.
        if unsorted_on_shards {
            select.as_mut().sort_clause_mut().replace(mem.cast_empty());
        }
        if remove_limit {
            offset::remove_select(&mut select.as_mut(), mem);
        } else if page_on_shards && !has_having {
            offset::rewrite_select(&mut select.as_mut(), mem);
        }
        Ok::<_, Error>(select)
    })?;
    if plan.is_noop() && !page_on_shards && !remove_limit && !unsorted_on_shards {
        return Ok(None);
    }
    let sql: SharedStr = pg_raw_parse::deparse(&*rewritten)?.as_str().into();
    let plan = (!plan.is_noop()).then(|| Arc::new(plan));

    Ok(Some(PostRouteRewrite { sql, plan }))
}

pub(super) fn column_name(column: &nodes::ColumnRef) -> Option<&str> {
    column
        .fields()
        .into_iter()
        .next_back()
        .and_then(Node::as_str)
}

pub(super) fn expands_star(select: &nodes::SelectStmt) -> bool {
    select
        .target_list()
        .iter()
        .any(|target| match target.val() {
            Node::ColumnRef(column) => is_star(column),
            Node::A_Indirection(indirection) => matches!(
                indirection.indirection().into_iter().next_back(),
                Some(Node::A_Star(_))
            ),
            _ => false,
        })
}

pub(super) fn is_star(column: &nodes::ColumnRef) -> bool {
    matches!(
        column.fields().into_iter().next_back(),
        Some(Node::A_Star(_))
    )
}

pub(super) fn target_output_name(target: &nodes::ResTarget) -> Option<&str> {
    if let Some(alias) = target.name() {
        return Some(alias);
    }
    match target.val() {
        Node::ColumnRef(column) if !is_star(column) => column_name(column),
        _ => None,
    }
}

/// Names for hidden columns, `{prefix}0`, `{prefix}1`, ..., skipping any
/// name the client's SELECT list already uses.
pub(super) struct HiddenAliases {
    prefix: &'static str,
    taken: HashSet<String>,
    next: usize,
}

impl HiddenAliases {
    pub(super) fn new<'t>(
        prefix: &'static str,
        targets: impl IntoIterator<Item = &'t nodes::ResTarget>,
    ) -> Self {
        Self {
            prefix,
            taken: targets
                .into_iter()
                .filter_map(|target| target_output_name(target).map(str::to_owned))
                .collect(),
            next: 0,
        }
    }

    pub(super) fn next_alias(&mut self) -> String {
        loop {
            let alias = format!("{}{}", self.prefix, self.next);
            self.next += 1;
            if self.taken.insert(alias.clone()) {
                return alias;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::backend::schema::relation::Relation;
    use crate::frontend::router::sharding::ShardedTable;

    #[test]
    fn positions_past_the_last_bit_are_not_in_the_set() {
        let positions = Positions::from_iter([0, 63, 64, usize::MAX]);

        assert!(positions.contains(0));
        assert!(positions.contains(63));
        assert!(!positions.contains(1));
        assert!(!positions.contains(64));
        assert!(!positions.contains(usize::MAX));
        assert!(!positions.is_empty());
        assert!(Positions::from_iter([64]).is_empty());
    }

    #[test]
    fn distinct_aggregates_on_sharding_key_are_planned() {
        let tables = ShardedTables::from(
            [ShardedTable {
                name: Some("items".into()),
                column: "id".into(),
                ..Default::default()
            }]
            .as_slice(),
        );

        // (query, sharded tables, SELECT list positions that merge as the plain aggregate)
        for (sql, tables, expected) in [
            ("SELECT count(DISTINCT id) FROM items", &tables, vec![0]),
            (
                "SELECT value, count(DISTINCT id) FROM items GROUP BY value HAVING count(*) > 1",
                &tables,
                vec![1],
            ),
            (
                "SELECT sum(DISTINCT id), avg(DISTINCT id) FROM items",
                &tables,
                vec![0, 1],
            ),
            ("SELECT count(DISTINCT value) FROM items", &tables, vec![]),
            ("SELECT stddev(DISTINCT id) FROM items", &tables, vec![]),
            (
                "SELECT count(DISTINCT id) FROM items",
                &ShardedTables::default(),
                vec![],
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &Schema::default(), tables, false).unwrap();
            let marked = rewrite
                .as_ref()
                .and_then(|rewrite| rewrite.plan.as_deref())
                .map(|plan| plan.disjoint_distinct)
                .unwrap_or_default();
            assert_eq!(marked, Positions::from_iter(expected), "{sql}");
        }
    }

    #[test]
    fn distinct_on_keys_are_columns_of_the_shard_rows() {
        use super::distinct_on::DistinctColumn::{Hidden, Index, Name};

        let hidden = |position: usize| Hidden(format!("__pgdog_distinct_on_col{position}"));

        // (query, shard query, key columns)
        for (sql, shard_sql, columns) in [
            // The key isn't selected. The sort helper has it.
            (
                "SELECT DISTINCT ON (a.id) a.title FROM a JOIN b ON b.a_id = a.id ORDER BY a.id",
                "SELECT DISTINCT ON (a.id) a.title, a.id AS __pgdog_order_col0 \
                 FROM a JOIN b ON b.a_id = a.id ORDER BY a.id",
                vec![Name("__pgdog_order_col0".into())],
            ),
            // The key is selected under another name.
            (
                "SELECT DISTINCT ON (a.id) a.id AS a_id, a.title FROM a JOIN b ON b.a_id = a.id",
                "SELECT DISTINCT ON (a.id) a.id AS a_id, a.title FROM a JOIN b ON b.a_id = a.id",
                vec![Name("a_id".into())],
            ),
            // Not selected and not sorted by.
            (
                "SELECT DISTINCT ON (a.id) a.title FROM a JOIN b ON b.a_id = a.id",
                "SELECT DISTINCT ON (a.id) a.title, a.id AS __pgdog_distinct_on_col0 \
                 FROM a JOIN b ON b.a_id = a.id",
                vec![hidden(0)],
            ),
            // Another table's column has the key's name.
            (
                "SELECT DISTINCT ON (a.id) b.id, a.title FROM a JOIN b ON b.a_id = a.id",
                "SELECT DISTINCT ON (a.id) b.id, a.title, a.id AS __pgdog_distinct_on_col0 \
                 FROM a JOIN b ON b.a_id = a.id",
                vec![hidden(0)],
            ),
            // An expression, a SELECT list position and a selected column.
            (
                "SELECT DISTINCT ON (lower(title), 2, id) id, region FROM a",
                "SELECT DISTINCT ON (lower(title), 2, id) id, region, \
                 lower(title) AS __pgdog_distinct_on_col0 FROM a",
                vec![hidden(0), Index(1), Name("id".into())],
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
                .unwrap()
                .unwrap();
            let plan = rewrite.plan.as_deref().expect("plan");

            assert_eq!(rewrite.sql.as_ref(), shard_sql, "{sql}");
            assert_eq!(
                plan.distinct_on.as_deref().expect("distinct on").columns(),
                columns,
                "{sql}"
            );
        }

        // Postgres rejects positions below 1 itself: there is no column to record.
        let ast = pg_raw_parse::parse("SELECT DISTINCT ON (0, -1) id FROM a").unwrap();
        let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
            .unwrap()
            .unwrap();
        let plan = rewrite.plan.as_deref().expect("plan");
        assert!(
            plan.distinct_on
                .as_deref()
                .is_some_and(|keys| keys.columns().is_empty())
        );

        // A plain DISTINCT compares the rows the client gets.
        let ast = pg_raw_parse::parse("SELECT DISTINCT title FROM a ORDER BY title").unwrap();
        let plan = build(&ast, &Schema::default(), &ShardedTables::default(), false)
            .unwrap()
            .and_then(|rewrite| rewrite.plan);
        assert!(plan.is_none_or(|plan| plan.distinct_on.is_none()));

        // Each shard would count only its own rows.
        let ast = pg_raw_parse::parse(
            "SELECT DISTINCT ON (count(*)) region, count(*) FROM a GROUP BY region",
        )
        .unwrap();
        assert!(matches!(
            build(&ast, &Schema::default(), &ShardedTables::default(), false),
            Err(Error::UnsupportedDistinctOn(_))
        ));
    }

    #[test]
    fn groups_on_one_shard_are_not_merged() {
        let tables = ShardedTables::from(
            [ShardedTable {
                name: Some("items".into()),
                column: "id".into(),
                ..Default::default()
            }]
            .as_slice(),
        );
        // `items_schema()` declares every column NOT NULL.
        let schema = items_schema();

        // (query, shard query): the shards compute everything but the final
        // sort and page, so no helper for merging is added.
        for (sql, shard_sql) in [
            (
                "SELECT id, count(DISTINCT category), avg(id), string_agg(region, ',') \
                 FROM items GROUP BY id",
                "SELECT id, count(DISTINCT category), avg(id), string_agg(region, ',') \
                 FROM items GROUP BY id",
            ),
            // Each shard filters its own complete groups and returns the first
            // LIMIT + OFFSET of them. PgDog applies LIMIT and OFFSET.
            (
                "SELECT id, count(*) + 1 FROM items GROUP BY id \
                 HAVING variance(DISTINCT id) > 1 LIMIT 5 OFFSET 2",
                "SELECT id, count(*) + 1 FROM items GROUP BY id \
                 HAVING variance(DISTINCT id) > 1 \
                 LIMIT 5::bigint + 2::bigint",
            ),
            // A LIMIT alone is sent as it is: each shard's first groups
            // include every group of the overall first ones.
            (
                "SELECT id, count(*) FROM items GROUP BY id ORDER BY 2 DESC LIMIT 10",
                "SELECT id, count(*) FROM items GROUP BY id ORDER BY 2 DESC LIMIT 10",
            ),
            (
                "SELECT id, region, count(*) FROM items GROUP BY id, region LIMIT $1",
                "SELECT id, region, count(*) FROM items GROUP BY id, region LIMIT $1",
            ),
            // OFFSET alone has no bound: shards return every group.
            (
                "SELECT id, count(*) FROM items GROUP BY id ORDER BY 2 OFFSET 3",
                "SELECT id, count(*) FROM items GROUP BY id ORDER BY 2 \
                 OFFSET CASE WHEN 3::bigint < 0 THEN 3::bigint END",
            ),
            // The sort key is final on the shard, so it only needs projecting.
            (
                "SELECT id FROM items GROUP BY id ORDER BY count(*) DESC",
                "SELECT id, count(*) AS __pgdog_order_col0 FROM items \
                 GROUP BY id ORDER BY count(*) DESC",
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &schema, &tables, false).unwrap().unwrap();
            let plan = rewrite.plan.as_deref().expect("plan");

            assert!(plan.groups_on_one_shard, "{sql}");
            assert!(plan.aggregate().expect("aggregate").is_empty(), "{sql}");
            assert!(plan.aggregate_helpers.is_empty(), "{sql}");
            assert!(plan.having.is_none() && plan.group_by.is_none(), "{sql}");
            assert_eq!(rewrite.sql.as_ref(), shard_sql, "{sql}");
        }

        // Shards page complete groups like plain rows.
        let ast =
            pg_raw_parse::parse("SELECT id, count(*) FROM items GROUP BY id LIMIT 5 OFFSET 2")
                .unwrap();
        let rewrite = build(&ast, &schema, &tables, true).unwrap().unwrap();
        assert!(rewrite.sql.contains("LIMIT"), "{}", rewrite.sql);
        assert!(!rewrite.sql.contains("OFFSET"), "{}", rewrite.sql);

        // Groups span shards, or the key isn't known to be NOT NULL.
        for (sql, schema) in [
            (
                "SELECT region, count(*) FROM items GROUP BY region",
                &schema,
            ),
            (
                "SELECT id, count(*) FROM items GROUP BY id",
                &Schema::default(),
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let merged = build(&ast, schema, &tables, false)
                .unwrap()
                .and_then(|rewrite| rewrite.plan)
                .is_none_or(|plan| !plan.groups_on_one_shard);
            assert!(merged, "{sql}");
        }
    }

    #[test]
    fn avg_distinct_on_sharding_key_merges_distinct_sums_and_counts() {
        let tables = ShardedTables::from(
            [ShardedTable {
                name: Some("items".into()),
                column: "id".into(),
                ..Default::default()
            }]
            .as_slice(),
        );
        let ast = pg_raw_parse::parse("SELECT avg(DISTINCT id) FROM items").unwrap();

        let rewrite = build(&ast, &Schema::default(), &tables, false)
            .unwrap()
            .unwrap();

        // Shards never share a key, so their distinct sums and counts add up.
        assert_eq!(
            rewrite.sql.as_ref(),
            "SELECT avg(DISTINCT id), count(DISTINCT id) AS __pgdog_count_col0, \
             sum(DISTINCT id) AS __pgdog_sum_col0 FROM items"
        );
    }

    #[test]
    fn order_by_aggregate_is_merged_as_hidden_column() {
        // (query, shard query, SELECT-list position of the hidden aggregate)
        for (sql, shard_sql, hidden) in [
            (
                "SELECT value FROM items GROUP BY value ORDER BY count(*)",
                "SELECT value, count(*) AS __pgdog_order_col0 FROM items GROUP BY value",
                1,
            ),
            (
                "SELECT value, count(*) FROM items GROUP BY value ORDER BY count(*) DESC",
                "SELECT value, count(*), count(*) AS __pgdog_order_col0 FROM items GROUP BY value",
                2,
            ),
            (
                "SELECT region, temp FROM items GROUP BY region, temp ORDER BY avg(temp)",
                "SELECT region, temp, avg(temp) AS __pgdog_order_col0, \
                 count(temp) AS __pgdog_count_col2, sum(temp) AS __pgdog_sum_col2 \
                 FROM items GROUP BY region, temp",
                2,
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
                .unwrap()
                .unwrap();
            assert_eq!(rewrite.sql.as_ref(), shard_sql, "{sql}");

            let plan = rewrite.plan.unwrap();
            assert_eq!(
                plan.order_by_helpers,
                [OrderByHelper {
                    sort_position: 0,
                    source: OrderBySource::Column("__pgdog_order_col0".into()),
                    alias: "__pgdog_order_col0".into(),
                    injected: true,
                }],
                "{sql}"
            );
            // Merged like a visible aggregate.
            let aggregate = plan.aggregate().unwrap();
            assert!(
                aggregate
                    .targets()
                    .iter()
                    .any(|target| target.column() == hidden),
                "{sql}"
            );
        }
    }

    #[test]
    fn rejects_aggregate_sort_key_that_cannot_be_merged() {
        for sql in [
            // An expression over the aggregate isn't merged.
            "SELECT value FROM items GROUP BY value ORDER BY count(*) + 1",
            // Star expansion shifts SELECT-list positions.
            "SELECT *, count(*) FROM items GROUP BY value ORDER BY count(*)",
            // HAVING merges through its own rewrite.
            "SELECT value, count(*) FROM items GROUP BY value HAVING count(*) > 1 ORDER BY count(*)",
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let result = build(&ast, &Schema::default(), &ShardedTables::default(), false);
            assert!(
                matches!(result, Err(Error::OrderByExpressionUnsupported)),
                "{sql}"
            );
        }
    }

    #[test]
    fn group_by_keys_missing_from_select_are_hidden() {
        // (query, shard query, merged GROUP BY columns, aggregate functions)
        for (sql, shard_sql, group_by, targets) in [
            (
                "SELECT category FROM items GROUP BY category, region",
                "SELECT category, region AS __pgdog_group_0 FROM items GROUP BY category, region",
                vec![0, 1],
                0,
            ),
            (
                "SELECT 1 FROM items GROUP BY lower(category)",
                "SELECT 1, lower(category) AS __pgdog_group_0 FROM items GROUP BY lower(category)",
                vec![1],
                0,
            ),
            (
                "SELECT __pgdog_group_0 FROM items GROUP BY __pgdog_group_0, region",
                "SELECT __pgdog_group_0, region AS __pgdog_group_1 FROM items \
                 GROUP BY __pgdog_group_0, region",
                vec![0, 1],
                0,
            ),
            // The AVG helper is added after the hidden key.
            (
                "SELECT category, avg(price) FROM items GROUP BY region, category",
                "SELECT category, avg(price), region AS __pgdog_group_0, \
                 count(price) AS __pgdog_count_col1, sum(price) AS __pgdog_sum_col1 \
                 FROM items GROUP BY region, category",
                vec![2, 0],
                1,
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
                .unwrap()
                .expect("GROUP BY requires a rewrite");
            assert_eq!(&*rewrite.sql, shard_sql, "{sql}");

            let plan = rewrite.plan.as_deref().expect("projection plan");
            let aggregate = plan.aggregate().expect("rewritten aggregate");
            assert_eq!(aggregate.group_by(), group_by, "{sql}");
            assert_eq!(aggregate.targets().len(), targets, "{sql}");
        }
    }

    #[test]
    fn hidden_group_by_keys_are_dropped() {
        let ast =
            pg_raw_parse::parse("SELECT category FROM items GROUP BY category, region").unwrap();
        let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
            .unwrap()
            .unwrap();
        let row_description = RowDescription::new(&[
            crate::net::Field::text("category"),
            crate::net::Field::text("__pgdog_group_0"),
        ]);
        assert_eq!(
            rewrite.plan.unwrap().drop_columns(&row_description),
            BTreeSet::from([1])
        );
    }

    #[test]
    fn selected_group_by_keys_are_not_rewritten() {
        for sql in [
            "SELECT category FROM items GROUP BY category",
            "SELECT category, region FROM items GROUP BY 1, 2",
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            assert!(
                build(&ast, &Schema::default(), &ShardedTables::default(), false)
                    .unwrap()
                    .is_none(),
                "{sql}"
            );
        }
    }

    #[test]
    fn group_by_keys_that_cannot_be_hidden_are_rejected() {
        for sql in [
            "SELECT category AS c FROM items GROUP BY c",
            "SELECT * FROM items GROUP BY id",
            "SELECT category FROM items GROUP BY ROLLUP (category)",
            "SELECT category, count(*) FROM items GROUP BY GROUPING SETS ((category), ())",
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let error =
                build(&ast, &Schema::default(), &ShardedTables::default(), false).unwrap_err();
            assert!(matches!(error, Error::UnsupportedGroupBy(_)), "{sql}");
        }
    }

    fn shard_sql(sql: &str, rewrite_offset: bool) -> Option<String> {
        let ast = pg_raw_parse::parse(sql).unwrap();
        build(
            &ast,
            &Schema::default(),
            &ShardedTables::default(),
            rewrite_offset,
        )
        .unwrap()
        .map(|rewrite| rewrite.sql.to_string())
    }

    #[test]
    fn group_by_limit_is_applied_after_merge() {
        // (query, rewrite OFFSET, shard query)
        for (sql, rewrite_offset, expected) in [
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category ORDER BY 2 DESC LIMIT 1",
                false,
                "SELECT category, count(*) FROM items GROUP BY category \
                 LIMIT CASE WHEN 1::bigint < 0 THEN 1::bigint END",
            ),
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category OFFSET 1",
                false,
                "SELECT category, count(*) FROM items GROUP BY category \
                 OFFSET CASE WHEN 1::bigint < 0 THEN 1::bigint END",
            ),
            // The combined `LIMIT limit + offset` would still page the shards.
            (
                "SELECT category, AVG(price) FROM items GROUP BY category LIMIT $1 OFFSET $2",
                true,
                "SELECT category, avg(price), count(price) AS __pgdog_count_col1, \
                 sum(price) AS __pgdog_sum_col1 \
                 FROM items GROUP BY category \
                 LIMIT CASE WHEN $1::bigint < 0 THEN $1::bigint END \
                 OFFSET CASE WHEN $2::bigint < 0 THEN $2::bigint END",
            ),
            (
                "SELECT category, SUM(price) FROM items GROUP BY 1 FETCH FIRST 2 ROWS ONLY",
                false,
                "SELECT category, sum(price) FROM items GROUP BY 1 \
                 LIMIT CASE WHEN 2::bigint < 0 THEN 2::bigint END",
            ),
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category LIMIT ALL",
                false,
                "SELECT category, count(*) FROM items GROUP BY category \
                 LIMIT CASE WHEN NULL::bigint < 0 THEN NULL::bigint END",
            ),
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category LIMIT 1 + 1",
                false,
                "SELECT category, count(*) FROM items GROUP BY category \
                 LIMIT CASE WHEN (1 + 1)::bigint < 0 THEN (1 + 1)::bigint END",
            ),
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category LIMIT $1::int",
                false,
                "SELECT category, count(*) FROM items GROUP BY category \
                 LIMIT CASE WHEN $1::int::bigint < 0 THEN $1::int::bigint END",
            ),
        ] {
            assert_eq!(
                shard_sql(sql, rewrite_offset).as_deref(),
                Some(expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn merged_groups_are_not_sorted_on_shards() {
        // (query, shard query): PgDog sorts the merged groups by the projected
        // sort keys.
        for (sql, expected) in [
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category ORDER BY 2 DESC",
                "SELECT category, count(*) FROM items GROUP BY category",
            ),
            (
                "SELECT category FROM items GROUP BY category ORDER BY COUNT(*) DESC LIMIT 10",
                "SELECT category, count(*) AS __pgdog_order_col0 FROM items GROUP BY category \
                 LIMIT CASE WHEN 10::bigint < 0 THEN 10::bigint END",
            ),
            (
                "SELECT category FROM items GROUP BY category ORDER BY lower(category), category",
                "SELECT category, lower(category) AS __pgdog_order_col0 \
                 FROM items GROUP BY category",
            ),
            (
                "SELECT category, COUNT(*) FROM items GROUP BY category \
                 HAVING COUNT(*) > 1 ORDER BY 2",
                "SELECT category, count(*), count(*) AS __pgdog_having_0, \
                 category AS __pgdog_having_1 \
                 FROM items GROUP BY category HAVING count(*) > 1 OR true",
            ),
        ] {
            assert_eq!(shard_sql(sql, false).as_deref(), Some(expected), "{sql}");
        }

        // The shards still sort, to page the groups, to keep the rows DISTINCT
        // ON returns, or to raise an error only ORDER BY raises.
        for sql in [
            "SELECT category FROM items GROUP BY category ORDER BY 1 LIMIT 1",
            "SELECT DISTINCT ON (category) category, COUNT(*) FROM items \
             GROUP BY category, region ORDER BY category, 2",
            "SELECT category, COUNT(*) FROM items GROUP BY category ORDER BY 3",
            "SELECT category AS c, region AS c, COUNT(*) FROM items \
             GROUP BY category, region ORDER BY c",
            "SELECT category, COUNT(*) FROM items GROUP BY category ORDER BY category USING <",
        ] {
            let shard = shard_sql(sql, false);
            assert!(
                shard
                    .as_deref()
                    .is_none_or(|shard| shard.contains("ORDER BY")),
                "{sql}: {shard:?}"
            );
        }
    }

    #[test]
    fn limit_without_merged_groups_is_pushed_down() {
        // Each shard's first rows or groups are enough to find the overall ones.
        for (sql, rewrite_offset, expected) in [
            (
                "SELECT category FROM items GROUP BY category ORDER BY 1 LIMIT 1",
                false,
                None,
            ),
            ("SELECT COUNT(*) FROM items LIMIT 1", false, None),
            (
                "SELECT category FROM items GROUP BY category ORDER BY 1 LIMIT 1 OFFSET 2",
                true,
                Some(
                    "SELECT category FROM items GROUP BY category ORDER BY 1 \
                     LIMIT 1::bigint + 2::bigint",
                ),
            ),
        ] {
            assert_eq!(shard_sql(sql, rewrite_offset).as_deref(), expected, "{sql}");
        }
    }

    #[test]
    fn limit_that_cannot_be_applied_is_rejected() {
        for sql in [
            // PgDog pages the merged rows, and can't without the values.
            "SELECT * FROM items LIMIT (SELECT 1)",
            "SELECT * FROM items ORDER BY id LIMIT least(1, $1)",
            "SELECT * FROM items ORDER BY id LIMIT 4 / 2",
            "SELECT * FROM items ORDER BY id LIMIT 1.0",
            "SELECT * FROM items ORDER BY id LIMIT 1 OFFSET (SELECT 1)",
            "SELECT * FROM items ORDER BY id OFFSET (SELECT 1)",
            // The rows tied with the last one are on other shards.
            "SELECT * FROM items ORDER BY category FETCH FIRST 1 ROWS WITH TIES",
            "SELECT category, COUNT(*) FROM items GROUP BY category \
             ORDER BY 2 FETCH FIRST 1 ROWS WITH TIES",
            "SELECT category, COUNT(*) FROM items GROUP BY category LIMIT (SELECT 1)",
            "SELECT category, COUNT(*) FROM items GROUP BY category OFFSET '1'",
            "SELECT category, COUNT(*) FROM items GROUP BY category LIMIT $1::numeric",
            "SELECT customer_id, COUNT(*) FROM purchases GROUP BY customer_id \
             HAVING COUNT(*) > 2 ORDER BY customer_id FETCH FIRST 1 ROWS WITH TIES",
            "SELECT customer_id, COUNT(*) FROM purchases GROUP BY customer_id \
             HAVING COUNT(*) > 2 LIMIT (SELECT 1)",
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let error =
                build(&ast, &Schema::default(), &ShardedTables::default(), false).unwrap_err();
            assert!(matches!(error, Error::UnsupportedLimit(_)), "{sql}");
        }
    }

    #[test]
    fn window_function_across_shards_is_rejected() {
        for sql in [
            "SELECT id, row_number() OVER (ORDER BY id) FROM items",
            "SELECT category, count(*), rank() OVER (ORDER BY count(*)) FROM items \
             GROUP BY category",
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let error =
                build(&ast, &Schema::default(), &ShardedTables::default(), false).unwrap_err();
            assert!(matches!(error, Error::UnsupportedWindowFunction), "{sql}");
        }
    }

    #[test]
    fn offset_without_limit_is_applied_after_merge() {
        // Shards return every row: each skipping its own would lose rows.
        // The CASE keeps the parameter and Postgres' error for a negative OFFSET.
        for (sql, expected) in [
            (
                "SELECT * FROM items ORDER BY id OFFSET 2",
                "SELECT * FROM items ORDER BY id \
                 OFFSET CASE WHEN 2::bigint < 0 THEN 2::bigint END",
            ),
            (
                "SELECT * FROM items ORDER BY id OFFSET $1",
                "SELECT * FROM items ORDER BY id \
                 OFFSET CASE WHEN $1::bigint < 0 THEN $1::bigint END",
            ),
            (
                "SELECT * FROM items OFFSET 1 + $1",
                "SELECT * FROM items \
                 OFFSET CASE WHEN (1 + $1)::bigint < 0 THEN (1 + $1)::bigint END",
            ),
        ] {
            assert_eq!(shard_sql(sql, true).as_deref(), Some(expected), "{sql}");
        }
    }

    #[test]
    fn projection_plan_tracks_helpers() {
        let mut plan = ProjectionRewritePlan::default();
        plan.aggregate_helpers.push(AggregateHelper {
            target_column: 0,
            distinct: false,
            kind: HelperKind::Count,
            alias: "__pgdog_count_col0".into(),
        });
        plan.order_by_helpers.push(OrderByHelper {
            sort_position: 0,
            source: OrderBySource::Column("created_at".into()),
            alias: "__pgdog_order_col0".into(),
            injected: true,
        });

        assert!(!plan.is_noop());
        let row_description = RowDescription::new(&[
            crate::net::Field::double("avg"),
            crate::net::Field::bigint("__pgdog_count_col0"),
            crate::net::Field::timestamp("__pgdog_order_col0"),
        ]);
        assert_eq!(plan.drop_columns(&row_description), BTreeSet::from([1, 2]));
        assert_eq!(plan.aggregate_helpers.len(), 1);
        assert_eq!(plan.order_by_helpers.len(), 1);
    }

    #[test]
    fn remapped_order_by_alias_is_not_dropped() {
        let mut plan = ProjectionRewritePlan::default();
        plan.order_by_helpers.push(OrderByHelper {
            sort_position: 0,
            source: OrderBySource::Column("price".into()),
            alias: "item_price".into(),
            injected: false,
        });

        let row_description = RowDescription::new(&[
            crate::net::Field::bigint("id"),
            crate::net::Field::numeric("item_price"),
        ]);
        assert!(plan.drop_columns(&row_description).is_empty());
    }

    #[test]
    fn having_internal_aliases_do_not_collide_with_client_aliases() {
        let ast = pg_raw_parse::parse(
            "SELECT __pgdog_having_0, COUNT(*) \
             FROM purchases GROUP BY __pgdog_having_0 HAVING COUNT(*) > 2",
        )
        .unwrap();
        let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
            .unwrap()
            .expect("HAVING requires a rewrite");

        assert_eq!(
            rewrite
                .plan
                .as_deref()
                .expect("projection plan")
                .having
                .as_ref()
                .expect("HAVING plan")
                .hidden_aliases(),
            &["__pgdog_having_1", "__pgdog_having_2"]
        );
    }

    #[test]
    fn having_operands_are_merged_with_the_select_list() {
        // (query, merged aggregates, GROUP BY columns, AVG count and sum helpers)
        for (sql, targets, group_by, helpers) in [
            // The grouping column is projected so shards' groups can be matched.
            (
                "SELECT COUNT(*) FROM purchases GROUP BY customer_id HAVING COUNT(*) > 2",
                2,
                1,
                0,
            ),
            // The selected and hidden AVG each need their own COUNT and SUM.
            (
                "SELECT customer_id, AVG(price) FROM purchases \
                 GROUP BY customer_id HAVING AVG(price) > 10",
                2,
                1,
                4,
            ),
            // An aggregate used only by HAVING is still merged.
            (
                "SELECT customer_id, 'total' FROM purchases GROUP BY 1 HAVING COUNT(*) > 2",
                1,
                1,
                0,
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &Schema::default(), &ShardedTables::default(), false)
                .unwrap()
                .expect("HAVING requires a rewrite");
            let plan = rewrite.plan.expect("projection plan");
            let aggregate = plan.having.as_ref().expect("HAVING plan").aggregate();

            assert_eq!(aggregate.targets().len(), targets, "{sql}");
            assert_eq!(aggregate.group_by().len(), group_by, "{sql}");
            assert_eq!(plan.aggregate_helpers.len(), helpers, "{sql}");
        }
    }

    /// A schema with `items (id, category, region)`.
    fn items_schema() -> Schema {
        let columns = ["id", "category", "region"]
            .into_iter()
            .map(|name| {
                let column = pgdog_stats::Column {
                    column_name: name.into(),
                    ..Default::default()
                };
                (name.to_owned(), column.into())
            })
            .collect();
        let relation = Relation::test_table("public", "items", columns);
        Schema::from_parts(
            vec!["public".into()],
            HashMap::from([(("public".into(), "items".into()), relation)]),
        )
    }

    #[test]
    fn group_by_select_alias_is_merged_by_position() {
        let schema = items_schema();
        // (query, shard query if rewritten, merged GROUP BY columns)
        for (sql, shard_sql, group_by) in [
            // No table has a column `c`, so it's the SELECT alias.
            (
                "SELECT lower(category) AS c, count(*) FROM items GROUP BY c",
                None,
                vec![0],
            ),
            (
                "SELECT count(*), category AS c, region AS r FROM items i JOIN items j USING (id) GROUP BY r, c",
                None,
                vec![2, 1],
            ),
            // `items.category` wins over the alias, so the key is hidden.
            (
                "SELECT lower(category) AS category, count(*) FROM items GROUP BY category",
                Some(
                    "SELECT lower(category) AS category, count(*), category AS __pgdog_group_0 \
                     FROM items GROUP BY category",
                ),
                vec![2],
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let Some(Node::SelectStmt(select)) = ast.stmts().next() else {
                panic!("expected SELECT")
            };
            let rewrite = build(&ast, &schema, &ShardedTables::default(), false).unwrap();
            assert_eq!(
                rewrite.as_ref().map(|rewrite| rewrite.sql.as_ref()),
                shard_sql,
                "{sql}"
            );
            let aggregate = match rewrite.as_ref().and_then(|rewrite| rewrite.plan.as_ref()) {
                Some(plan) => plan.aggregate().expect("GROUP BY plan").clone(),
                None => Aggregate::parse(select, &schema),
            };
            assert_eq!(aggregate.group_by(), group_by, "{sql}");
        }
    }

    #[test]
    fn group_by_alias_of_a_column_it_reads_needs_no_schema() {
        // (query, shard query)
        for (sql, expected) in [
            (
                "SELECT lower(category) AS category, count(*) FROM items GROUP BY category",
                "SELECT lower(category) AS category, count(*), category AS __pgdog_group_0 \
                 FROM items GROUP BY category",
            ),
            (
                "SELECT lower(category) AS category, count(*) FROM (SELECT * FROM items) i \
                 GROUP BY category HAVING count(*) > 1",
                "SELECT lower(category) AS category, count(*), count(*) AS __pgdog_having_0, \
                 category AS __pgdog_having_1 FROM (SELECT * FROM items) i \
                 GROUP BY category HAVING count(*) > 1 OR true",
            ),
        ] {
            assert_eq!(shard_sql(sql, false).as_deref(), Some(expected), "{sql}");
        }

        // A subquery has columns of its own, so it proves nothing.
        let ast = pg_raw_parse::parse(
            "SELECT (SELECT category FROM other LIMIT 1) AS category, count(*) FROM items \
             GROUP BY category",
        )
        .unwrap();
        assert!(matches!(
            build(&ast, &Schema::default(), &ShardedTables::default(), false),
            Err(Error::UnsupportedGroupBy(_))
        ));
    }

    #[test]
    fn group_by_select_alias_is_rejected_when_from_is_not_known() {
        let loaded = items_schema();
        let not_loaded = Schema::default();
        for (sql, schema) in [
            (
                "SELECT lower(category) AS c, count(*) FROM unknown GROUP BY c",
                &loaded,
            ),
            (
                "SELECT lower(category) AS c, count(*) FROM (SELECT * FROM items) i GROUP BY c",
                &loaded,
            ),
            (
                "WITH items AS (SELECT 1 AS d) SELECT d + 1 AS c, count(*) FROM items GROUP BY c",
                &loaded,
            ),
            (
                "SELECT lower(category) AS c, count(*) FROM items AS i (c, d, e) GROUP BY c",
                &loaded,
            ),
            (
                "SELECT lower(category) AS ctid, count(*) FROM items GROUP BY ctid",
                &loaded,
            ),
            (
                "SELECT lower(category) AS c, count(*) FROM items GROUP BY c HAVING count(*) > 1",
                &not_loaded,
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let error = build(&ast, schema, &ShardedTables::default(), false).unwrap_err();
            assert!(
                matches!(
                    error,
                    Error::UnsupportedGroupBy(_) | Error::UnsupportedHaving(_)
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn having_groups_by_alias_and_expression() {
        let schema = items_schema();
        // (query, shard query, merged GROUP BY columns)
        for (sql, shard_sql, group_by) in [
            (
                "SELECT lower(category) AS c, count(*) FROM items GROUP BY c HAVING count(*) > 1",
                "SELECT lower(category) AS c, count(*), count(*) AS __pgdog_having_0 \
                 FROM items GROUP BY c HAVING count(*) > 1 OR true",
                vec![0],
            ),
            (
                "SELECT count(*) FROM items GROUP BY lower(category), 1 HAVING count(*) > 1",
                "SELECT count(*), count(*) AS __pgdog_having_0, lower(category) AS __pgdog_having_1 \
                 FROM items GROUP BY lower(category), 1 HAVING count(*) > 1 OR true",
                vec![2, 0],
            ),
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let rewrite = build(&ast, &schema, &ShardedTables::default(), false)
                .unwrap()
                .expect("HAVING requires a rewrite");
            assert_eq!(rewrite.sql.as_ref(), shard_sql, "{sql}");
            let plan = rewrite.plan.expect("projection plan");
            let aggregate = plan.having.as_ref().expect("HAVING plan").aggregate();
            assert_eq!(aggregate.group_by(), group_by, "{sql}");
        }
    }

    #[test]
    fn unsupported_having_queries_fail_closed() {
        for sql in [
            // Star expansion shifts the positions aggregates are merged by.
            "SELECT * FROM purchases GROUP BY customer_id HAVING COUNT(*) > 2",
            "SELECT p.*, COUNT(*) FROM purchases p GROUP BY customer_id HAVING COUNT(*) > 2",
            "SELECT (p).*, COUNT(*) FROM purchases p GROUP BY customer_id HAVING COUNT(*) > 2",
            // Groups can only be matched across shards on columns and ordinals.
            "SELECT customer_id, COUNT(*) FROM purchases GROUP BY 'x' HAVING COUNT(*) > 2",
            "SELECT name AS n, COUNT(*) FROM purchases GROUP BY n HAVING COUNT(*) > 2",
            // An expression over aggregates would keep one shard's value.
            "SELECT customer_id, SUM(price) / COUNT(*) FROM purchases \
             GROUP BY customer_id HAVING COUNT(*) > 2",
            // Only whole-row DISTINCT runs after the filter.
            "SELECT DISTINCT ON (customer_id) customer_id FROM purchases \
             GROUP BY customer_id HAVING COUNT(*) > 2",
        ] {
            let ast = pg_raw_parse::parse(sql).unwrap();
            let error =
                build(&ast, &Schema::default(), &ShardedTables::default(), false).unwrap_err();
            assert!(matches!(error, Error::UnsupportedHaving(_)), "{sql}");
        }
    }
}
