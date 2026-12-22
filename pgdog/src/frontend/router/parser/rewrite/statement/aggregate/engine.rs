use crate::frontend::router::parser::Function;
use crate::frontend::router::parser::aggregate::{Aggregate, AggregateFunction};
use itertools::*;
use pg_raw_parse::{Node, make, nodes};

use super::{AggregateHelper, HelperKind};
use crate::frontend::router::parser::rewrite::statement::projection::{
    Positions, ProjectionRewritePlan,
};

/// Query rewrite engine. Injects the helper aggregates that AVG, the
/// variance-related functions and `COUNT(DISTINCT ...)` need to be merged
/// across shards.
#[derive(Default)]
pub(crate) struct AggregatesRewrite;

impl AggregatesRewrite {
    /// Rewrite a SELECT query in-place, adding helper aggregates when necessary.
    ///
    /// `disjoint_distinct` has the `DISTINCT` aggregates over the sharding
    /// key. Shards never share a key, so they merge without a helper.
    pub(crate) fn rewrite_select<'a>(
        select: &mut nodes::SelectStmtMut<'a, '_>,
        mem: make::MemoryToken<'a>,
        aggregate: &Aggregate,
        disjoint_distinct: Positions,
    ) -> ProjectionRewritePlan {
        let mut plan = ProjectionRewritePlan::default();

        let helper_nodes = aggregate
            .targets()
            .iter()
            .flat_map(|target| {
                let Some(node) = select.target_list().iter().nth(target.column()) else {
                    // FIXME: We should make this impossible statically
                    panic!("SelectStmt did not contain previously parsed column");
                };

                let Some(func_call) = Function::extract_func_call(node.val()) else {
                    panic!("Previously parsed function was not a FuncCall");
                };

                // Shards can share these values, so PgDog has to see them.
                let shared_distinct =
                    target.is_distinct() && !disjoint_distinct.contains(target.column());

                // Calls PgDog can't merge get an error, not helpers.
                let specs = match target.unsupported() {
                    Some(_) => Vec::new(),
                    None => Self::helper_specs(func_call, target.function(), shared_distinct, mem),
                };
                specs.into_iter().map(move |spec| (target, spec))
            })
            .map(|(target, HelperSpec { func, kind })| {
                let helper_alias =
                    format!("__pgdog_{}_col{}", kind.alias_suffix(), target.column());
                let node = mem.make_res_target(Some(&helper_alias), mem.empty(), func.uncast());

                plan.aggregate_helpers.push(AggregateHelper {
                    target_column: target.column(),
                    distinct: target.is_distinct(),
                    kind,
                    alias: helper_alias,
                });
                node
            })
            .collect::<Vec<_>>();

        if !helper_nodes.is_empty() {
            select
                .target_list_mut()
                .extend(mem, mem.make_list(&helper_nodes));
        }
        plan
    }

    fn build_sum_of_squares_func<'a>(
        original: &nodes::FuncCall,
        mem: make::MemoryToken<'a>,
    ) -> make::Unique<'a, &'a nodes::FuncCall> {
        let mut sumsq = Self::copy_and_rename_function(original, "sum", mem);
        let arg = sumsq
            .args()
            .iter()
            .exactly_one()
            .expect("Aggregate functions should have exactly one argument");

        // We need to cast to NUMERIC to avoid overflow
        let mut numeric_type = mem.make_node::<nodes::TypeName>();
        numeric_type.as_mut().set_names(mem.make_list(&[
            mem.make_string(Some("pg_catalog")),
            mem.make_string(Some("numeric")),
        ]));
        numeric_type.as_mut().set_type_oid(1700);

        let mut cast_arg = mem.make_node::<nodes::TypeCast>();
        cast_arg.as_mut().set_type_name(numeric_type.as_option());
        cast_arg.as_mut().set_arg(mem.make_unique(arg));

        let arg_squared = mem.make_a_expr(
            nodes::A_Expr_Kind::AEXPR_OP,
            mem.make_list(&[mem.make_string(Some("*")).uncast()]),
            mem.make_unique(Node::from(cast_arg.as_ref())),
            cast_arg.uncast(),
        );
        sumsq
            .as_mut()
            .set_args(mem.make_list(&[arg_squared.uncast()]));
        sumsq
    }

    /// `min(delimiter::pg_catalog.text)`: the delimiter is a constant, so any row's is
    /// the one. Cast to text, because there's no `min(bytea)`.
    fn build_delimiter_func<'a>(
        original: &nodes::FuncCall,
        mem: make::MemoryToken<'a>,
    ) -> make::Unique<'a, &'a nodes::FuncCall> {
        let mut min = Self::copy_and_rename_function(original, "min", mem);
        let delimiter = mem.make_unique(
            min.args()
                .iter()
                .nth(1)
                .expect("string_agg has a delimiter, checked by the parser"),
        );

        let mut text_type = mem.make_node::<nodes::TypeName>();
        text_type.as_mut().set_names(mem.make_list(&[
            mem.make_string(Some("pg_catalog")),
            mem.make_string(Some("text")),
        ]));
        text_type.as_mut().set_type_oid(25);

        let mut cast = mem.make_node::<nodes::TypeCast>();
        cast.as_mut().set_type_name(text_type.as_option());
        cast.as_mut().set_arg(delimiter);

        min.as_mut().set_args(mem.make_list(&[cast.uncast()]));
        min
    }

    fn helper_specs<'a>(
        func_call: &nodes::FuncCall,
        function: &AggregateFunction,
        shared_distinct: bool,
        mem: make::MemoryToken<'a>,
    ) -> Vec<HelperSpec<'a>> {
        match function {
            // Each shard returns its distinct values, and PgDog computes the
            // aggregate over their union.
            AggregateFunction::Count
            | AggregateFunction::Sum
            | AggregateFunction::Avg
            | AggregateFunction::BitXor
                if shared_distinct =>
            {
                vec![HelperSpec {
                    func: Self::copy_and_rename_function(func_call, "array_agg", mem),
                    kind: HelperKind::DistinctValues,
                }]
            }
            // PgDog adds up the shards' sums and counts, and divides once.
            AggregateFunction::Avg => {
                vec![
                    HelperSpec {
                        func: Self::copy_and_rename_function(func_call, "count", mem),
                        kind: HelperKind::Count,
                    },
                    HelperSpec {
                        func: Self::copy_and_rename_function(func_call, "sum", mem),
                        kind: HelperKind::Sum,
                    },
                ]
            }
            AggregateFunction::StddevSamp
            | AggregateFunction::StddevPop
            | AggregateFunction::VarSamp
            | AggregateFunction::VarPop => {
                vec![
                    HelperSpec {
                        func: Self::copy_and_rename_function(func_call, "count", mem),
                        kind: HelperKind::Count,
                    },
                    HelperSpec {
                        func: Self::copy_and_rename_function(func_call, "sum", mem),
                        kind: HelperKind::Sum,
                    },
                    HelperSpec {
                        func: Self::build_sum_of_squares_func(func_call, mem),
                        kind: HelperKind::SumSquares,
                    },
                ]
            }
            // Computable from the original aggregate alone
            AggregateFunction::Count
            | AggregateFunction::Sum
            | AggregateFunction::Max
            | AggregateFunction::Min
            | AggregateFunction::BoolAnd
            | AggregateFunction::BoolOr
            | AggregateFunction::BitAnd
            | AggregateFunction::BitOr
            | AggregateFunction::BitXor
            | AggregateFunction::ArrayAgg
            | AggregateFunction::JsonbAgg => Vec::new(),
            // PgDog puts the delimiter between two shards' results.
            AggregateFunction::StringAgg => vec![HelperSpec {
                func: Self::build_delimiter_func(func_call, mem),
                kind: HelperKind::Delimiter,
            }],
            // We'll error later
            AggregateFunction::Unrecognized(_) => Vec::new(),
        }
    }

    fn copy_and_rename_function<'a>(
        func_call: &nodes::FuncCall,
        name: &str,
        mem: make::MemoryToken<'a>,
    ) -> make::Unique<'a, &'a nodes::FuncCall> {
        let mut func = mem.make_unique(func_call);
        func.as_mut()
            .set_funcname(mem.make_list(&[mem.make_string(Some(name)).uncast()]));
        func
    }
}

struct HelperSpec<'a> {
    func: make::Unique<'a, &'a nodes::FuncCall>,
    kind: HelperKind,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::router::parser::aggregate::Aggregate;
    use pg_raw_parse::{Node, Owned, make, nodes};

    fn rewrite(sql: &str) -> (Owned<nodes::SelectStmt>, ProjectionRewritePlan) {
        let ast = pg_raw_parse::parse(sql).unwrap();

        let mut plan = None;
        let select = make::owned(|mem| {
            let Node::SelectStmt(stmt) = ast.stmts().next().unwrap() else {
                unreachable!("not a select");
            };
            let mut stmt = mem.make_unique(stmt);

            let aggregate = Aggregate::parse(&stmt, &Default::default());
            plan = Some(AggregatesRewrite::rewrite_select(
                &mut stmt.as_mut(),
                mem,
                &aggregate,
                Positions::default(),
            ));
            stmt
        });
        (select, plan.unwrap())
    }

    #[test]
    fn rewrite_engine_projects_string_agg_delimiter() {
        let sql = "SELECT string_agg(name, ', ') FILTER (WHERE id > 0), string_agg(name, $1), \
                   string_agg(name, sep), array_agg(name), jsonb_agg(name) FROM menu";
        let ast = pg_raw_parse::parse(sql).unwrap();
        let Node::SelectStmt(stmt) = ast.stmts().next().unwrap() else {
            unreachable!("not a select");
        };

        let mut plan = None;
        let select = make::owned(|mem| {
            let mut stmt = mem.make_unique(stmt);
            let aggregate = Aggregate::parse(&stmt, &Default::default());
            plan = Some(AggregatesRewrite::rewrite_select(
                &mut stmt.as_mut(),
                mem,
                &aggregate,
                Positions::default(),
            ));
            stmt
        });

        // No helper for a delimiter that can change from row to row: the
        // merge rejects it.
        assert_eq!(
            pg_raw_parse::deparse(&*select).unwrap().as_str(),
            "SELECT string_agg(name, ', ') FILTER (WHERE id > 0), string_agg(name, $1), \
             string_agg(name, sep), array_agg(name), jsonb_agg(name), \
             min(', '::pg_catalog.text) FILTER (WHERE id > 0) AS __pgdog_delimiter_col0, \
             min($1::pg_catalog.text) AS __pgdog_delimiter_col1 FROM menu"
        );
        assert_eq!(
            plan.unwrap().aggregate_helpers,
            [0, 1].map(|column| AggregateHelper {
                target_column: column,
                distinct: false,
                kind: HelperKind::Delimiter,
                alias: format!("__pgdog_delimiter_col{column}"),
            })
        );
    }

    #[test]
    fn rewrite_engine_projects_distinct_values_for_bit_xor() {
        let sql = "SELECT bit_xor(flags), bit_xor(DISTINCT flags), bit_xor(DISTINCT id), \
                   bit_or(DISTINCT flags) FROM menu";
        let ast = pg_raw_parse::parse(sql).unwrap();
        let Node::SelectStmt(stmt) = ast.stmts().next().unwrap() else {
            unreachable!("not a select");
        };

        // `id` is the sharding key; repeating a value doesn't change bit_or.
        let mut plan = None;
        let select = make::owned(|mem| {
            let mut stmt = mem.make_unique(stmt);
            let aggregate = Aggregate::parse(&stmt, &Default::default());
            plan = Some(AggregatesRewrite::rewrite_select(
                &mut stmt.as_mut(),
                mem,
                &aggregate,
                Positions::from_iter([2]),
            ));
            stmt
        });

        assert_eq!(
            pg_raw_parse::deparse(&*select).unwrap().as_str(),
            "SELECT bit_xor(flags), bit_xor(DISTINCT flags), bit_xor(DISTINCT id), \
             bit_or(DISTINCT flags), \
             array_agg(DISTINCT flags) AS __pgdog_distinct_col1 FROM menu"
        );
        assert_eq!(
            plan.unwrap().aggregate_helpers,
            [AggregateHelper {
                target_column: 1,
                distinct: true,
                kind: HelperKind::DistinctValues,
                alias: "__pgdog_distinct_col1".into(),
            }]
        );
    }

    #[test]
    fn rewrite_engine_projects_distinct_values() {
        let sql = "SELECT COUNT(DISTINCT price) FILTER (WHERE price > 0), COUNT(DISTINCT id), \
                   SUM(DISTINCT price), AVG(DISTINCT price) FROM menu";
        let ast = pg_raw_parse::parse(sql).unwrap();
        let Node::SelectStmt(stmt) = ast.stmts().next().unwrap() else {
            unreachable!("not a select");
        };

        // `id` is the sharding key: no shard has another shard's ids.
        let mut plan = None;
        let select = make::owned(|mem| {
            let mut stmt = mem.make_unique(stmt);
            let aggregate = Aggregate::parse(&stmt, &Default::default());
            plan = Some(AggregatesRewrite::rewrite_select(
                &mut stmt.as_mut(),
                mem,
                &aggregate,
                Positions::from_iter([1]),
            ));
            stmt
        });

        assert_eq!(
            pg_raw_parse::deparse(&*select).unwrap().as_str(),
            "SELECT count(DISTINCT price) FILTER (WHERE price > 0), count(DISTINCT id), \
             sum(DISTINCT price), avg(DISTINCT price), \
             array_agg(DISTINCT price) FILTER (WHERE price > 0) AS __pgdog_distinct_col0, \
             array_agg(DISTINCT price) AS __pgdog_distinct_col2, \
             array_agg(DISTINCT price) AS __pgdog_distinct_col3 FROM menu"
        );
        assert_eq!(
            plan.unwrap().aggregate_helpers,
            // The values are all `avg` needs: no count helper is added for it.
            [0, 2, 3].map(|column| AggregateHelper {
                target_column: column,
                distinct: true,
                kind: HelperKind::DistinctValues,
                alias: format!("__pgdog_distinct_col{column}"),
            })
        );
    }

    #[test]
    fn rewrite_engine_noop() {
        let (ast, plan) = rewrite("SELECT COUNT(price) FROM menu");
        assert!(plan.is_noop());
        assert_eq!(ast.target_list().len(), 1);
    }

    #[test]
    fn rewrite_engine_adds_helper() {
        let (ast, plan) = rewrite("SELECT AVG(price) FROM menu");
        assert!(!plan.is_noop());
        let helpers = plan
            .aggregate_helpers
            .iter()
            .map(|helper| {
                (
                    helper.target_column,
                    helper.alias.as_str(),
                    helper.kind,
                    helper.distinct,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            helpers,
            [
                (0, "__pgdog_count_col0", HelperKind::Count, false),
                (0, "__pgdog_sum_col0", HelperKind::Sum, false),
            ]
        );

        let aggregate = Aggregate::parse(&ast, &Default::default());
        let functions = aggregate
            .targets()
            .iter()
            .map(|target| target.function().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            functions,
            [
                AggregateFunction::Avg,
                AggregateFunction::Count,
                AggregateFunction::Sum
            ]
        );
    }

    #[test]
    fn rewrite_engine_handles_mismatched_pair() {
        let (ast, plan) = rewrite("SELECT COUNT(price::numeric), AVG(price) FROM menu");
        assert_eq!(plan.aggregate_helpers.len(), 2);
        let helper = &plan.aggregate_helpers[0];
        assert_eq!(helper.target_column, 1);
        assert_eq!(helper.alias, "__pgdog_count_col1");
        assert!(!helper.distinct);
        assert!(matches!(helper.kind, HelperKind::Count));

        let aggregate = Aggregate::parse(&ast, &Default::default());
        assert_eq!(aggregate.targets().len(), 4);
        assert!(
            aggregate
                .targets()
                .iter()
                .filter(|target| matches!(target.function(), AggregateFunction::Count))
                .count()
                >= 2
        );
    }

    #[test]
    fn rewrite_engine_multiple_avg_helpers() {
        let (ast, plan) = rewrite("SELECT AVG(price), AVG(discount) FROM menu");
        let aliases = plan
            .aggregate_helpers
            .iter()
            .map(|helper| (helper.target_column, helper.alias.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            aliases,
            [
                (0, "__pgdog_count_col0"),
                (0, "__pgdog_sum_col0"),
                (1, "__pgdog_count_col1"),
                (1, "__pgdog_sum_col1"),
            ]
        );

        let aggregate = Aggregate::parse(&ast, &Default::default());
        assert_eq!(aggregate.targets().len(), 6);
        assert_eq!(
            aggregate
                .targets()
                .iter()
                .filter(|target| matches!(target.function(), AggregateFunction::Count))
                .count(),
            2
        );
    }

    #[test]
    fn rewrite_engine_stddev_helpers() {
        let (ast, plan) = rewrite("SELECT STDDEV(price) FROM menu");
        assert!(!plan.is_noop());
        assert_eq!(plan.aggregate_helpers.len(), 3);

        let kinds: Vec<HelperKind> = plan
            .aggregate_helpers
            .iter()
            .map(|helper| {
                assert_eq!(helper.target_column, 0);
                helper.kind
            })
            .collect();

        assert!(kinds.contains(&HelperKind::Count));
        assert!(kinds.contains(&HelperKind::Sum));
        assert!(kinds.contains(&HelperKind::SumSquares));

        // Expect original STDDEV plus three helpers.
        assert_eq!(ast.target_list().len(), 4);
    }
}
