//! Handle CTEs
//!

use crate::frontend::router::parser::rewrite::statement::{
    insert::{CteInWhere, Subquery},
    subquery::{SubqueryRewrite, where_clause::sub_links_in_where},
};

use pg_raw_parse::{
    Node,
    nodes::{CommonTableExpr, SetOperation, WithClause},
    walk::walk,
};

impl<'a, 'mem> SubqueryRewrite<'a, 'mem> {
    pub(crate) fn handle_subquery_in_with_clause(&self) -> Option<Vec<Subquery>> {
        let with_clause = match self.outer_stmt {
            Node::SelectStmt(select) => select.with_clause(),
            Node::UpdateStmt(update) => update.with_clause(),
            _ => return None,
        }?;

        let cte_names = cte_names(with_clause);
        let ctes = with_clause.ctes();

        let mut list_of_subqueries: Vec<Subquery> = Vec::new();
        for cte in ctes {
            if !references_tables(cte.ctequery(), &cte_names) {
                continue;
            }

            let alias = cte.ctename().unwrap().to_string();

            let subquery = match CteEvaluation::of(with_clause, cte) {
                CteEvaluation::Regular => Subquery::Cte { alias },
                CteEvaluation::Recursive { union_all } => {
                    Subquery::RecursiveCte { alias, union_all }
                }
            };

            list_of_subqueries.push(subquery);
        }

        Some(list_of_subqueries)
    }
}

impl<'a, 'mem> SubqueryRewrite<'a, 'mem> {
    /// If there's a CTE within a WHERE clause, we need to evaluate the CTE separately from the WHERE,
    /// so that <>
    pub(crate) fn handle_ctes_in_where_clause_subquery(&self) -> Vec<Subquery> {
        for sub_link in sub_links_in_where(self.outer_stmt) {
            let Node::SelectStmt(subselect) = sub_link.subselect() else {
                continue;
            };

            let Some(with_clause) = subselect.with_clause() else {
                continue;
            };

            let cte_names = cte_names(with_clause);

            let ctes_that_read_tables: Vec<Subquery> = with_clause
                .ctes()
                .into_iter()
                .filter(|cte| references_tables(cte.ctequery(), &cte_names))
                .map(|cte| {
                    let cte_in_where = CteInWhere {
                        location: sub_link.location,
                        alias: cte.ctename().unwrap().to_string(),
                    };

                    match CteEvaluation::of(with_clause, cte) {
                        CteEvaluation::Regular => Subquery::WhereClauseCte(cte_in_where),
                        CteEvaluation::Recursive { union_all } => {
                            Subquery::WhereClauseRecursiveCte {
                                cte: cte_in_where,
                                union_all,
                            }
                        }
                    }
                })
                .collect();

            if !ctes_that_read_tables.is_empty() {
                return ctes_that_read_tables;
            }
        }

        vec![]
    }
}

/// How we evaluate a CTE that references tables
enum CteEvaluation {
    /// We send the CTE to the shards as-is (`Subquery::Cte`), e.g., t AS (SELECT id FROM posts)
    Regular,
    /// We send the two SELECTs of the UNION separately (`Subquery::RecursiveCte`, `SubqueryMulti::evaluate_recursive_cte`),
    /// e.g., t(id) AS (SELECT id FROM posts WHERE id = 1 UNION ALL SELECT p.id FROM t JOIN posts p ON p.reply_to = t.id)
    ///
    /// TODO(jkaczman): We run all recursive CTEs that refer to tables one iteration at a time.
    /// For some of these CTEs, the shards return the correct rows for the whole statement as-is (one round trip instead of one per iteration):
    /// - all tables in the CTE are omnisharded
    /// - the recursive member also joins on the sharding key (ON s.account_id = search_tree.account_id AND ..)
    Recursive { union_all: bool },
}

impl CteEvaluation {
    /// Returns `Recursive` if `with_clause` is WITH RECURSIVE and `cte` is a UNION or UNION ALL without ORDER BY, LIMIT or OFFSET after the UNION.
    /// Returns `Regular` for all other CTEs.
    fn of(with_clause: &WithClause, cte: &CommonTableExpr) -> Self {
        let Node::SelectStmt(select) = cte.ctequery() else {
            return Self::Regular;
        };

        let has_sort_or_limit = !select.sort_clause().is_empty()
            || !matches!(select.limit_count(), Node::None)
            || !matches!(select.limit_offset(), Node::None);

        let is_union_of_two_selects = select.op == SetOperation::SETOP_UNION
            && select.larg().is_some()
            && select.rarg().is_some()
            && !has_sort_or_limit;

        if with_clause.recursive && is_union_of_two_selects {
            Self::Recursive {
                union_all: select.all,
            }
        } else {
            Self::Regular
        }
    }
}

/// Returns true if `query` refers to the CTE `cte_name`, e.g., true for SELECT p.id FROM t JOIN posts p .. and the CTE t.
/// Returns false for public.t, since the name of a CTE can't have a schema.
pub(crate) fn references_cte(query: Node<'_>, cte_name: &str) -> bool {
    let mut references_cte = false;

    walk(query, |node| {
        if let Node::RangeVar(range_var) = node
            && range_var.schemaname().is_none()
            && range_var.relname() == Some(cte_name)
        {
            references_cte = true;
        }
    });

    references_cte
}

/// Returns true if `query` references CTEs and no tables, e.g., true for SELECT .. FROM t and the CTE t.
/// Returns false for SELECT .. FROM t JOIN posts p ON .. and for SELECT 1.
pub(super) fn strictly_references_ctes(query: Node<'_>, cte_names: &[&str]) -> bool {
    !references_tables(query, cte_names) && cte_names.iter().any(|name| references_cte(query, name))
}

pub(crate) fn cte_names(with_clause: &WithClause) -> Vec<&str> {
    with_clause
        .ctes()
        .into_iter()
        .filter_map(|cte| cte.ctename())
        .collect()
}

/// Returns the names of the CTEs in the WITH clause of `stmt`, e.g., [t] for WITH t AS (..) SELECT .. FROM t JOIN posts p ON ..
pub(crate) fn cte_names_of_statement(stmt: Node<'_>) -> Vec<&str> {
    match stmt {
        Node::SelectStmt(select) => select.with_clause().map(cte_names).unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Determine if the CTE references actual tables (as opposed to other CTEs).
/// If not, then we don't need to re-write!
pub(crate) fn references_tables(cte_query: Node<'_>, cte_names: &[&str]) -> bool {
    let mut references_tables = false;

    walk(cte_query, |node| {
        if let Node::RangeVar(range_var) = node {
            let is_cte_reference = range_var.schemaname().is_none()
                && range_var
                    .relname()
                    .is_some_and(|relname| cte_names.contains(&relname));

            if !is_cte_reference {
                references_tables = true;
            }
        }
    });

    references_tables
}

/// If `entire_ast` contains a CTE with alias `alias`, then return the corresponding
/// AST for the query of that CTE.
/// This is used in our multi-step code, but provided here as it's parsing logic
pub(crate) fn parse_with_clause<'a>(entire_ast: Node<'a>, alias: &String) -> Option<Node<'a>> {
    let with_clause = match entire_ast {
        Node::SelectStmt(select) => select.with_clause(),
        Node::UpdateStmt(update) => update.with_clause(),
        _ => return None,
    }?;

    let ctes = with_clause.ctes();

    for cte in ctes {
        let cte_query = cte.ctequery();

        if let Node::SelectStmt(cte_query) = cte_query
            && !cte_query.values_lists().is_empty()
        {
            // If it does NOT have an empty VALUES list, then it has already been re-written by us (or we don't need to eval it)
            continue;
        }

        if let Some(cte_name) = cte.ctename()
            && cte_name == alias
        {
            return Some(cte.ctequery());
        }
    }

    None
}
