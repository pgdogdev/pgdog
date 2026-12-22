use std::{collections::HashSet, fmt::Display, sync::Arc};

use anyhow::anyhow;
use pg_stream::PgConnection;
use tokio::{
    net::TcpStream,
    sync::{Mutex, mpsc},
    task::JoinSet,
};

use crate::integration::subqueries::{
    TABLES, setup_subqueries_suite,
    wire::{self, Field, Protocol, WireMessage},
};

/// Execute `tests` with `workers_names` amount of workers, using the table suffixes
/// provided in `worker_names`. This occurs in parallel
pub async fn run_tests_for_case(
    tests: Vec<TestCase>,
    worker_names: Vec<String>,
) -> Vec<(usize, Vec<TestCase>)> {
    let (tx, rx) = mpsc::channel::<TestCase>(1000);
    let rx = Arc::new(Mutex::new(rx));

    let mut join_set = JoinSet::new();

    for worker_name in worker_names {
        let rx = Arc::clone(&rx);

        join_set.spawn(async move {
            let mut direct_conn = wire::connect(5432, "testing").await;
            let mut sharded_conn = wire::connect(6432, "pgdog_sharded_subqueries").await;

            let mut success = 0usize;
            let mut fail: Vec<TestCase> = Vec::new();
            loop {
                let job: Option<TestCase> = {
                    let mut lock = rx.lock().await;
                    lock.recv().await
                };

                let Some(job) = job else {
                    break;
                };

                let result = execute_test_case(
                    &job,
                    worker_name.as_str(),
                    &mut direct_conn,
                    &mut sharded_conn,
                )
                .await;

                if let Err(err) = result {
                    println!("FAILED HERE: {} {}\n{err:?}", worker_name.as_str(), job.sql);
                    // TRUNCATE in case leftover state from error
                    setup_subqueries_suite(worker_name.as_str(), false).await;

                    // Re-connect in case we broke PgDog
                    direct_conn = wire::connect(5432, "testing").await;
                    sharded_conn = wire::connect(6432, "pgdog_sharded_subqueries").await;

                    fail.push(job);
                } else {
                    success += 1;
                }
            }

            (success, fail)
        });
    }

    for test in tests {
        tx.send(test).await.unwrap();
    }

    drop(tx);

    join_set.join_all().await
}

// TODO(jkaczman): complete context in nearby comment to assert...
//         - (3) ordered vs unordered
//
// TODO(jkaczman): PREPARE
pub(crate) async fn execute_test_case(
    commands: &TestCase,
    suffix: &str,
    direct_conn: &mut PgConnection<TcpStream>,
    sharded_conn: &mut PgConnection<TcpStream>,
) -> Result<(), anyhow::Error> {
    let mut pgdog_sql = commands.sql.clone();
    let mut postgres_sql = commands
        .custom_postgres_validation
        .clone()
        .unwrap_or(commands.sql.clone());

    for table in TABLES {
        pgdog_sql = pgdog_sql.replace(table, format!("{table}_{suffix}").as_str());
        postgres_sql = postgres_sql.replace(table, format!("{table}_{suffix}").as_str());
    }

    for protocol in [Protocol::Simple, Protocol::Extended] {
        // Don't run with bind params in simple protocol.
        if protocol == Protocol::Simple && !commands.bind_params.is_empty() {
            continue;
        }

        if let Some(expected_error) = &commands.expected_error {
            let actual = wire::run(
                sharded_conn,
                pgdog_sql.clone(),
                protocol,
                Some(commands),
                suffix,
                false,
            )
            .await?;

            let has_expected_error = actual.iter().any(|message| {
                matches!(message, WireMessage::Error { message, .. } if message == expected_error)
            });

            if !has_expected_error {
                return Err(anyhow!(
                    "{protocol:?} protocol {pgdog_sql},\n expected error = {expected_error:?}, \nactual = {actual:#?}"
                ));
            }

            println!("[SUCCESS] {protocol:?} with {pgdog_sql}!");
            continue;
        }

        let expected = wire::run(
            direct_conn,
            postgres_sql.clone(),
            protocol,
            Some(commands),
            suffix,
            true,
        )
        .await?;

        let actual = wire::run(
            sharded_conn,
            pgdog_sql.clone(),
            protocol,
            Some(commands),
            suffix,
            false,
        )
        .await?;

        if !messages_are_equal(&expected, &actual, commands.exclude_col.as_deref()) {
            return Err(anyhow!(
                "{protocol:?} protocol {pgdog_sql},\n expected = {expected:#?}, \nactual = {actual:#?}"
            ));
        }

        if let Some(unique_col) = &commands.unique_col
            && !has_unique_values(&actual, unique_col)
        {
            return Err(anyhow!(
                "{protocol:?} protocol {pgdog_sql}: {unique_col} col has NULL or duplicate values, actual = {actual:#?}"
            ));
        }

        // Run `command_to_verify` (e.g., SELECT * ALL ...) to ensure the rows are equal on each.
        for command_to_verify in &commands.commands_to_verify {
            let mut command_to_verify = command_to_verify.to_string();

            for table in TABLES {
                command_to_verify =
                    command_to_verify.replace(table, format!("{table}_{suffix}").as_str());
            }

            let expected = wire::run(
                direct_conn,
                command_to_verify.to_string(),
                protocol,
                None,
                suffix,
                true,
            )
            .await?;

            let actual = wire::run(
                sharded_conn,
                command_to_verify.to_string(),
                protocol,
                None,
                suffix,
                false,
            )
            .await?;

            if !messages_are_equal(&expected, &actual, commands.exclude_col.as_deref()) {
                println!("FAIL {protocol:?} {command_to_verify}");
                return Err(anyhow!("verifying mismatch"));
            }

            if let Some(unique_col) = &commands.unique_col
                && !has_unique_values(&actual, unique_col)
            {
                return Err(anyhow!(
                    "{protocol:?} protocol {command_to_verify}: {unique_col} col has NULL or duplicate values, actual = {actual:#?}"
                ));
            }
        }

        // Run after modifying something with an INSERT/UPDATE/etc to reset
        // back to the original tables + data.
        if commands.data_modifying {
            setup_subqueries_suite(suffix, false).await;
        }

        println!("[SUCCESS] {protocol:?} with {pgdog_sql}!");
    }

    Ok(())
}

/// Determine if `expected` (originating from Postgres) and `actual` (originating from PgDog)
/// are equal. If `exclude_col` is Some(..), then the column is not compared between the two,
/// and is always considered 'equal' (unless Postgres emits an error due to an improper INSERT, etc)
fn messages_are_equal(
    expected: &[WireMessage],
    actual: &[WireMessage],
    exclude_col: Option<&str>,
) -> bool {
    if expected == actual {
        return true;
    }

    if let Some(exclude_col) = exclude_col {
        if expected.len() != actual.len() {
            return false;
        }

        let mut row_description_of_expected = None;

        // Now try comparing everything *except for* the column in `exclude_col`
        for (expected_message, actual_message) in expected.iter().zip(actual.iter()) {
            if let WireMessage::RowDescription(expected_rd) = expected_message {
                row_description_of_expected = Some(expected_rd);
            }

            let both_data_rows = matches!(
                (expected_message, actual_message),
                (WireMessage::DataRow(_), WireMessage::DataRow(_))
            );

            if !both_data_rows && expected_message != actual_message {
                return false;
            }

            if let WireMessage::DataRow(expected_row) = expected_message
                && let WireMessage::DataRow(actual_row) = actual_message
                && expected_row != actual_row
            {
                for (col_idx, (expected_col, actual_col)) in
                    expected_row.iter().zip(actual_row.iter()).enumerate()
                {
                    if expected_col != actual_col {
                        let column_failed_on: &Field =
                            row_description_of_expected.unwrap().get(col_idx).unwrap();

                        if column_failed_on.name != exclude_col {
                            return false;
                        }
                    }
                }
            }
        }

        return true;
    }

    false
}

/// When the `exlcude_col` comment assertion option is used for a given test case,
/// we want to have the ability to still be able to assert on the values that
/// we can't exactly compare as-is to Postgres due to something unique to us specifically,
/// e.g., injecting primary key ids. This is another option `unique_col`, that allows
/// assertion that case to ensure that the `unique_col` column is truly unique across shards.
fn has_unique_values(messages: &[WireMessage], unique_col: &str) -> bool {
    let mut unique_col_index = None;
    let mut values = HashSet::new();

    for message in messages {
        match message {
            WireMessage::RowDescription(fields) => {
                unique_col_index = fields.iter().position(|field| field.name == unique_col);
            }

            WireMessage::DataRow(row) => {
                let Some(unique_col_index) = unique_col_index else {
                    continue;
                };

                let Some(value) = &row[unique_col_index] else {
                    return false;
                };

                if !values.insert(value) {
                    return false;
                }
            }

            _ => {}
        }
    }

    true
}

impl Display for TestCase {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(fmt, "{}", self.sql)
    }
}

pub struct TestCase {
    /// Internal identifier unique to the test case to find relevant queries
    /// in `pg_stat_statements`
    pub identifier: usize,

    /// SQL to execute as the test
    pub sql: String,

    /// If we want to target a specific test, instead of running the
    /// entire suite in parallel, then we should be able to specify
    /// that this is the only test we want to run (via optional name)
    pub name: Option<String>,

    /// Runs these (in order) after performing the action to determine
    /// if the test was successful, e.g., if we don't want to add
    /// a RETURNING * after an UPDATE, DELETE, etc. to ensure
    /// that the table is in the same state as the Postgres
    /// instance.
    pub commands_to_verify: Vec<String>,

    /// The SQL contains an INSERT, UPDATE or DELETE, so the tables
    /// are reset with fresh data after each run.
    pub data_modifying: bool,

    /// Assuming an continuous increasing order: $1, $2, $3...
    /// Not all of these will be Strings; they haven't been parsed yet,
    /// so they could be integers, floats... or Strings.
    pub bind_params: Vec<String>,

    /// Lets us assert on an exact amount of statements executed for statements containing subqueries,
    /// as well as their general routing (by seeing which ones end up on what shards)
    ///
    /// Optional `sql: <query>` comment after `route` comment also asserts exact query ran
    pub routing_expectations: Vec<ExpectedStatement>,

    /// Specified a query different from `sql` that we want to run
    /// on Postgres to validate `sql` ran on PgDog. Notably,
    /// this can be used when we have non-deterministic (e.g.,
    /// from non-deterministic functions like unique_id) data
    /// to consider to compare between the two. Usually
    /// used in concert with `exclude_col`
    pub custom_postgres_validation: Option<String>,

    /// Exclude this column from being considered in the comparison between the
    /// query executed on Postgres and the query executed
    /// on PgDog.
    pub exclude_col: Option<String>,

    /// If specified, asserts that, for all rows returned, the `unique_col` column is unique.
    /// Useful to ensure we don't have NULL columns or unexpecetd duplicates in situations where we can't
    /// assert validity against Postgres when we're reliant on `exclude_col` option.
    pub unique_col: Option<String>,

    /// The error message that we expect to be returned (`-- error: <message>`).
    ///
    /// We don't run these cases on Postgres (as it should run just fine); usually this indicates we don't support this query yet, but
    /// don't want it to return wrong rows.
    pub expected_error: Option<String>,
}

const SHARDS: usize = 2;

#[derive(PartialEq, Debug, Clone)]
pub enum ExpectedShards {
    // `route <type>: 0,1`
    Shards(Vec<usize>),

    // `route <type>: any` (proxy picks shard)
    Any,
}

// Statement that we expect proxy to send to the shards (`route <type>: <shards>`).
#[derive(PartialEq, Debug, Clone)]
pub struct ExpectedStatement {
    pub statement_type: StatementType,

    pub shards: ExpectedShards,

    // Optional `sql: <query>` comment after `route` comment also asserts exact query ran
    pub sql: Option<String>,

    // Number of calls that the statement would run per shard, e.g., 5 for `sql(5x): <query>` (or, if unspecified, 1 for `sql: <query>`)
    // Primarily used to test recursive logic that runs the same statement w/ unnest bind param ararys w/ diff bind values but
    // is otherwise indistinguisable.
    pub calls: usize,
}

impl ExpectedStatement {
    // Returns true if `actual_query` (from pg_stat_monitor) eq the statement type, the query text and the number of calls that we expect.
    pub fn matches(&self, actual_query: &str, actual_calls: usize, table_suffix: &str) -> bool {
        if StatementType::parse(actual_query) != self.statement_type || actual_calls != self.calls {
            return false;
        }

        let Some(expected_sql) = self.sql.as_ref() else {
            return true;
        };

        let mut expected_sql = expected_sql.clone();
        for table in TABLES {
            expected_sql = expected_sql.replace(table, format!("{table}_{table_suffix}").as_str());
        }

        without_formatting(expected_sql.as_str()) == without_formatting(actual_query)
    }
}

// Returns the query with single spaces between the words and without the semicolon at the end,
// to ensure that we can write `sql:` comments without matching the whitespace
fn without_formatting(query: &str) -> String {
    query
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(';')
        .trim_end()
        .to_string()
}

#[derive(PartialEq, Debug, Clone)]
pub enum StatementType {
    Select,
    Insert,
    Update,
    Delete,
}

impl StatementType {
    pub fn parse(query: &str) -> Self {
        let query = query.to_lowercase();
        if query.starts_with("insert") {
            StatementType::Insert
        } else if query.starts_with("update") {
            StatementType::Update
        } else if query.starts_with("delete") {
            StatementType::Delete
        } else if query.contains("select") {
            // This deliberately uses `contains` instead of `starts_with` to match on CTEs.
            // Also deliberately matched last to match INSERT / UPDATE / DELETE beforehand.
            StatementType::Select
        } else {
            panic!("Unknown query type! {query:?}");
        }
    }
}

impl TestCase {
    pub(crate) fn new(sql: String, stripped_case: &str, identifier: usize) -> Option<Self> {
        let lines = stripped_case.split("--");

        // TODO(jkaczman): might be worthwhile in the future
        // to instead make these dynamically put into a map
        // as opposed to optional in a struct (maybe)
        let mut commands_to_verify: Vec<String> = Vec::new();
        let mut name: Option<String> = None;
        let mut custom_postgres_validation: Option<String> = None;
        let mut exclude_col: Option<String> = None;
        let mut unique_col: Option<String> = None;
        let mut expected_error: Option<String> = None;

        let mut routing_expectations: Vec<ExpectedStatement> = Vec::new();

        // Assume an order of $1, $2, $3... (continuous increasing)
        let mut bind_params: Vec<String> = Vec::new();

        let mut remaining_lines = lines.clone().peekable();
        while let Some(line) = remaining_lines.next() {
            let line = line.trim();

            // Can have cases where we don't want them executed yet (e.g.,
            // if we have TODO cases for later and we want to expand on our
            // current functionality, but they'd fail right now)
            if line.eq("marked TODO") {
                return None;
            }

            if line.starts_with("verify: ") {
                commands_to_verify.push(line.trim().replace("verify: ", ""));
            } else if line.starts_with("name") {
                name = Some(line.trim().replace("name: ", ""));
            } else if line.starts_with("$") {
                // We'll support any number of arbitrary bind parameters (one per line)
                // $<number> = <content>
                let content_for_param: &str = line.split("=").nth(1).unwrap();
                let content_for_param: &str = content_for_param.trim();

                bind_params.push(content_for_param.to_string());
            } else if line.starts_with("custom_postgres_validation") {
                custom_postgres_validation =
                    Some(line.trim().replace("custom_postgres_validation: ", ""));
            } else if line.starts_with("exclude_col") {
                exclude_col = Some(line.trim().replace("exclude_col: ", ""));
            } else if line.starts_with("unique_col") {
                unique_col = Some(line.trim().replace("unique_col: ", ""));
            } else if line.starts_with("error: ") {
                expected_error = Some(line.trim().replace("error: ", ""));
            } else if line.starts_with("route") {
                let statement_type =
                    StatementType::parse(line.split(" ").nth(1).unwrap().trim_end_matches(':'));
                let shards = line.split(" ").nth(2).unwrap();

                // `sql: <query>` for statement that is ran 1x
                // `sql(5x): <query>` for statement that shards run 5 times
                let (sql, calls) = remaining_lines
                    .next_if(|next_line| next_line.trim().starts_with("sql"))
                    .map(|sql_line| {
                        let (prefix, query) = sql_line.trim().split_once(": ").unwrap();

                        let calls = match prefix.strip_prefix("sql(") {
                            Some(calls) => calls.trim_end_matches("x)").parse().unwrap(),
                            None => 1,
                        };

                        (Some(query.to_string()), calls)
                    })
                    .unwrap_or((None, 1));

                let shards = if shards == "any" {
                    ExpectedShards::Any
                } else {
                    ExpectedShards::Shards(
                        shards
                            .split(",")
                            .map(|shard| shard.parse().unwrap())
                            .collect(),
                    )
                };

                routing_expectations.push(ExpectedStatement {
                    statement_type,
                    shards,
                    sql,
                    calls,
                });
            } else if line.starts_with("sql: ") || line.starts_with("sql(") {
                panic!(
                    "`sql:` has to be right after the `route` comment of the statement: {line:?}"
                );
            }
        }

        // Guard against these cases.
        if sql.trim().is_empty() {
            panic!("Found empty SQL case lines: {lines:?}");
        }

        let data_modifying =
            sql.contains("INSERT") || sql.contains("DELETE") || sql.contains("UPDATE");

        Some(Self {
            identifier,
            sql,
            name,
            commands_to_verify,
            data_modifying,
            bind_params,
            routing_expectations,
            custom_postgres_validation,
            exclude_col,
            unique_col,
            expected_error,
        })
    }

    // Returns the statements that we expect all shards to run (the first entry is for Shard 0, then Shard 1, and so on),
    // assuming that the proxy sends `route <type>: any` statements to the `any_shard` shard.
    pub(crate) fn expected_statements_per_shard(
        &self,
        any_shard: usize,
    ) -> Vec<Vec<&ExpectedStatement>> {
        (0..SHARDS)
            .map(|shard| {
                self.routing_expectations
                    .iter()
                    .filter(|statement| match &statement.shards {
                        ExpectedShards::Shards(shards) => shards.contains(&shard),
                        ExpectedShards::Any => shard == any_shard,
                    })
                    .collect()
            })
            .collect()
    }
}
