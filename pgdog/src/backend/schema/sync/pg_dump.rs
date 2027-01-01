//! Schema migration via `pg_dump`.
//!
//! Dumps the source, rewrites it for a sharded destination, then applies the
//! statements for a given [`SyncState`] phase to every destination shard.
//!
//! Always dump the whole schema, never `pg_dump --section` since it could
//! be missing some important data that is required to make the sharding work
//! e.g. foreign keys widening to `bigint` and others.

use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
    str::from_utf8,
};

use lazy_static::lazy_static;
use pg_raw_parse::{Node, NodeMut, Owned, StmtList, make, nodes};
use regex::Regex;
use tracing::{info, trace, warn};

use super::SchemaSyncError;
use crate::backend::replication::logical::run::{RESHARDING_COPY_TABLE, RESHARDING_TABLE};
use crate::{
    backend::{self, Cluster, pool::LbRequest, replication::publisher::PublicationTable},
    config::config,
    frontend::router::parser::{Column, Sequence, Table},
};

fn schema_name(relation: &nodes::RangeVar) -> &str {
    relation.schemaname().unwrap_or("public")
}

/// Drop the index only if an interrupted concurrent build left it INVALID.
fn drop_invalid_index(schema: &str, name: &str) -> Statement {
    let index = table_pattern(schema, name);
    let literal = crate::util::sql::quote_literal(&index);
    Statement::new(format!(
        "DO $pgdog$ BEGIN PERFORM pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_progress_create_index WHERE index_relid = to_regclass({literal}); IF EXISTS (SELECT 1 FROM pg_catalog.pg_index WHERE indexrelid = to_regclass({literal}) AND NOT indisvalid) THEN DROP INDEX {index}; END IF; END $pgdog$",
    ))
}

fn validate_constraint(
    relation: &nodes::RangeVar,
    constraint: &str,
) -> Result<Statement, SchemaSyncError> {
    // TODO: multiple times we create schema.table identifier,
    // make it reusable
    let schema = crate::util::escape_identifier(schema_name(relation));
    let table = crate::util::escape_identifier(
        relation
            .relname()
            .ok_or_else(|| SchemaSyncError::MissingEntity)?,
    );
    let constraint = crate::util::escape_identifier(constraint);
    let only = if relation.inh { "" } else { "ONLY " };

    Ok(Statement::new(format!(
        "ALTER TABLE {only}\"{schema}\".\"{table}\" VALIDATE CONSTRAINT \"{constraint}\""
    )))
}

fn is_integer_type(type_name: &str) -> bool {
    matches!(
        type_name,
        "int4" | "int2" | "serial" | "smallserial" | "integer" | "smallint"
    )
}

fn is_bigint_type(type_name: &str) -> bool {
    matches!(type_name, "int8" | "bigint")
}

/// Determine if a column should be converted to bigint.
///
/// A column should be converted if:
/// 1. It's in the columns_to_convert set (PK/FK that references integer PK), OR
/// 2. It's a child partition column where the parent has bigint and child has integer
fn should_convert_to_bigint<'a>(
    col: &Column<'a>,
    col_type_name: Option<&nodes::TypeName>,
    columns_to_convert: &HashSet<Column<'a>>,
    parent_table: Option<&Table<'a>>,
    parent_column_types: &HashMap<(Table<'a>, &str), &'static str>,
) -> bool {
    // Check if this column is directly marked for conversion (PK/FK)
    if columns_to_convert.contains(col) {
        return true;
    }

    // Check if this is a child partition where parent has bigint
    let Some(parent) = parent_table else {
        return false;
    };

    let Some(&parent_type) = parent_column_types.get(&(*parent, col.name)) else {
        return false;
    };

    if !is_bigint_type(parent_type) {
        return false;
    }

    // Parent has bigint, check if child has integer type
    let Some(type_name) = col_type_name
        .and_then(|n| n.names().iter().next_back())
        .and_then(|s| s.sval())
    else {
        return false;
    };

    is_integer_type(type_name)
}

use tokio::process::Command;

/// A pending dump of one source cluster's schema. Every [`PgDump::dump`]
/// refetches the schema again
#[derive(Debug, Clone)]
pub(crate) struct PgDump {
    source: Cluster,
    publication: String,
    publication_tables_only: bool,
}

fn build_pg_dump_command(
    pg_dump_path: &str,
    addr: &backend::pool::Address,
    auth_secret: &str,
) -> Command {
    let mut command = Command::new(pg_dump_path);
    command
        .kill_on_drop(true)
        .arg("--schema-only")
        .arg("--exclude-table")
        .arg(table_pattern("pgdog", RESHARDING_TABLE))
        .arg("--exclude-table")
        .arg(table_pattern("pgdog", RESHARDING_COPY_TABLE))
        .arg("-h")
        .arg(addr.host.as_str())
        .arg("-p")
        .arg(addr.port.to_string())
        .arg("-U")
        .arg(&addr.user)
        .env("PGPASSWORD", auth_secret)
        .arg("-d")
        .arg(&addr.postgres_database_name);

    if addr.server_auth.is_external_identity() {
        command.env("PGSSLMODE", "require");
    }

    command
}

/// `pg_dump --table` pattern matching exactly one table.
fn table_pattern(schema: &str, name: &str) -> String {
    format!(
        "\"{}\".\"{}\"",
        crate::util::escape_identifier(schema),
        crate::util::escape_identifier(name)
    )
}

impl PgDump {
    /// With `publication_tables_only`, dump just the publication's tables
    /// (and their partition parents) instead of the whole database.
    pub(crate) fn new(source: &Cluster, publication: &str, publication_tables_only: bool) -> Self {
        Self {
            source: source.clone(),
            publication: publication.to_string(),
            publication_tables_only,
        }
    }

    fn table_patterns(tables: &[PublicationTable]) -> Vec<String> {
        let mut patterns = vec![];
        for table in tables {
            for pattern in [
                table_pattern(table.destination_schema(), table.destination_name()),
                table_pattern(&table.schema, &table.name),
            ] {
                if !patterns.contains(&pattern) {
                    patterns.push(pattern);
                }
            }
        }
        patterns
    }

    /// `pg_dump --table` doesn't dump the schemas the tables are in.
    fn create_schemas(tables: &[PublicationTable]) -> String {
        let mut schemas = vec![];
        for table in tables {
            for schema in [table.destination_schema(), table.schema.as_str()] {
                if !schemas.contains(&schema) {
                    schemas.push(schema);
                }
            }
        }
        schemas
            .into_iter()
            .map(|schema| {
                format!(
                    "CREATE SCHEMA IF NOT EXISTS \"{}\";\n",
                    crate::util::escape_identifier(schema)
                )
            })
            .collect()
    }

    fn clean(source: &str) -> String {
        lazy_static! {
            static ref CLEANUP_RE: Regex = Regex::new(r"(?m)^\\(?:un)?restrict.*\n?").unwrap();
        }
        let cleaned = CLEANUP_RE.replace_all(source, "");

        cleaned.to_string()
    }

    /// Dump the source schema.
    ///
    /// Cross-checks the publication's table list on every shard, then runs
    /// `pg_dump --schema-only` against shard 0 only: all shards are assumed to
    /// share a schema, so a mismatch only warns.
    pub(crate) async fn dump(
        &self,
        destination_version: i64,
    ) -> Result<PgDumpOutput, SchemaSyncError> {
        let mut comparison: Vec<PublicationTable> = vec![];
        let addr = self
            .source
            .shards()
            .first()
            .ok_or_else(|| SchemaSyncError::NoDatabases)?
            .pools()
            .first()
            .ok_or_else(|| SchemaSyncError::NoDatabases)?
            .addr()
            .clone();

        info!(
            "loading tables from publication \"{}\" on {} shards [{}]",
            self.publication,
            self.source.shards().len(),
            self.source.name(),
        );

        for (num, shard) in self.source.shards().iter().enumerate() {
            let mut server = shard.primary_or_replica(&LbRequest::default()).await?;
            let tables = PublicationTable::load(&self.publication, &mut server).await?;
            if comparison.is_empty() {
                comparison.extend(tables);
            } else if comparison != tables {
                warn!(
                    "shard {} tables are different [{}, {}]",
                    num,
                    server.addr(),
                    self.source.name()
                );
            }
        }

        if comparison.is_empty() {
            return Err(SchemaSyncError::PublicationNoTables(
                self.publication.clone(),
            ));
        }

        info!("dumping schema [{}, {}]", comparison.len(), addr,);

        let config = config();
        let pg_dump_path = config
            .config
            .replication
            .pg_dump_path
            .to_str()
            .unwrap_or("pg_dump");

        let auth_secret = addr.auth_secrets().await?;
        let mut command = build_pg_dump_command(
            pg_dump_path,
            &addr,
            auth_secret.first().ok_or_else(|| {
                SchemaSyncError::PgDump("server has no configured passwords".into())
            })?,
        );
        if self.publication_tables_only {
            for pattern in Self::table_patterns(&comparison) {
                command.arg("--table").arg(pattern);
            }
        }
        let output = command.output().await?;

        if !output.status.success() {
            let err = from_utf8(&output.stderr)?;
            return Err(SchemaSyncError::PgDump(err.to_string()));
        }

        let original = from_utf8(&output.stdout)?.to_string();
        trace!("[pg_dump (original)] {}", original);

        let mut cleaned = Self::clean(&original);
        if self.publication_tables_only {
            cleaned.insert_str(0, &Self::create_schemas(&comparison));
        }
        trace!("[pg_dump (clean)] {}", cleaned);

        let stmts = pg_raw_parse::parse(&cleaned)?.into_inner();

        Ok(PgDumpOutput {
            stmts,
            original: cleaned,
            destination_version,
        })
    }
}

/// A parsed pg_dump output that every phase of one migration can reuse.
#[derive(Debug)]
pub(crate) struct PgDumpOutput {
    stmts: Owned<StmtList>,
    /// The cleaned SQL text the parse came from. [`PgDumpOutput::statements`]
    /// slices it by each statement's location to recover source verbatim
    /// instead of deparsing, so any change to `clean` must preserve the byte
    /// offsets the parser saw.
    original: String,
    destination_version: i64,
}

pub(crate) use pgdog_stats::SchemaSyncStatement as Statement;
pub(crate) use pgdog_stats::SyncState;

/// The deparsed SQL is copied out: it lives in a Postgres memory context that
/// is freed when the [`pg_raw_parse::DeparseResult`] drops.
fn deparsed<'n, N: Into<Node<'n>>>(node: N) -> Result<Statement, SchemaSyncError> {
    Ok(Statement::new(pg_raw_parse::deparse(node)?.as_str()))
}

macro_rules! deparsed_with {
    ($stmt:expr, $setter:ident) => {
        deparsed(&*make::owned(|mem| {
            let mut stmt = mem.make_unique($stmt);
            stmt.as_mut().$setter(true);
            stmt
        }))
    };
}

/// SQL longer than this is cut short in the log, with an ellipsis. The full
/// text of every statement is available from `schema-sync --dry-run`.
const LOG_CHARS: usize = 200;

pub(crate) struct Collapsed<'a>(pub(crate) &'a str);

impl Display for Collapsed<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let words = self
            .0
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with("--"))
            .flat_map(|line| line.split_whitespace());

        let mut text = String::new();
        for word in words {
            if needs_space(&text, word) {
                text.push(' ');
            }
            text.push_str(word);
        }

        match text.char_indices().nth(LOG_CHARS) {
            Some((cut, _)) => write!(f, "{}…", &text[..cut]),
            None => f.write_str(&text),
        }
    }
}

fn needs_space(text: &str, word: &str) -> bool {
    !text.is_empty() && !text.ends_with(['(', '[']) && !word.starts_with([')', ']', ',', ';'])
}

impl PgDumpOutput {
    /// Get primary key columns that will be bigint on the destination.
    fn integer_primary_key_columns(
        &self,
        column_types: &HashMap<Column<'_>, &str>,
    ) -> HashSet<Column<'_>> {
        let mut result = HashSet::new();

        for stmt in self.stmts.stmts() {
            let Node::AlterTableStmt(alter_stmt) = stmt else {
                continue;
            };

            let Some(relation) = alter_stmt.relation() else {
                continue;
            };

            for cmd in alter_stmt.cmds() {
                let Node::AlterTableCmd(cmd) = cmd else {
                    continue;
                };

                if cmd.subtype != nodes::AlterTableType::AT_AddConstraint {
                    continue;
                }

                let Node::Constraint(cons) = cmd.def() else {
                    continue;
                };

                if cons.contype != nodes::ConstrType::CONSTR_PRIMARY {
                    continue;
                }

                let schema = schema_name(relation);
                let table_name = relation.relname().unwrap_or_default();

                for key in cons.keys() {
                    let Some(col_name) = key.as_str() else {
                        continue;
                    };

                    let column = Column {
                        name: col_name,
                        table: Some(table_name),
                        schema: Some(schema),
                    };
                    if column_types
                        .get(&column)
                        .is_some_and(|t| is_integer_type(t) || is_bigint_type(t))
                    {
                        result.insert(column);
                    }
                }
            }
        }

        result
    }

    /// Get integer foreign key columns (FK columns that reference integer PKs).
    fn integer_foreign_key_columns(
        &self,
        integer_pks: &HashSet<Column<'_>>,
    ) -> HashSet<Column<'_>> {
        let mut result = HashSet::new();

        for stmt in self.stmts.stmts() {
            let Node::AlterTableStmt(alter_stmt) = stmt else {
                continue;
            };

            let Some(fk_table) = alter_stmt.relation() else {
                continue;
            };

            for cmd in alter_stmt.cmds() {
                let Node::AlterTableCmd(cmd) = cmd else {
                    continue;
                };

                if cmd.subtype != nodes::AlterTableType::AT_AddConstraint {
                    continue;
                }

                let Node::Constraint(cons) = cmd.def() else {
                    continue;
                };

                if cons.contype != nodes::ConstrType::CONSTR_FOREIGN {
                    continue;
                }

                let Some(pk_table) = cons.pktable() else {
                    continue;
                };

                let pk_schema = schema_name(pk_table);
                let pk_table_name = pk_table.relname().unwrap_or_default();
                let fk_schema = schema_name(fk_table);
                let fk_table_name = fk_table.relname().unwrap_or_default();

                for (pk_attr, fk_attr) in cons.pk_attrs().iter().zip(cons.fk_attrs()) {
                    let (Some(pk_col), Some(fk_col)) = (pk_attr.as_str(), fk_attr.as_str()) else {
                        continue;
                    };

                    let pk_column = Column {
                        name: pk_col,
                        table: Some(pk_table_name),
                        schema: Some(pk_schema),
                    };

                    if integer_pks.contains(&pk_column) {
                        result.insert(Column {
                            name: fk_col,
                            table: Some(fk_table_name),
                            schema: Some(fk_schema),
                        });
                    }
                }
            }
        }

        result
    }

    /// Get partitioned parent tables (tables with PARTITION BY).
    fn partitioned_tables(&self) -> HashSet<Table<'_>> {
        let mut result = HashSet::new();

        for stmt in self.stmts.stmts() {
            let Node::CreateStmt(create_stmt) = stmt else {
                continue;
            };

            // Tables with partspec are partitioned parent tables
            if create_stmt.partspec().is_some()
                && let Some(relation) = create_stmt.relation()
            {
                result.insert(Table::from(relation));
            }
        }

        result
    }

    /// Get parent-child relationships from ATTACH PARTITION statements.
    /// Returns a map from child table to parent table.
    fn partition_parents(&self) -> HashMap<Table<'_>, Table<'_>> {
        let mut result = HashMap::new();

        for stmt in self.stmts.stmts() {
            let Node::AlterTableStmt(alter_stmt) = stmt else {
                continue;
            };

            let Some(parent_relation) = alter_stmt.relation() else {
                continue;
            };

            for cmd in alter_stmt.cmds() {
                let Node::AlterTableCmd(cmd) = cmd else {
                    continue;
                };

                if cmd.subtype != nodes::AlterTableType::AT_AttachPartition {
                    continue;
                }

                let Node::PartitionCmd(partition_cmd) = cmd.def() else {
                    continue;
                };

                let Some(child_relation) = partition_cmd.name() else {
                    continue;
                };

                let parent = Table::from(parent_relation);
                let child = Table::from(child_relation);
                result.insert(child, parent);
            }
        }

        result
    }

    /// Get column types for partitioned parent tables after bigint conversion.
    /// Returns a map from (parent_table, column_name) to the converted type.
    fn partitioned_parent_column_types(
        &self,
        columns_to_convert: &HashSet<Column<'_>>,
    ) -> HashMap<(Table<'_>, &str), &'static str> {
        let mut result = HashMap::new();
        let partitioned = self.partitioned_tables();

        for stmt in self.stmts.stmts() {
            let Node::CreateStmt(create_stmt) = stmt else {
                continue;
            };

            let Some(relation) = create_stmt.relation() else {
                continue;
            };

            let table = Table::from(relation);
            if !partitioned.contains(&table) {
                continue;
            }

            let schema = table.schema().map(|s| s.name).unwrap_or("public");
            let table_name = table.name;

            for elt in create_stmt.table_elts() {
                let Node::ColumnDef(col_def) = elt else {
                    continue;
                };

                let col = Column {
                    name: col_def.colname().unwrap_or_default(),
                    table: Some(table_name),
                    schema: Some(schema),
                };

                // Check if this column needs conversion
                if columns_to_convert.contains(&col) {
                    result.insert((table, col_def.colname().unwrap_or_default()), "int8");
                } else if let Some(type_name) = col_def.type_name()
                    && let Some(last_name) = type_name.names().iter().next_back()
                {
                    // Store original type for non-converted columns
                    let type_str = match last_name.sval() {
                        Some("int4") => "int4",
                        Some(name) if is_bigint_type(name) => "int8",
                        _ => continue, // Only track integer types
                    };
                    result.insert((table, col_def.colname().unwrap_or_default()), type_str);
                }
            }
        }

        result
    }

    /// Get all column types from CREATE TABLE statements.
    fn column_types(&self) -> HashMap<Column<'_>, &str> {
        let mut result = HashMap::new();

        for stmt in self.stmts.stmts() {
            let Node::CreateStmt(create_stmt) = stmt else {
                continue;
            };

            let Some(relation) = create_stmt.relation() else {
                continue;
            };

            let schema = schema_name(relation);
            let table_name = relation.relname().unwrap_or_default();

            for elt in create_stmt.table_elts() {
                let Node::ColumnDef(col_def) = elt else {
                    continue;
                };

                if let Some(type_name) = col_def.type_name()
                    && let Some(last_name) = type_name.names().iter().next_back()
                {
                    result.insert(
                        Column {
                            schema: Some(schema),
                            table: Some(table_name),
                            name: col_def.colname().unwrap_or_default(),
                        },
                        last_name.sval().unwrap_or_default(),
                    );
                }
            }
        }

        result
    }

    /// Rewrite the schema and return the slice of it belonging to `state`.
    pub(crate) fn statements(&self, state: SyncState) -> Result<Vec<Statement>, SchemaSyncError> {
        let mut result = vec![];

        // Get integer PK and FK columns that need bigint conversion
        let column_types = self.column_types();
        let integer_pks = self.integer_primary_key_columns(&column_types);
        let mut columns_to_convert = self.integer_foreign_key_columns(&integer_pks);
        columns_to_convert.extend(integer_pks);
        columns_to_convert.retain(|col| column_types.get(col).is_some_and(|t| is_integer_type(t)));

        // Get partitioned parent column types and parent-child relationships
        let parent_column_types = self.partitioned_parent_column_types(&columns_to_convert);
        let partition_parents = self.partition_parents();
        let partitioned_tables = if self.destination_version < 180_000 {
            self.partitioned_tables()
        } else {
            HashSet::new()
        };

        for stmt in self.stmts.into_iter() {
            let original = self
                .original
                .get(stmt.stmt_location as usize..(stmt.stmt_location + stmt.stmt_len) as usize)
                .ok_or_else(|| SchemaSyncError::StmtOutOfBounds)?;

            match stmt.stmt() {
                Node::CreateStmt(create_stmt) => {
                    let table = create_stmt.relation().map(Table::from).unwrap_or_default();

                    let stmt = make::owned(|mem| {
                        let mut stmt = mem.make_unique(create_stmt);
                        stmt.as_mut().set_if_not_exists(true);

                        // Get table info
                        let schema = table.schema().map(|s| s.name).unwrap_or("public");
                        let table_name = table.name;

                        // Check if this table is a child partition
                        let parent_table = partition_parents.get(&table);

                        // Convert integer PK/FK columns to bigint
                        for elt in stmt.as_mut().table_elts_mut() {
                            let NodeMut::ColumnDef(mut col_def) = elt else {
                                continue;
                            };

                            let col = Column {
                                name: col_def.colname().unwrap_or_default(),
                                table: Some(table_name),
                                schema: Some(schema),
                            };

                            if should_convert_to_bigint(
                                &col,
                                col_def.type_name(),
                                &columns_to_convert,
                                parent_table,
                                &parent_column_types,
                            ) && let Some(mut type_name) = col_def.type_name_mut()
                            {
                                type_name.set_names(mem.make_list(&[
                                    mem.make_string(Some("pg_catalog")),
                                    mem.make_string(Some("int8")),
                                ]));
                            }
                        }
                        stmt
                    });

                    if state == SyncState::PreData {
                        result.push(deparsed(&*stmt)?);
                    }
                }

                Node::CreateSeqStmt(stmt) => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_if_not_exists)?);
                    }
                }

                Node::CreateExtensionStmt(stmt) => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_if_not_exists)?);
                    }
                }

                Node::CreateSchemaStmt(stmt) => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_if_not_exists)?);
                    }
                }

                Node::AlterTableStmt(stmt) => {
                    for cmd in stmt.cmds() {
                        if let Node::AlterTableCmd(cmd) = cmd {
                            match cmd.subtype {
                                nodes::AlterTableType::AT_AddConstraint => {
                                    if let Node::Constraint(cons) = cmd.def() {
                                        // Only allow primary key constraints.
                                        if matches!(
                                            cons.contype,
                                            nodes::ConstrType::CONSTR_PRIMARY
                                                | nodes::ConstrType::CONSTR_NOTNULL
                                                | nodes::ConstrType::CONSTR_NULL
                                        ) {
                                            // Integer PKs are already tracked and converted
                                            // to bigint in CreateStmt handler
                                            if state == SyncState::PreData {
                                                result.push(
                                                    Statement::new(original).set_skip_if_exists(),
                                                );
                                            }
                                        } else if cons.contype == nodes::ConstrType::CONSTR_FOREIGN
                                        {
                                            let partitioned =
                                                stmt.relation().is_some_and(|relation| {
                                                    partitioned_tables
                                                        .contains(&Table::from(relation))
                                                });
                                            let defer_validation =
                                                !cons.skip_validation && !partitioned;

                                            let statement = match (state, defer_validation) {
                                                (SyncState::PostData, true) => {
                                                    Statement::new(format!(
                                                        "{} NOT VALID",
                                                        original.trim_end().trim_end_matches(';')
                                                    ))
                                                    .set_skip_if_exists()
                                                }
                                                (SyncState::PostData, false) => {
                                                    let statement = Statement::new(original)
                                                        .set_skip_if_exists();
                                                    if partitioned {
                                                        statement.set_ignore_errors()
                                                    } else {
                                                        statement
                                                    }
                                                }
                                                (SyncState::PostDataValidation, true) => {
                                                    let relation =
                                                        stmt.relation().ok_or_else(|| {
                                                            SchemaSyncError::MissingEntity
                                                        })?;
                                                    let constraint =
                                                        cons.conname().ok_or_else(|| {
                                                            SchemaSyncError::MissingEntity
                                                        })?;
                                                    validate_constraint(relation, constraint)?
                                                }
                                                _ => continue,
                                            };
                                            result.push(statement);
                                        } else if state == SyncState::PostData {
                                            result.push(
                                                Statement::new(original).set_skip_if_exists(),
                                            );
                                        }
                                    }
                                }
                                nodes::AlterTableType::AT_AttachPartition => {
                                    match stmt.objtype {
                                        // Index partitions need to be attached to indexes,
                                        // which we create in the post-data step.
                                        nodes::ObjectType::OBJECT_INDEX => {
                                            if state == SyncState::PostData {
                                                result.push(
                                                    Statement::new(original).set_skip_if_exists(),
                                                );
                                            }
                                        }

                                        // Table partitions are attached in pre-data
                                        // after the partition tables are created.
                                        nodes::ObjectType::OBJECT_TABLE => {
                                            if state == SyncState::PreData {
                                                result.push(
                                                    Statement::new(original).set_skip_if_exists(),
                                                );
                                            }
                                        }

                                        _ => {
                                            if state == SyncState::PreData {
                                                result.push(
                                                    Statement::new(original).set_skip_if_exists(),
                                                );
                                            }
                                        }
                                    }
                                }

                                nodes::AlterTableType::AT_ColumnDefault => {
                                    if state == SyncState::PreData {
                                        result.push(Statement::new(original));
                                    }
                                }

                                nodes::AlterTableType::AT_AddIdentity => (),

                                // REPLICA IDENTITY USING INDEX references an
                                // index, which is created in the post-data
                                // step. In pre-data it fails, and a restore
                                // that ignores errors silently leaves the
                                // table with its default identity. FULL,
                                // NOTHING and DEFAULT ride along: the table
                                // exists either way.
                                nodes::AlterTableType::AT_ReplicaIdentity => {
                                    if state == SyncState::PostData {
                                        result.push(Statement::new(original));
                                    }
                                }

                                nodes::AlterTableType::AT_AddInherit => {
                                    if state == SyncState::PreData {
                                        result.push(Statement::new(original).set_skip_if_exists());
                                    }
                                }

                                nodes::AlterTableType::AT_ClusterOn => {
                                    if state == SyncState::PostData {
                                        result.push(Statement::new(original));
                                    }
                                }

                                // AlterTableType::AtChangeOwner => {
                                //     continue; // Don't change owners, for now.
                                // }
                                _ => {
                                    let phase = if stmt.objtype == nodes::ObjectType::OBJECT_INDEX {
                                        SyncState::PostData
                                    } else {
                                        SyncState::PreData
                                    };
                                    if state == phase {
                                        result.push(Statement::new(original));
                                    }
                                }
                            }
                        }
                    }
                }

                Node::CreateTrigStmt(stmt) => {
                    if state == SyncState::PreData {
                        if stmt.isconstraint {
                            result.push(Statement::new(original).set_skip_if_exists());
                        } else {
                            result.push(deparsed_with!(stmt, set_replace)?);
                        }
                    }
                }

                Node::CreatePublicationStmt(stmt) => {
                    if state == SyncState::PreData {
                        // DROP first for idempotency
                        result.push(Statement::new(format!(
                            "DROP PUBLICATION IF EXISTS \"{}\"",
                            crate::util::escape_identifier(stmt.pubname().unwrap_or_default())
                        )));
                        result.push(Statement::new(original).set_skip_if_exists());
                    }
                }

                Node::AlterPublicationStmt(_) => {
                    if state == SyncState::PreData {
                        result.push(Statement::new(original).set_skip_if_exists());
                    }
                }

                // Skip these.
                Node::CreateSubscriptionStmt(_) | Node::AlterSubscriptionStmt(_) => (),

                Node::AlterSeqStmt(stmt) => {
                    if matches!(state, SyncState::PreData | SyncState::Cutover) {
                        let sequence = stmt
                            .sequence()
                            .map(Table::from)
                            .ok_or_else(|| SchemaSyncError::MissingEntity)?;
                        let sequence = Sequence::from(sequence);
                        let column = stmt
                            .options()
                            .first()
                            .ok_or_else(|| SchemaSyncError::MissingEntity)?;
                        let column =
                            Column::try_from(column).map_err(|_| SchemaSyncError::MissingEntity)?;

                        if state == SyncState::PreData {
                            result.push(Statement::new(original));
                        } else if state == SyncState::Cutover {
                            let sql = sequence
                                .setval_from_column(&column)
                                .map_err(|_| SchemaSyncError::MissingEntity)?;
                            result.push(Statement::new(sql))
                        }
                    }
                }

                Node::IndexStmt(stmt) => {
                    if state == SyncState::PostData {
                        // pg_dump writes `ON ONLY` (inh = false) only for the index of a partitioned
                        // parent. Such an index is INVALID until every child index is attached, and
                        // a drop also drops its attached children, so it is never dropped here.
                        let is_partitioned = !stmt.relation().is_some_and(|relation| relation.inh);
                        let changed_stmt = make::owned(|mem| {
                            let mut stmt = mem.make_unique(&*stmt);
                            stmt.as_mut().set_concurrent(!is_partitioned); // ONLY used for partitioned tables, which can't be created concurrently.
                            stmt.as_mut().set_if_not_exists(true);
                            stmt
                        });

                        if !is_partitioned {
                            result.push(drop_invalid_index(
                                stmt.relation().map(schema_name).unwrap_or("public"),
                                stmt.idxname().expect("name always present"),
                            ));
                        }

                        result.push(deparsed(&*changed_stmt)?);
                    }
                }

                Node::ViewStmt(stmt) => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_replace)?);
                    }
                }

                Node::CreateTableAsStmt(stmt) => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_if_not_exists)?);
                    }
                }

                Node::CreateFunctionStmt(stmt) => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_replace)?);
                    }
                }

                Node::DefineStmt(stmt) if stmt.kind == nodes::ObjectType::OBJECT_AGGREGATE => {
                    if state == SyncState::PreData {
                        result.push(deparsed_with!(stmt, set_replace)?);
                    }
                }

                Node::AlterOwnerStmt(stmt) => match stmt.object_type {
                    nodes::ObjectType::OBJECT_PUBLICATION => continue,
                    nodes::ObjectType::OBJECT_EVENT_TRIGGER => {
                        if state == SyncState::PostData {
                            result.push(Statement::new(original).set_ignore_errors());
                        }
                    }
                    _ => {
                        if state == SyncState::PreData {
                            result.push(Statement::new(original));
                        }
                    }
                },

                Node::CreateEnumStmt(_)
                | Node::CreateDomainStmt(_)
                | Node::CompositeTypeStmt(_)
                | Node::CreateRangeStmt(_)
                | Node::DefineStmt(_)
                | Node::CreateCastStmt(_)
                | Node::CreateOpClassStmt(_)
                | Node::CreateOpFamilyStmt(_)
                | Node::CreateConversionStmt(_)
                | Node::CreateAmStmt(_)
                | Node::CreatePolicyStmt(_)
                | Node::RuleStmt(_)
                | Node::CreateStatsStmt(_)
                | Node::CreateFdwStmt(_)
                | Node::CreateForeignServerStmt(_)
                | Node::CreateUserMappingStmt(_) => {
                    if state == SyncState::PreData {
                        result.push(Statement::new(original).set_skip_if_exists());
                    }
                }

                Node::CreateEventTrigStmt(_) => {
                    if state == SyncState::PostData {
                        result.push(
                            Statement::new(original)
                                .set_skip_if_exists()
                                .set_ignore_errors(),
                        );
                    }
                }

                Node::AlterEventTrigStmt(_) => {
                    if state == SyncState::PostData {
                        result.push(Statement::new(original).set_ignore_errors());
                    }
                }

                Node::Invalid(node) if node.type_ == nodes::NodeTag::T_CreateForeignTableStmt => {
                    if state == SyncState::PreData {
                        result.push(Statement::new(original).set_skip_if_exists());
                    }
                }

                Node::VariableSetStmt(stmt) => {
                    if state == SyncState::PreData && stmt.name() == Some("check_function_bodies") {
                        result.push(Statement::new(original));
                    }
                }
                Node::CommentStmt(stmt)
                    if matches!(
                        stmt.objtype,
                        nodes::ObjectType::OBJECT_INDEX
                            | nodes::ObjectType::OBJECT_TABCONSTRAINT
                            | nodes::ObjectType::OBJECT_EVENT_TRIGGER
                    ) =>
                {
                    if state == SyncState::PostData {
                        result.push(Statement::new(original).set_ignore_errors());
                    }
                }

                Node::SelectStmt(_) => continue,
                _ => {
                    if state == SyncState::PreData {
                        result.push(Statement::new(original));
                    }
                }
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod test {
    use std::ffi::OsStr;

    use crate::config::ServerAuth;

    use super::*;

    #[tokio::test]
    async fn test_pg_dump_execute() {
        let cluster = Cluster::new_test_single_shard(&config());
        let _pg_dump = PgDump::new(&cluster, "test_pg_dump_execute", false);
    }

    #[test]
    fn test_table_patterns_and_schemas_include_partition_parents() {
        let tables = [
            PublicationTable {
                schema: "sales".into(),
                name: "orders".into(),
                ..Default::default()
            },
            PublicationTable {
                schema: "sales".into(),
                name: "events_2026".into(),
                parent_schema: "sales".into(),
                parent_name: "events".into(),
                ..Default::default()
            },
            PublicationTable {
                schema: "sales".into(),
                name: "events_2027".into(),
                parent_schema: "sales".into(),
                parent_name: "events".into(),
                ..Default::default()
            },
            PublicationTable {
                schema: "My \"Schema\"".into(),
                name: "T".into(),
                ..Default::default()
            },
        ];

        assert_eq!(
            PgDump::table_patterns(&tables),
            [
                r#""sales"."orders""#,
                r#""sales"."events""#,
                r#""sales"."events_2026""#,
                r#""sales"."events_2027""#,
                r#""My ""Schema"""."T""#,
            ]
        );
        assert_eq!(
            PgDump::create_schemas(&tables),
            "CREATE SCHEMA IF NOT EXISTS \"sales\";\n\
             CREATE SCHEMA IF NOT EXISTS \"My \"\"Schema\"\"\";\n"
        );
    }

    #[test]
    fn test_build_pg_dump_command_sets_password_env() {
        let addr = backend::pool::Address::new_test();
        let command = build_pg_dump_command("pg_dump", &addr, "secret");

        let env = command
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == OsStr::new("PGPASSWORD"))
            .and_then(|(_, value)| value);

        assert_eq!(env, Some(OsStr::new("secret")));

        let sslmode = command
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == OsStr::new("PGSSLMODE"))
            .and_then(|(_, value)| value);

        assert_eq!(sslmode, None);
    }

    #[test]
    fn test_build_pg_dump_command_excludes_resharding_tables() {
        let addr = backend::pool::Address::new_test();
        let command = build_pg_dump_command("pg_dump", &addr, "secret");

        let args: Vec<_> = command.as_std().get_args().collect();
        let excluded: Vec<_> = args
            .windows(2)
            .filter(|pair| pair[0] == "--exclude-table")
            .map(|pair| pair[1])
            .collect();

        assert_eq!(
            excluded,
            [
                OsStr::new(&table_pattern("pgdog", RESHARDING_TABLE)),
                OsStr::new(&table_pattern("pgdog", RESHARDING_COPY_TABLE)),
            ]
        );
    }

    #[test]
    fn test_build_pg_dump_command_sets_tls_for_rds_iam() {
        let mut addr = backend::pool::Address::new_test();
        addr.server_auth = ServerAuth::RdsIam;
        let command = build_pg_dump_command("pg_dump", &addr, "token");

        let sslmode = command
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == OsStr::new("PGSSLMODE"))
            .and_then(|(_, value)| value);

        assert_eq!(sslmode, Some(OsStr::new("require")));
    }

    #[test]
    fn test_build_pg_dump_command_sets_tls_for_azure_workload_identity() {
        let mut addr = backend::pool::Address::new_test();
        addr.server_auth = ServerAuth::AzureWorkloadIdentity;
        let command = build_pg_dump_command("pg_dump", &addr, "token");

        let sslmode = command
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == OsStr::new("PGSSLMODE"))
            .and_then(|(_, value)| value);

        assert_eq!(sslmode, Some(OsStr::new("require")));
    }

    #[test]
    fn test_specific_dump() {
        let dump = r#"
-- PostgreSQL database dump
--

\restrict nu6jB5ogH2xGMn2dB3dMyMbSZ2PsVDqB2IaWK6zZVjngeba0UrnmxMy6s63SwzR

-- Dumped from database version 16.6
-- Dumped by pg_dump version 16.10 (Ubuntu 16.10-0ubuntu0.24.04.1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: users; Type: TABLE; Schema: public; Owner: pgdog-4
--

CREATE TABLE public.users (
    id bigint NOT NULL,
    email character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE public.users OWNER TO "pgdog-4";

--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: public; Owner: pgdog-4
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);


--
-- PostgreSQL database dump complete
--

\unrestrict nu6jB5ogH2xGMn2dB3dMyMbSZ2PsVDqB2IaWK6zZVjngeba0UrnmxMy6s63SwzR
"#;
        let _parse = pg_raw_parse::parse(&PgDump::clean(dump)).unwrap();
    }

    #[test]
    fn test_check_function_bodies_is_restored_before_functions() {
        let output = parse(
            r#"
SET statement_timeout = 0;
SET check_function_bodies = false;
CREATE FUNCTION t_count() RETURNS bigint LANGUAGE sql STABLE AS $$ SELECT count(*) FROM t $$;
CREATE TABLE t (id bigint PRIMARY KEY);"#,
        );

        let statements = output.statements(SyncState::PreData).unwrap();

        assert_eq!(statements.len(), 3);
        assert_eq!(statements[0].sql, "SET check_function_bodies = false");
        assert!(
            statements[1]
                .sql
                .starts_with("CREATE OR REPLACE FUNCTION t_count()")
        );
        assert!(
            statements[2]
                .sql
                .starts_with("CREATE TABLE IF NOT EXISTS t")
        );
    }

    #[test]
    fn test_view_time_zone_json_path_keeps_parentheses() {
        let output = parse(
            r#"
CREATE VIEW public.v AS
SELECT id, ((summary ->> 'ts'::text)::timestamp with time zone AT TIME ZONE ((summary -> 'stop'::text) ->> 'tz'::text))::date AS d
FROM public.s;"#,
        );

        let statements = output.statements(SyncState::PreData).unwrap();

        assert_eq!(statements.len(), 1);
        assert_eq!(
            statements[0].sql,
            "CREATE OR REPLACE VIEW public.v AS SELECT id, ((summary ->> 'ts'::text)::timestamp with time zone AT TIME ZONE (summary -> 'stop'::text ->> 'tz'::text))::date AS d FROM public.s"
        );
    }

    #[test]
    fn test_event_triggers_run_after_post_data_ddl() {
        let output = parse(
            r#"
CREATE FUNCTION public.evt() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$;
CREATE TABLE public.t (id bigint NOT NULL);
CREATE INDEX t_id_idx ON public.t USING btree (id);
CREATE EVENT TRIGGER et ON ddl_command_end
   EXECUTE FUNCTION public.evt();
ALTER EVENT TRIGGER et DISABLE;
ALTER EVENT TRIGGER et OWNER TO pgdog;
COMMENT ON EVENT TRIGGER et IS 'probe';"#,
        );

        let pre_data = output.statements(SyncState::PreData).unwrap();
        assert_eq!(pre_data.len(), 2);
        assert!(
            pre_data[0]
                .sql
                .starts_with("CREATE OR REPLACE FUNCTION public.evt()")
        );
        assert!(
            pre_data[1]
                .sql
                .starts_with("CREATE TABLE IF NOT EXISTS public.t")
        );

        let post_data = output.statements(SyncState::PostData).unwrap();
        let sql: Vec<_> = post_data.iter().map(|s| s.sql.as_str()).collect();
        assert_eq!(
            sql,
            [
                r#"DO $pgdog$ BEGIN PERFORM pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_progress_create_index WHERE index_relid = to_regclass('"public"."t_id_idx"'); IF EXISTS (SELECT 1 FROM pg_catalog.pg_index WHERE indexrelid = to_regclass('"public"."t_id_idx"') AND NOT indisvalid) THEN DROP INDEX "public"."t_id_idx"; END IF; END $pgdog$"#,
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS t_id_idx ON public.t USING btree (id)",
                "CREATE EVENT TRIGGER et ON ddl_command_end\n   EXECUTE FUNCTION public.evt()",
                "ALTER EVENT TRIGGER et DISABLE",
                "ALTER EVENT TRIGGER et OWNER TO pgdog",
                "COMMENT ON EVENT TRIGGER et IS 'probe'",
            ]
        );
        assert!(post_data[2].skip_if_exists);

        for state in [SyncState::Cutover, SyncState::PostDataValidation] {
            assert!(output.statements(state).unwrap().is_empty());
        }
    }

    #[test]
    fn test_index_dependent_statements_run_after_indexes() {
        let output = parse(
            r#"
CREATE TABLE zz.orders (id bigint NOT NULL, n integer);
COMMENT ON TABLE zz.orders IS 'orders';
CREATE INDEX orders_expr_idx ON zz.orders USING btree (((n + 1)));
ALTER INDEX zz.orders_expr_idx ALTER COLUMN 1 SET STATISTICS 500;
CREATE INDEX orders_n_idx ON zz.orders USING btree (n);
ALTER TABLE zz.orders CLUSTER ON orders_n_idx;
COMMENT ON INDEX zz.orders_n_idx IS 'by n';
COMMENT ON CONSTRAINT orders_fk ON zz.orders IS 'fk';"#,
        );

        let pre_data: Vec<_> = output
            .statements(SyncState::PreData)
            .unwrap()
            .into_iter()
            .map(|s| s.sql)
            .collect();
        let post_data: Vec<_> = output
            .statements(SyncState::PostData)
            .unwrap()
            .into_iter()
            .map(|s| s.sql)
            .collect();

        assert_eq!(
            pre_data,
            [
                "CREATE TABLE IF NOT EXISTS zz.orders (id bigint NOT NULL, n int)",
                "COMMENT ON TABLE zz.orders IS 'orders'",
            ]
        );
        assert_eq!(
            post_data,
            [
                r#"DO $pgdog$ BEGIN PERFORM pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_progress_create_index WHERE index_relid = to_regclass('"zz"."orders_expr_idx"'); IF EXISTS (SELECT 1 FROM pg_catalog.pg_index WHERE indexrelid = to_regclass('"zz"."orders_expr_idx"') AND NOT indisvalid) THEN DROP INDEX "zz"."orders_expr_idx"; END IF; END $pgdog$"#,
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS orders_expr_idx ON zz.orders USING btree ((n + 1))",
                "ALTER INDEX zz.orders_expr_idx ALTER COLUMN 1 SET STATISTICS 500",
                r#"DO $pgdog$ BEGIN PERFORM pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_progress_create_index WHERE index_relid = to_regclass('"zz"."orders_n_idx"'); IF EXISTS (SELECT 1 FROM pg_catalog.pg_index WHERE indexrelid = to_regclass('"zz"."orders_n_idx"') AND NOT indisvalid) THEN DROP INDEX "zz"."orders_n_idx"; END IF; END $pgdog$"#,
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS orders_n_idx ON zz.orders USING btree (n)",
                "ALTER TABLE zz.orders CLUSTER ON orders_n_idx",
                "COMMENT ON INDEX zz.orders_n_idx IS 'by n'",
                "COMMENT ON CONSTRAINT orders_fk ON zz.orders IS 'fk'",
            ]
        );
    }

    #[test]
    fn test_partitioned_parent_index_is_never_dropped() {
        let output = parse(
            r#"
CREATE TABLE s.items (id bigint NOT NULL, val text) PARTITION BY RANGE (id);
CREATE TABLE s.items_a (id bigint NOT NULL, val text);
ALTER TABLE ONLY s.items ATTACH PARTITION s.items_a FOR VALUES FROM (0) TO (100);
CREATE INDEX items_val_idx ON ONLY s.items USING btree (val);
CREATE INDEX items_a_val_idx ON s.items_a USING btree (val);
ALTER INDEX s.items_val_idx ATTACH PARTITION s.items_a_val_idx;"#,
        );

        let post_data: Vec<_> = output
            .statements(SyncState::PostData)
            .unwrap()
            .into_iter()
            .map(|s| s.sql)
            .collect();

        let drops: Vec<_> = post_data
            .iter()
            .enumerate()
            .filter(|(_, sql)| sql.starts_with("DO $pgdog$"))
            .collect();
        assert_eq!(drops.len(), 1, "{post_data:#?}");
        let (position, drop) = drops[0];
        assert!(drop.contains(r#""s"."items_a_val_idx""#), "{drop}");
        assert!(!drop.contains(r#""items_val_idx""#), "{drop}");
        assert!(
            post_data[position + 1]
                .starts_with("CREATE INDEX CONCURRENTLY IF NOT EXISTS items_a_val_idx"),
            "{post_data:#?}"
        );
        assert!(
            post_data
                .iter()
                .any(|sql| sql.starts_with("CREATE INDEX IF NOT EXISTS items_val_idx ON ONLY")),
            "{post_data:#?}"
        );
        assert!(
            post_data
                .iter()
                .any(|sql| sql == "ALTER INDEX s.items_val_idx ATTACH PARTITION s.items_a_val_idx"),
            "{post_data:#?}"
        );
    }

    #[test]
    fn test_constraint_trigger_is_not_replace() {
        let output = parse(
            r#"
CREATE TRIGGER t_before BEFORE INSERT ON public.t FOR EACH ROW EXECUTE FUNCTION public.f();
CREATE CONSTRAINT TRIGGER t_after AFTER INSERT ON public.t DEFERRABLE FOR EACH ROW EXECUTE FUNCTION public.f();"#,
        );

        let statements = output.statements(SyncState::PreData).unwrap();

        assert_eq!(statements.len(), 2);
        assert!(
            statements[0]
                .sql
                .starts_with("CREATE OR REPLACE TRIGGER t_before")
        );
        assert!(
            statements[1]
                .sql
                .starts_with("CREATE CONSTRAINT TRIGGER t_after")
        );
        assert!(statements[1].skip_if_exists);
    }

    #[test]
    fn test_create_aggregate_is_replace() {
        let output =
            parse("CREATE AGGREGATE public.pgdog_sum(integer) (SFUNC = int4_sum, STYPE = bigint);");

        let statements = output.statements(SyncState::PreData).unwrap();

        assert_eq!(statements.len(), 1);
        assert_eq!(
            statements[0].sql,
            "CREATE OR REPLACE AGGREGATE public.pgdog_sum (int) (sfunc = int4_sum, stype = bigint)"
        );
    }

    #[test]
    fn test_generated_identity() {
        let output = parse(
            "ALTER TABLE public.users ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
            SEQUENCE NAME public.users_id_seq
            START WITH 1
            INCREMENT BY 1
            NO MINVALUE
            NO MAXVALUE
            CACHE 1
        );",
        );

        // Identity constraints should be skipped in PreData
        let statements = output.statements(SyncState::PreData).unwrap();
        assert!(statements.is_empty());

        // Identity constraints should be skipped in Cutover
        let statements = output.statements(SyncState::Cutover).unwrap();
        assert!(statements.is_empty());

        let statements = output.statements(SyncState::PostData).unwrap();
        assert!(statements.is_empty());
    }

    #[test]
    fn test_integer_primary_key_columns() {
        let output = parse(
            r#"
CREATE TABLE users (id INTEGER, name TEXT);
ALTER TABLE users ADD CONSTRAINT users_pkey PRIMARY KEY (id);"#,
        );

        let pk_columns = output.integer_primary_key_columns(&output.column_types());

        // Should have one integer primary key column
        assert_eq!(pk_columns.len(), 1);
        assert!(pk_columns.contains(&Column {
            name: "id",
            table: Some("users"),
            schema: Some("public"),
        }));
    }

    #[test]
    fn test_non_integer_pk_excluded() {
        let output = parse(
            r#"
CREATE TABLE users (id UUID, name TEXT);
ALTER TABLE users ADD CONSTRAINT users_pkey PRIMARY KEY (id);"#,
        );

        let pk_columns = output.integer_primary_key_columns(&output.column_types());

        // UUID primary key should not be included
        assert_eq!(pk_columns.len(), 0);
    }

    #[test]
    fn test_integer_foreign_key_columns() {
        let output = parse(
            r#"
CREATE TABLE parent (id INTEGER, name TEXT);
CREATE TABLE child (id INTEGER, parent_id INTEGER);
ALTER TABLE parent ADD CONSTRAINT parent_pkey PRIMARY KEY (id);
ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id);"#,
        );

        let pk_columns = output.integer_primary_key_columns(&output.column_types());
        let fk_columns = output.integer_foreign_key_columns(&pk_columns);

        // Should have one integer FK column
        assert_eq!(fk_columns.len(), 1);
        assert!(fk_columns.contains(&Column {
            name: "parent_id",
            table: Some("child"),
            schema: Some("public"),
        }));
    }

    #[test]
    fn test_integer_foreign_key_columns_composite() {
        let output = parse(
            r#"
CREATE TABLE parent (id1 INTEGER, id2 INTEGER, name TEXT);
CREATE TABLE child (id INTEGER, parent_id1 INTEGER, parent_id2 INTEGER);
ALTER TABLE parent ADD CONSTRAINT parent_pkey PRIMARY KEY (id1, id2);
ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id1, parent_id2) REFERENCES parent(id1, id2);"#,
        );

        let pk_columns = output.integer_primary_key_columns(&output.column_types());
        let fk_columns = output.integer_foreign_key_columns(&pk_columns);

        // Should have two integer FK columns
        assert_eq!(fk_columns.len(), 2);
        assert!(fk_columns.contains(&Column {
            name: "parent_id1",
            table: Some("child"),
            schema: Some("public"),
        }));
        assert!(fk_columns.contains(&Column {
            name: "parent_id2",
            table: Some("child"),
            schema: Some("public"),
        }));
    }

    #[test]
    fn test_integer_primary_key_columns_composite() {
        let output = parse(
            r#"
CREATE TABLE order_items (order_id INTEGER, item_id INTEGER, quantity INTEGER);
ALTER TABLE order_items ADD CONSTRAINT order_items_pkey PRIMARY KEY (order_id, item_id);"#,
        );

        let pk_columns = output.integer_primary_key_columns(&output.column_types());

        // Should have two integer primary key columns
        assert_eq!(pk_columns.len(), 2);
        assert!(pk_columns.contains(&Column {
            name: "order_id",
            table: Some("order_items"),
            schema: Some("public"),
        }));
        assert!(pk_columns.contains(&Column {
            name: "item_id",
            table: Some("order_items"),
            schema: Some("public"),
        }));
    }

    #[test]
    fn test_bigint_rewrite() {
        let output = parse(
            r#"
CREATE TABLE test (id INTEGER, value TEXT);
ALTER TABLE test ADD CONSTRAINT id_pkey PRIMARY KEY (id);"#,
        );

        let statements = output.statements(SyncState::PreData).unwrap();
        assert_eq!(statements.len(), 2);

        // Integer PK column should be converted to bigint directly in CREATE TABLE
        assert_eq!(
            statements[0].sql,
            "CREATE TABLE IF NOT EXISTS test (id bigint, value text)"
        );
        assert_eq!(
            statements[1].sql,
            "ALTER TABLE test ADD CONSTRAINT id_pkey PRIMARY KEY (id)"
        );
    }

    #[test]
    fn test_bigint_rewrite_foreign_key() {
        let output = parse(
            r#"
CREATE TABLE parent (id INTEGER, name TEXT);
CREATE TABLE child (id INTEGER, parent_id INTEGER);
ALTER TABLE parent ADD CONSTRAINT parent_pkey PRIMARY KEY (id);
ALTER TABLE ONLY child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id);"#,
        );

        let statements = output.statements(SyncState::PreData).unwrap();
        assert_eq!(statements.len(), 3);

        // PK column converted to bigint in CREATE TABLE
        assert_eq!(
            statements[0].sql,
            "CREATE TABLE IF NOT EXISTS parent (id bigint, name text)"
        );
        // FK column also converted to bigint in CREATE TABLE
        assert_eq!(
            statements[1].sql,
            "CREATE TABLE IF NOT EXISTS child (id int, parent_id bigint)"
        );
        assert_eq!(
            statements[2].sql,
            "ALTER TABLE parent ADD CONSTRAINT parent_pkey PRIMARY KEY (id)"
        );
        assert_eq!(
            output.statements(SyncState::PostData).unwrap()[0].sql,
            "ALTER TABLE ONLY child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID"
        );
        assert!(output.statements(SyncState::Cutover).unwrap().is_empty());
        assert_eq!(
            output.statements(SyncState::PostDataValidation).unwrap()[0].sql,
            "ALTER TABLE ONLY \"public\".\"child\" VALIDATE CONSTRAINT \"child_parent_fk\""
        );
    }

    #[test]
    fn test_integer_foreign_key_referencing_bigint_primary_key() {
        let output = parse(
            "CREATE TABLE parents (id bigint);
             CREATE TABLE children (parent_id integer, quantity integer);
             ALTER TABLE parents ADD CONSTRAINT parents_pkey PRIMARY KEY (id);
             ALTER TABLE children ADD CONSTRAINT children_parent_fk FOREIGN KEY (parent_id) REFERENCES parents(id);",
        );

        let statements = output.statements(SyncState::PreData).expect("pre-data SQL");
        assert_eq!(
            statements[1].sql,
            "CREATE TABLE IF NOT EXISTS children (parent_id bigint, quantity int)"
        );
    }

    #[test]
    fn test_foreign_key_not_valid_preserves_options() {
        let sql = "ALTER TABLE child ADD CONSTRAINT child_parent_fk \
                   FOREIGN KEY (tenant_id, parent_id) REFERENCES parent(tenant_id, id) \
                   MATCH FULL ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED NOT VALID;";
        let output = parse(sql);
        let statements = output.statements(SyncState::PostData).unwrap();

        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].sql, sql.trim_end_matches(';'));
        assert!(output.statements(SyncState::PreData).unwrap().is_empty());
        assert!(output.statements(SyncState::Cutover).unwrap().is_empty());
        assert!(
            output
                .statements(SyncState::PostDataValidation)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_foreign_key_preserves_postdata_order() {
        let output = parse(
            "ALTER TABLE parent ADD CONSTRAINT parent_key UNIQUE (code);
             ALTER TABLE child ADD CONSTRAINT child_parent_fk
                 FOREIGN KEY (parent_code) REFERENCES parent(code);
             ALTER TABLE child ADD CONSTRAINT child_key UNIQUE (id);",
        );
        let statements = output.statements(SyncState::PostData).unwrap();

        assert_eq!(statements.len(), 3);
        assert_eq!(
            statements[0].sql,
            "ALTER TABLE parent ADD CONSTRAINT parent_key UNIQUE (code)"
        );
        assert!(statements[1].sql.contains("CONSTRAINT child_parent_fk"));
        assert!(statements[1].sql.ends_with("NOT VALID"));
        assert_eq!(
            statements[2].sql,
            "ALTER TABLE child ADD CONSTRAINT child_key UNIQUE (id)"
        );
    }

    #[test]
    fn test_partitioned_foreign_key_not_valid() {
        let mut output = parse(
            "CREATE TABLE parent (id BIGINT PRIMARY KEY);
             CREATE TABLE child (id BIGINT, parent_id BIGINT) PARTITION BY RANGE (id);
             CREATE TABLE child_0 PARTITION OF child FOR VALUES FROM (0) TO (100);
             ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id);",
        );
        for (version, expected, validation) in [
            (
                170_009,
                "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id)",
                None,
            ),
            (
                180_000,
                "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID",
                Some("ALTER TABLE \"public\".\"child\" VALIDATE CONSTRAINT \"child_parent_fk\""),
            ),
        ] {
            output.destination_version = version;
            let statements = output.statements(SyncState::PostData).unwrap();
            assert_eq!(statements.len(), 1);
            assert_eq!(statements[0].sql.trim(), expected);
            assert!(output.statements(SyncState::Cutover).unwrap().is_empty());
            assert_eq!(
                output
                    .statements(SyncState::PostDataValidation)
                    .unwrap()
                    .first()
                    .map(|statement| statement.sql.as_str()),
                validation
            );
        }
    }

    #[test]
    fn test_old_destination_foreign_keys_use_referencing_table() {
        let mut output = parse(
            "CREATE TABLE public.parent (id BIGINT PRIMARY KEY);
             CREATE TABLE public.child (id BIGINT, parent_id BIGINT);
             CREATE TABLE other.child (id BIGINT, parent_id BIGINT) PARTITION BY RANGE (id);
             ALTER TABLE public.child ADD CONSTRAINT ordinary_fk FOREIGN KEY (parent_id) REFERENCES public.parent(id);
             ALTER TABLE other.child ADD CONSTRAINT partitioned_fk FOREIGN KEY (parent_id) REFERENCES public.parent(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;",
        );
        output.destination_version = 170_009;
        let statements = output.statements(SyncState::PostData).unwrap();
        assert_eq!(statements.len(), 2);
        assert_eq!(
            statements[0].sql.trim(),
            "ALTER TABLE public.child ADD CONSTRAINT ordinary_fk FOREIGN KEY (parent_id) REFERENCES public.parent(id) NOT VALID"
        );
        assert_eq!(
            statements[1].sql.trim(),
            "ALTER TABLE other.child ADD CONSTRAINT partitioned_fk FOREIGN KEY (parent_id) REFERENCES public.parent(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED"
        );
        assert!(!statements[0].ignore_errors);
        assert!(statements[1].ignore_errors);
        assert_eq!(
            output.statements(SyncState::PostDataValidation).unwrap()[0].sql,
            "ALTER TABLE \"public\".\"child\" VALIDATE CONSTRAINT \"ordinary_fk\""
        );
    }

    #[test]
    fn test_attach_partition() {
        // pg_dump generates ATTACH PARTITION for partitioned tables
        let output = parse(
            r#"
CREATE TABLE parent (id INTEGER, created_at DATE) PARTITION BY RANGE (created_at);
CREATE TABLE parent_2024 (id INTEGER, created_at DATE);
ALTER TABLE ONLY parent ATTACH PARTITION parent_2024 FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');"#,
        );

        let pre_data = output.statements(SyncState::PreData).unwrap();
        let post_data = output.statements(SyncState::PostData).unwrap();

        // CREATE TABLEs should be in pre-data
        assert_eq!(pre_data.len(), 3);

        // ATTACH PARTITION for tables should be in pre-data, not post-data
        assert!(pre_data[2].sql.contains("ATTACH PARTITION"));

        // No statements in post-data for table partitions
        assert!(post_data.is_empty());
    }

    #[test]
    fn test_replica_identity_runs_after_indexes() {
        // pg_dump emits REPLICA IDENTITY USING INDEX right after the
        // index it references, which is created in the post-data step.
        // Running it in pre-data fails, and a restore that ignores
        // errors silently leaves the table with its default identity.
        let output = parse(
            r#"
CREATE TABLE commands (id BIGINT NOT NULL, organization_id BIGINT NOT NULL);
CREATE UNIQUE INDEX commands_org_idx ON commands (id, organization_id);
ALTER TABLE ONLY commands REPLICA IDENTITY USING INDEX commands_org_idx;
CREATE TABLE events (id BIGINT NOT NULL);
ALTER TABLE ONLY events REPLICA IDENTITY FULL;"#,
        );

        let pre_data = output.statements(SyncState::PreData).unwrap();
        let post_data = output.statements(SyncState::PostData).unwrap();

        assert!(
            pre_data
                .iter()
                .all(|stmt| !stmt.sql.contains("REPLICA IDENTITY")),
            "replica identity must not run before its index exists"
        );

        let identities: Vec<_> = post_data
            .iter()
            .filter(|stmt| stmt.sql.contains("REPLICA IDENTITY"))
            .collect();
        assert_eq!(identities.len(), 2);
        assert!(
            identities[0]
                .sql
                .contains("REPLICA IDENTITY USING INDEX commands_org_idx")
        );
        assert!(identities[1].sql.contains("REPLICA IDENTITY FULL"));

        // The index it references is created earlier in the same step.
        let index_position = post_data
            .iter()
            .position(|stmt| stmt.sql.contains("CREATE UNIQUE INDEX"))
            .expect("the index restores in post-data");
        let identity_position = post_data
            .iter()
            .position(|stmt| stmt.sql.contains("REPLICA IDENTITY USING INDEX"))
            .expect("the identity restores in post-data");
        assert!(index_position < identity_position);
    }

    #[test]
    fn test_create_publication_restored() {
        let output = parse("CREATE PUBLICATION my_pub FOR TABLE users, orders;");

        let statements = output.statements(SyncState::PreData).unwrap();

        // Should have DROP and CREATE statements
        assert_eq!(statements.len(), 2);
        assert_eq!(statements[0].sql, "DROP PUBLICATION IF EXISTS \"my_pub\"");
        assert_eq!(
            statements[1].sql,
            "CREATE PUBLICATION my_pub FOR TABLE users, orders"
        );
    }

    #[test]
    fn test_alter_publication_add_table_restored() {
        // pg_dump outputs publication tables as ALTER PUBLICATION ... ADD TABLE
        let output = parse("ALTER PUBLICATION my_pub ADD TABLE ONLY public.users;");

        let statements = output.statements(SyncState::PreData).unwrap();

        assert_eq!(statements.len(), 1);
        assert!(
            statements[0]
                .sql
                .contains("ALTER PUBLICATION my_pub ADD TABLE")
        );
    }

    #[test]
    fn test_partitioned_child_inherits_bigint_from_parent() {
        // pg_dump generates FK constraints only for parent tables, not child partitions.
        // When parent has integer columns converted to bigint (via PK/FK),
        // child partitions should also have those columns converted.
        let output = parse(
            r#"
CREATE TABLE users (id INTEGER);
CREATE TABLE orders (id INTEGER, user_id INTEGER, created_at DATE) PARTITION BY RANGE (created_at);
CREATE TABLE orders_2024 (id INTEGER, user_id INTEGER, created_at DATE);
ALTER TABLE users ADD CONSTRAINT users_pkey PRIMARY KEY (id);
ALTER TABLE orders ADD CONSTRAINT orders_pkey PRIMARY KEY (id);
ALTER TABLE orders ADD CONSTRAINT orders_user_fk FOREIGN KEY (user_id) REFERENCES users(id);
ALTER TABLE ONLY orders ATTACH PARTITION orders_2024 FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');"#,
        );

        let statements = output.statements(SyncState::PreData).unwrap();

        // Find the parent table statement
        let parent_sql = statements
            .iter()
            .map(|stmt| stmt.sql.as_str())
            .find(|sql| sql.contains("orders") && !sql.contains("orders_2024"))
            .expect("should find parent table");
        assert!(
            parent_sql.contains("id bigint"),
            "parent id should be bigint: {}",
            parent_sql
        );
        assert!(
            parent_sql.contains("user_id bigint"),
            "parent user_id should be bigint: {}",
            parent_sql
        );

        // Find the child table statement
        let child_sql = statements
            .iter()
            .map(|stmt| stmt.sql.as_str())
            .find(|sql| sql.contains("orders_2024"))
            .expect("should find child table");
        assert!(
            child_sql.contains("id bigint"),
            "child id should be bigint: {}",
            child_sql
        );
        assert!(
            child_sql.contains("user_id bigint"),
            "child user_id should be bigint: {}",
            child_sql
        );
    }

    fn collapsed(sql: &str) -> String {
        Collapsed(sql).to_string()
    }

    #[test]
    fn test_collapsed_joins_lines_with_one_space() {
        assert_eq!(
            collapsed(
                r#"CREATE TABLE test
    (id bigint,

     name text)"#
            ),
            "CREATE TABLE test (id bigint, name text)"
        );
    }

    #[test]
    fn test_collapsed_drops_comments_and_blank_lines() {
        assert_eq!(
            collapsed(
                r#"-- a comment
SELECT 1

   -- another
FROM t"#
            ),
            "SELECT 1 FROM t"
        );
    }

    #[test]
    fn test_collapsed_has_no_space_inside_brackets() {
        assert_eq!(
            collapsed(
                r#"CREATE TYPE geo AS (
    lat numeric(9,6),
    lon numeric(9,6)
)"#
            ),
            "CREATE TYPE geo AS (lat numeric(9,6), lon numeric(9,6))"
        );
        assert_eq!(
            collapsed(
                r#"SELECT tags[
    1
]"#
            ),
            "SELECT tags[1]"
        );
    }

    #[test]
    fn test_collapsed_has_no_space_before_comma_or_semicolon() {
        assert_eq!(
            collapsed(
                r#"SELECT a
,
b
;"#
            ),
            "SELECT a, b;"
        );
    }

    #[test]
    fn test_collapsed_trims_edges() {
        assert_eq!(
            collapsed(
                r#"
   SELECT 1

"#
            ),
            "SELECT 1"
        );
        assert_eq!(
            collapsed(
                r#"

"#
            ),
            ""
        );
    }

    #[test]
    fn test_collapsed_treats_tabs_as_spaces() {
        assert_eq!(collapsed("\tSELECT\t\t1\t"), "SELECT 1");
    }

    #[test]
    fn test_collapsed_truncates_long_sql() {
        let long = format!("SELECT {}", "a".repeat(500));
        let collapsed = collapsed(&long);

        assert!(collapsed.starts_with("SELECT aaa"));
        assert!(collapsed.ends_with('…'));
        assert_eq!(collapsed.chars().count(), LOG_CHARS + 1);
    }

    #[test]
    fn test_collapsed_keeps_sql_at_the_limit_whole() {
        let exact = "a".repeat(LOG_CHARS);

        assert_eq!(collapsed(&exact), exact);
    }

    fn parse(query: &str) -> PgDumpOutput {
        PgDumpOutput {
            stmts: pg_raw_parse::parse(query).unwrap().into_inner(),
            original: query.to_owned(),
            destination_version: 180_000,
        }
    }
}
