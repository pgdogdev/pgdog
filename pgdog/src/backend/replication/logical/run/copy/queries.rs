use pgdog_stats::ReshardingId;

use super::super::queries::{Query, columns, text};
use super::CopyMarker;
use crate::net::bind::Parameter;
use crate::util::sql::quote_literal;

macro_rules! marker_columns {
    ($mode:ident) => {
        columns!($mode {
            source_shard,
            source_table_oid,
            table_schema,
            table_name,
            copy_lsn,
        })
    };
}

pub(super) use marker_columns;

pub(super) const CREATE_COPY_TABLE: &str = include_str!("resharding_copy.sql");

pub(super) struct MaxPreparedTransactions;

impl Query for MaxPreparedTransactions {
    const SQL: &'static str = "SELECT current_setting('max_prepared_transactions')::bigint";

    type Params<'a> = ();

    fn params(_: ()) -> Vec<Parameter> {
        vec![]
    }
}

pub(super) struct InsertMarker;

impl InsertMarker {
    pub(super) fn sql(marker: &CopyMarker) -> String {
        format!(
            concat!(
                "INSERT INTO pgdog.resharding_copy (resharding_id,",
                marker_columns!(sql_select),
                ") VALUES ({}, {}, {}, {}, {}, {})"
            ),
            quote_literal(&marker.run.to_string()),
            marker.key.id.source_shard,
            marker.key.id.source_table_oid,
            quote_literal(&marker.key.schema),
            quote_literal(&marker.key.name),
            quote_literal(&marker.lsn.to_string()),
        )
    }
}

pub(super) struct SelectMarkers;

impl Query for SelectMarkers {
    const SQL: &'static str = concat!(
        "SELECT",
        marker_columns!(sql_select),
        "
        FROM pgdog.resharding_copy
        WHERE resharding_id = $1::uuid"
    );

    type Params<'a> = ReshardingId;

    fn params(run: ReshardingId) -> Vec<Parameter> {
        run_params(run)
    }
}

pub(super) struct DeleteMarkers;

impl Query for DeleteMarkers {
    const SQL: &'static str = "
        DELETE FROM pgdog.resharding_copy
        WHERE resharding_id = $1::uuid";

    type Params<'a> = ReshardingId;

    fn params(run: ReshardingId) -> Vec<Parameter> {
        run_params(run)
    }
}

pub(super) struct PreparedTransactions;

impl Query for PreparedTransactions {
    const SQL: &'static str = "
        SELECT gid
        FROM pg_prepared_xacts
        WHERE database = current_database()
          AND starts_with(gid, $1)
        ORDER BY gid";

    type Params<'a> = &'a str;

    fn params(prefix: &str) -> Vec<Parameter> {
        vec![text(prefix)]
    }
}

fn run_params(run: ReshardingId) -> Vec<Parameter> {
    vec![text(&run.to_string())]
}
