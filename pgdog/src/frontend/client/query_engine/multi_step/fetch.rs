//! Run an internal query and collect its result instead of sending it to the client.

use crate::{
    backend::pool::Connection,
    frontend::{ClientRequest, Router},
    net::{DataRow, ErrorResponse, Protocol, RowDescription},
    util::time::safe_timeout_from,
};

use std::time::Duration;

use pgdog_config::MAX_DURATION;

use super::{Error, error::SubqueryError};
use tokio::time::Instant;
use tracing::error;

// When we fetch rows for a subquery, we keep them in-memory until sending them to the shards in a Bind message.
// This will preemptively error at 100 MB to ensure that we don't run out of memory
// Also worth noting that Postgres will throw an error if we send a Bind message over 1GB in size.
// TODO(jkaczman): we could make this configurable (to an extent)
pub(crate) const SUBQUERY_FETCH_SIZE_LIMIT: usize = 100 * 1024 * 1024;

// The shards can take minutes before they send the first row in response to a subquery (e.g., when needing to scan a large table)
// Size limit above is only helpful when we're actually being sent rows. What about before then when the db is processing?
// To also cover that, we return an error after 30 seconds, as otherwise, the statement could run for an excessively large time, surprising the user.
// TODO(jkaczman): make 30-second default configurable separately from query_timeout
pub(crate) const SUBQUERY_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns SUBQUERY_FETCH_TIMEOUT if the user didn't set `[general] query_timeout` in pgdog.toml
/// If the user set it (e.g., to 5 minutes), we return None (query_timeout then stops the statement, including the fetch)
pub(crate) fn subquery_fetch_timeout(general_query_timeout: Duration) -> Option<Duration> {
    (general_query_timeout >= MAX_DURATION).then_some(SUBQUERY_FETCH_TIMEOUT)
}

/// Send `request` and return its rows and [`RowDescription`].
///
/// Every reply is read, so the connection stays in sync even when
/// PostgreSQL returns an error, which is returned after the drain.
///
/// If rows are cumulatively larger than `size_limit` bytes, we stop storing rows received and cancel the query on the shards
/// If that happens, we return an error once the shards have replied with ReadyForQuery msg
/// Same thing happens if fetch takes longer than `timeout`
pub(crate) async fn fetch_rows(
    backend: &mut Connection,
    request: &ClientRequest,
    size_limit: Option<usize>,
    timeout: Option<Duration>,
) -> Result<(Vec<DataRow>, Option<RowDescription>), Error> {
    let fetch_started = Instant::now();
    let timeout = timeout.unwrap_or(Duration::MAX);

    backend
        .handle_client_request(request, &mut Router::default(), false)
        .await?;

    let mut row_description = None;
    let mut error: Option<Error> = None;
    let mut fetched_size = 0;

    // PERF(jkaczman): We could remove the intermediate Vec `data_rows`, and instead copy the rows directly into the unnest(..) arrays as we read them to avoid extra allocations
    // Currently, we allocate a DataRow in `data_rows` per row that we read
    // We then copy all of the rows into the arrays when we do the subquery rewrite in `new_select_with_unnest`
    // Based on some rudimentary benchmarking I did, this would remove roughly 35% of instructions corresponding to the JOIN overhead
    let mut data_rows = Vec::new();

    while backend.has_more_messages() {
        // After an error, we read the rest of the replies without the timeout
        let read_timeout = if error.is_none() {
            timeout
        } else {
            Duration::MAX
        };

        // `read` is cancel-safe (if the timeout passes, the next iteration reads the message that we didn't finish reading)
        let Ok(message) = safe_timeout_from(fetch_started, read_timeout, backend.read()).await
        else {
            error = Some(SubqueryError::FetchTooSlow { timeout }.into());
            if let Err(err) = backend.cancel_query().await {
                error!("failed to cancel the fetch of a subquery after the timeout: {err}");
            }
            continue;
        };
        let message = message?;

        match message.code() {
            'D' => {
                fetched_size += message.len();

                if let Some(limit) = size_limit.filter(|&limit| fetched_size > limit)
                    && error.is_none()
                {
                    error = Some(SubqueryError::FetchTooLarge { limit }.into());
                    // cancel the query on the shards as otherwise the shards keep sending rows until the end of the result (could be 1+ TB in some cases)
                    if let Err(err) = backend.cancel_query().await {
                        error!("failed to cancel the fetch of a subquery over the limit: {err}");
                    }
                }

                if error.is_none() {
                    data_rows.push(DataRow::try_from(message)?);
                }
            }
            'T' => row_description = Some(RowDescription::try_from(message)?),
            'E' if error.is_none() => error = Some(ErrorResponse::try_from(message)?.into()),
            _ => (),
        }
    }

    match error {
        Some(error) => Err(error),
        None => Ok((data_rows, row_description)),
    }
}

#[cfg(test)]
mod test {
    use crate::{
        backend::{
            databases::databases,
            pool::{Connection, LbRequest},
        },
        config,
        frontend::router::{
            Route,
            parser::{Shard, ShardWithPriority},
        },
        net::{ProtocolMessage, Query},
        util::{human_bytes, time::human_duration},
    };

    use pgdog_config::General;

    use crate::{frontend::client::timeouts::Timeouts, state::State};

    use super::*;

    fn request(sql: &str) -> ClientRequest {
        let mut request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);
        request.route = Some(Route::read(ShardWithPriority::new_table(Shard::Direct(0))));
        request
    }

    #[tokio::test]
    async fn test_fetch_rows_limits() {
        config::load_test();
        let cluster = databases().all().iter().next().unwrap().1.clone();
        let mut backend = Connection::new(cluster.user(), cluster.name(), false).unwrap();
        backend
            .connect(
                &LbRequest::default(),
                &Route::read(ShardWithPriority::new_table(Shard::Direct(0))),
            )
            .await
            .unwrap();

        // Result of about 100 GB (reading all of it would take far longer than the 10 seconds this test waits)
        // Query is cancelled on the shards at the limit so we don't have to read all of those extra rows
        // generate_series is in the SELECT list since Postgres streams those rows (in FROM, Postgres will compute all 100 million rows before first row)
        let size_limit = 10 * 1024;
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            fetch_rows(
                &mut backend,
                &request("SELECT generate_series(1, 100000000), repeat('x', 1000)"),
                Some(size_limit),
                None,
            ),
        )
        .await
        .expect("fetch_rows read all rows instead of cancelling the query")
        .unwrap_err();

        let human_readable_limit = human_bytes(size_limit);
        assert_eq!(
            error.to_string(),
            format!(
                "rows fetched for cross-shard subquery, CTE or JOIN are too large (more than {human_readable_limit})"
            )
        );

        // With generate_series in FROM, Postgres computes all 100 million rows before sending the first row (several seconds)
        // The size limit can't stop this fetch, but the timeout can
        let timeout = Duration::from_millis(500);
        let started = Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            fetch_rows(
                &mut backend,
                &request("SELECT g FROM generate_series(1, 100000000) g"),
                None,
                Some(timeout),
            ),
        )
        .await
        .expect("fetch_rows didn't stop fetch at timeout")
        .unwrap_err();

        let human_readable_timeout = human_duration(timeout);
        assert_eq!(
            error.to_string(),
            format!(
                "rows fetched for cross-shard subquery, CTE or JOIN took too long (more than {human_readable_timeout})"
            )
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );

        // Higher limit than before (10x higher); it won't error this time
        // This makes sure that the connection still works afterwards.
        let (rows, _) = fetch_rows(
            &mut backend,
            &request("SELECT repeat('x', 200)"),
            Some(1000),
            None,
        )
        .await
        .unwrap();

        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn test_subquery_fetch_timeout() {
        // query_timeout isn't set by default
        let general = General::default();
        let query_timeout = Timeouts::from_config(&general).query_timeout(&State::Active);
        assert_eq!(
            subquery_fetch_timeout(query_timeout),
            Some(SUBQUERY_FETCH_TIMEOUT)
        );

        // With query_timeout set (5 minutes here), query_timeout stops the fetch
        let general = General {
            query_timeout: 5 * 60 * 1000,
            ..General::default()
        };
        let query_timeout = Timeouts::from_config(&general).query_timeout(&State::Active);
        assert_eq!(subquery_fetch_timeout(query_timeout), None);
    }
}
