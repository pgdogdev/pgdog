//! Shard COPY stream from one source
//! between N shards.

use std::time::Duration;

use futures::future::join_all;
use pg_raw_parse::Node;
use tokio::sync::mpsc::{self, Sender};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::backend::replication::data_sync::CopyProgress;
use crate::config::config;
use crate::frontend::client::query_engine::TwoPcPhase;
use crate::frontend::client::query_engine::two_pc::{
    Manager, TwoPcTransaction, statement::phase_control,
};

use crate::frontend::router::parser::Error as ParseError;
use crate::{
    backend::{Cluster, replication::subscriber::ParallelConnection},
    frontend::router::parser::{CopyParser, Shard},
    net::{
        CopyData, CopyDone, ErrorResponse, FromBytes, Message, Protocol, ProtocolMessage, Query,
        ToBytes,
    },
};

use super::super::{CopyStatement, Error};
use super::connect_primary;

// Not really needed, but we're currently
// sharding 3 CopyData messages at a time.
// This reduces memory allocations.
// TODO: This should be tested and optimized.
static BUFFER_SIZE: usize = 3;

pub(crate) struct BackgroundSubscriber {
    recv_progress: watch::Receiver<CopyProgress>,
    handle: JoinHandle<Result<CopySubscriber, Error>>,
}

impl BackgroundSubscriber {
    /// Moves a `CopySubscriber` into a background task that shards and flushes
    /// every row sent on the `Sender<CopyData>` channel returned.
    ///
    /// This avoids co-mingling the occasional flushes the subscriber has to do,
    /// so that it doesn't slow down the reads...
    ///
    /// TODO: I wrote this early on before the current design. I'm not sure this is
    /// necesary anymore since we theoretically can't easily get multiple writers
    /// due to table-level locks Postgres imposes. HOWEVER, there are hacks
    /// to get around that, e.g., writing, in parallel, to separate 'temporary'
    /// tables on the destination, and then aggregating them together on the dest
    /// (making use of fast disk speeds vs network). This could potentially be
    /// future work, which is why I left it as-is. I found this to not affect
    /// serial execution speed vs. the main branch in a benchmark.
    ///
    /// The task ends once every sender is dropped; then, `get_back_subscriber`
    /// returns the `CopySubscriber` back to the main thread.
    pub(crate) fn start_bg_task(mut sub: CopySubscriber) -> (Self, Sender<CopyData>) {
        // Using a watch as we only need to know the recent progress update
        // (if, for some reason, we haven't fetched the most-recent one yet,
        // makes sense to replace it)
        let (send_progress, recv_progress) = watch::channel(CopyProgress::default());

        // There's a chance this could hit the bound, in which case, the
        // publishers would be throttled by the source sends. Something which
        // could be alleviated by a potential parallelization for publishers.
        let (send_data, mut recv_data) = mpsc::channel::<CopyData>(BUFFER_SIZE);

        let handle = tokio::spawn(async move {
            let mut copied: CopyProgress = CopyProgress::default();

            loop {
                let mut buffer = Vec::new();
                if recv_data.recv_many(&mut buffer, BUFFER_SIZE).await == 0 {
                    break;
                }

                let (rows, bytes) = sub.flush(buffer).await?;

                copied.rows += rows as u64;
                copied.bytes += bytes as u64;

                let _ = send_progress.send(copied);
            }

            Ok(sub)
        });

        (
            Self {
                recv_progress,
                handle,
            },
            send_data,
        )
    }

    /// Waits until there's a `CopyProgress` available (and returns it)
    pub(crate) async fn fetch_copy_progress(&mut self) -> Option<CopyProgress> {
        self.recv_progress.changed().await.ok()?;
        Some(self.progress())
    }

    /// Latest `CopyProgress` available (sync)
    /// Used on completion in the main thread
    pub(crate) fn progress(&mut self) -> CopyProgress {
        *self.recv_progress.borrow_and_update()
    }

    /// Return the `CopySubscriber` back to the main thread, now that we're
    /// done sending to it (cancellation or finished)
    pub(crate) async fn get_back_subscriber(&mut self) -> Result<CopySubscriber, Error> {
        (&mut self.handle).await?
    }
}

#[derive(Debug)]
pub(crate) struct CopySubscriber {
    copy: CopyParser,
    /// Destination cluster.
    cluster: Cluster,
    connections: Vec<ParallelConnection>,
    stmt: CopyStatement,
}

impl CopySubscriber {
    /// COPY statement determines:
    ///
    /// 1. What kind of encoding we use.
    /// 2. Which column is used for sharding.
    ///
    pub(crate) fn new(
        copy_stmt: &CopyStatement,
        source: &Cluster,
        cluster: &Cluster,
    ) -> Result<Self, Error> {
        let ast = pg_raw_parse::parse(&copy_stmt.copy_in()).map_err(ParseError::from)?;
        let stmt = ast.stmts().next().ok_or_else(|| ParseError::EmptyQuery)?;
        let mut copy = if let Node::CopyStmt(stmt) = stmt {
            CopyParser::new(stmt, cluster).map_err(|_| Error::MissingData)?
        } else {
            return Err(Error::MissingData);
        };
        // The destination's copy of the lookup table may still be
        // syncing; the source has the complete mapping.
        copy.set_lookup_cluster(source);

        Ok(Self {
            copy,
            cluster: cluster.clone(),
            connections: vec![],
            stmt: copy_stmt.clone(),
        })
    }
    /// Connect to all shards. One connection per primary.
    pub(crate) async fn connect(&mut self) -> Result<(), Error> {
        let mut servers = vec![];
        for shard in self.cluster.shards() {
            let server = connect_primary(shard).await?;
            servers.push(ParallelConnection::new(server)?);
        }

        self.connections = servers;

        Ok(())
    }

    /// Disconnect from all shards.
    pub(crate) async fn disconnect(&mut self) -> Result<(), Error> {
        for conn in std::mem::take(&mut self.connections) {
            conn.reattach().await?;
        }

        Ok(())
    }

    /// Send a single protocol message on a shard connection and confirm the backend replied
    /// with `CommandComplete` followed by `ReadyForQuery`. On an `ErrorResponse` the connection
    /// is drained through the trailing `ReadyForQuery` and the error is surfaced as
    /// `Error::PgError`.
    async fn send_and_confirm(
        server: &mut ParallelConnection,
        message: ProtocolMessage,
    ) -> Result<(), Error> {
        server.send_one(&message).await?;
        server.flush().await?;

        let command_complete = Self::read_skipping_async(server).await?;
        match command_complete.code() {
            'C' => (),
            'E' => {
                let error = ErrorResponse::from_bytes(command_complete.to_bytes())?;
                // Drain through the trailing ReadyForQuery so the connection isn't left
                // mid-protocol.
                Self::drain_to_ready(server).await;
                return Err(error.into());
            }
            c => return Err(Error::OutOfSync(c)),
        }

        let rfq = Self::read_skipping_async(server).await?;
        if rfq.code() != 'Z' {
            return Err(Error::OutOfSync(rfq.code()));
        }

        Ok(())
    }

    /// Read the next message from the server, skipping asynchronous protocol messages that
    /// Postgres may interleave at any time: `NoticeResponse` (`'N'`), `ParameterStatus`
    /// (`'S'`), and `NotificationResponse` (`'A'`). The underlying `Server::read` surfaces these
    /// unfiltered, so without skipping them a trigger-emitted `NOTICE` (e.g. fired during
    /// `CopyDone` finalisation or at `COMMIT`) would be misread as an out-of-sync reply and turn
    /// a successful copy into a spurious failure.
    async fn read_skipping_async(server: &mut ParallelConnection) -> Result<Message, Error> {
        loop {
            let message = server.read().await?;
            if !matches!(message.code(), 'N' | 'S' | 'A') {
                return Ok(message);
            }
        }
    }

    /// Drain messages until the trailing `ReadyForQuery`, leaving the connection at a clean
    /// protocol boundary after an `ErrorResponse`. Best-effort: stops on the first read error
    /// (e.g. the backend closed the connection), so it cannot block indefinitely.
    async fn drain_to_ready(server: &mut ParallelConnection) {
        while let Ok(message) = server.read().await {
            if message.code() == 'Z' {
                break;
            }
        }
    }

    /// Start COPY on all shards.
    pub(crate) async fn start_copy(&mut self) -> Result<(), Error> {
        let stmt = Query::new(self.stmt.copy_in());

        if self.connections.is_empty() {
            self.connect().await?;
        }

        for server in &mut self.connections {
            // Open an explicit transaction so the COPY is not autocommit: the commit is
            // deferred to copy_done(), so a CopyDone failure on any shard rolls back every
            // shard (none commit).
            Self::send_and_confirm(server, Query::new("BEGIN").into()).await?;

            debug!("{} [{}]", stmt.query(), server.addr());
            server.send_one(&stmt.clone().into()).await?;
            server.flush().await?;

            let msg = server.read().await?;
            match msg.code() {
                'G' => (),
                'E' => {
                    return Err(Error::PgError(Box::new(ErrorResponse::from_bytes(
                        msg.to_bytes(),
                    )?)));
                }
                c => return Err(Error::OutOfSync(c)),
            }
        }

        Ok(())
    }

    /// Finish COPY on all shards. `cancel` stops the wait for the 2PC manager.
    pub(crate) async fn copy_done(&mut self, cancel: &CancellationToken) -> Result<(), Error> {
        // Stage pass: send CopyDone to every shard and read CommandComplete + ReadyForQuery.
        // Because each shard is inside an explicit transaction, CopyDone only finalises the
        // COPY (writes pages, builds indexes, checks constraints) — it does NOT commit.
        // The ReadyForQuery status byte is 'T' (in-transaction).
        // A failure here leaves every shard in an open transaction that rolls back when its
        // connection closes → no partial commit.
        for (shard, server) in self.connections.iter_mut().enumerate() {
            // A binary COPY width mismatch (e.g. an int column copied into a bigint) surfaces as
            // protocol_violation "insufficient data left in message"; reclassify it so the
            // operator gets actionable guidance instead of a generic protocol error.
            Self::send_and_confirm(server, CopyDone.into())
                .await
                .map_err(|error| match error {
                    Error::PgError(pg)
                        if pg.code == "08P01"
                            && pg.message == "insufficient data left in message" =>
                    {
                        Error::BinaryFormatMismatch(pg)
                    }
                    other => other,
                })
                .inspect_err(|error| {
                    error!(
                        "CopyDone failed on destination shard {shard}: {error}; \
                         no shard is committed, all roll back on connection close"
                    )
                })?;
        }

        // Commit pass: every shard has staged its rows and is sitting in an open transaction.
        // With 2PC, the commit is atomic across shards: see commit_two_pc().
        // Without 2PC, the shards commit one after another. If a COMMIT fails, the shards
        // committed before it stay committed and the rest roll back on connection close.
        // The validate_destination_has_rows() guard in the table copy retry loop then
        // stops the retry.
        if self.cluster.two_phase_commit() {
            self.commit_two_pc(cancel).await?;
        } else {
            for (shard, server) in self.connections.iter_mut().enumerate() {
                if let Err(error) =
                    Self::send_and_confirm(server, Query::new("COMMIT").into()).await
                {
                    error!(
                        "COMMIT failed on destination shard {shard} during copy_done: {error}; \
                         shards committed before it stay committed, the rest roll back on \
                         connection close"
                    );
                    return Err(error);
                }
            }
        }

        Ok(())
    }

    async fn commit_two_pc(&mut self, cancel: &CancellationToken) -> Result<(), Error> {
        let manager = Manager::get();
        let txn = TwoPcTransaction::new();
        let identifier = self.cluster.identifier();
        let mut phase = TwoPcPhase::Phase1;

        let result = async {
            let _guard_phase_1 = manager
                .transaction_state(txn, &identifier, TwoPcPhase::Phase1)
                .await?;
            self.two_pc_on_shards(txn, TwoPcPhase::Phase1).await?;

            phase = TwoPcPhase::Phase2;
            let _guard_phase_2 = manager
                .transaction_state(txn, &identifier, TwoPcPhase::Phase2)
                .await?;
            self.two_pc_on_shards(txn, TwoPcPhase::Phase2).await?;

            manager.done(txn).await?;
            Ok::<(), Error>(())
        }
        .await;

        let Err(source) = result else {
            return Ok(());
        };

        let wait = Duration::from_millis(config().config.resharding.two_pc_cleanup_timeout);
        match cancel
            .run_until_cancelled(timeout(wait, manager.wait_until_cleaned_up(txn)))
            .await
        {
            None => {
                warn!(
                    "[2pc] copy aborted while the 2pc manager finishes transaction {txn} after {phase} failure: {source}"
                );
                return Err(Error::DataSyncAborted);
            }
            Some(Err(_)) => {
                return Err(Error::TwoPcCleanupPending {
                    transaction: txn,
                    phase,
                    source: Box::new(source),
                });
            }
            Some(Ok(())) => {}
        }

        if phase == TwoPcPhase::Phase1 {
            info!("[2pc] transaction {txn} rolled back after {phase} failure: {source}");
            return Err(source);
        }

        warn!(
            "[2pc] transaction {txn} committed by the 2pc manager after {phase} failure: {source}"
        );
        // The connections that failed are broken and cannot be reattached.
        self.connections.clear();
        Ok(())
    }

    async fn two_pc_on_shards(
        &mut self,
        txn: TwoPcTransaction,
        phase: TwoPcPhase,
    ) -> Result<(), Error> {
        let mut futures = Vec::new();

        for (shard, server) in self.connections.iter_mut().enumerate() {
            // Rollback is not issued here. If this path fails, the TwoPcGuards in
            // commit_two_pc() are dropped without manager.done(), and the 2PC Manager
            // cleanup task issues ROLLBACK PREPARED (Phase1) or COMMIT PREPARED (Phase2)
            // via binding.rs using the same phase_control() helper.
            let query = match phase {
                TwoPcPhase::Rollback => unreachable!(),
                phase => phase_control(txn, shard, phase),
            };
            futures.push(Self::send_and_confirm(server, Query::new(query).into()));
        }

        let mut first_error = None;
        for (shard, result) in join_all(futures).await.into_iter().enumerate() {
            if let Err(error) = result {
                error!(
                    "[2pc] {phase} failed on destination shard {shard} for transaction {txn}: {error}"
                );
                first_error.get_or_insert(error);
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub(crate) async fn flush(&mut self, buffer: Vec<CopyData>) -> Result<(usize, usize), Error> {
        let result = self.copy.shard(buffer.as_slice()).await?;

        let rows = result.len();
        let bytes = result.iter().map(|row| row.len()).sum::<usize>();

        for row in &result {
            for (shard, server) in self.connections.iter_mut().enumerate() {
                match row.shard() {
                    Shard::All => server.send_one(&row.message().into()).await?,
                    Shard::Direct(destination) => {
                        if *destination == shard {
                            server.send_one(&row.message().into()).await?;
                        }
                    }
                    Shard::Multi(multi) => {
                        if multi.contains(&shard) {
                            server.send_one(&row.message().into()).await?;
                        }
                    }
                }
            }
        }

        Ok((rows, bytes))
    }
}

#[cfg(test)]
mod test {
    use bytes::Bytes;

    use crate::{
        backend::{
            pool::LbRequest, replication::publisher::PublicationTable, server::test::test_server,
        },
        config::config,
        frontend::router::parser::binary::{Data, header::Header, tuple::Tuple},
    };

    use super::*;

    /// Execute a query on every primary in the cluster.
    async fn execute(
        cluster: &Cluster,
        query: impl Into<Query> + Clone,
    ) -> Result<(), crate::backend::Error> {
        let query: Query = query.into();
        for shard in 0..cluster.shards().len() {
            let mut server = cluster.primary(shard, &LbRequest::default()).await?;
            server.execute(query.clone()).await?;
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_subscriber() {
        crate::logger();

        let table = PublicationTable {
            schema: "pgdog".into(),
            name: "sharded".into(),
            ..Default::default()
        };

        let copy = CopyStatement::new(
            &table,
            &["id".into(), "value".into()],
            pgdog_config::CopyFormat::Binary,
            Default::default(),
        );
        let cluster = Cluster::new_test(&config());
        cluster.launch();

        execute(
            &cluster,
            "CREATE TABLE IF NOT EXISTS pgdog.sharded (id BIGINT, value TEXT)",
        )
        .await
        .unwrap();

        execute(&cluster, "TRUNCATE TABLE pgdog.sharded")
            .await
            .unwrap();

        let mut subscriber = CopySubscriber::new(&copy, &cluster, &cluster).unwrap();
        subscriber.start_copy().await.unwrap();

        let header = CopyData::new(&Header::default().to_bytes());
        subscriber.flush(vec![header]).await.unwrap();

        for i in 0..25_i64 {
            let id = Data::Column(Bytes::copy_from_slice(&i.to_be_bytes()));
            let email = Data::Column(Bytes::copy_from_slice("test@test.com".as_bytes()));
            let tuple = Tuple::new(&[id, email]);
            subscriber
                .flush(vec![CopyData::new(&tuple.to_bytes())])
                .await
                .unwrap();
        }

        subscriber
            .flush(vec![CopyData::new(&Tuple::new_end().to_bytes())])
            .await
            .unwrap();

        subscriber
            .copy_done(&CancellationToken::new())
            .await
            .unwrap();
        let mut server = cluster.primary(0, &LbRequest::default()).await.unwrap();
        let count = server
            .fetch_all::<i64>("SELECT COUNT(*)::BIGINT FROM pgdog.sharded")
            .await
            .unwrap();
        // Test shards point to the same database.
        // Otherwise, it would of been 50 if this didn't work (all shard).
        assert_eq!(count.first().unwrap().clone(), 25);

        execute(&cluster, "TRUNCATE TABLE pgdog.sharded")
            .await
            .unwrap();

        cluster.shutdown();
    }

    #[tokio::test]
    async fn send_and_confirm_skips_async_messages() {
        crate::logger();

        let server = test_server().await;
        let mut conn = ParallelConnection::new(server).unwrap();

        // RAISE WARNING emits a NoticeResponse ('N') before the statement's
        // CommandComplete. Without async-message skipping this was misread as
        // OutOfSync('N'); it must now be transparently skipped.
        CopySubscriber::send_and_confirm(
            &mut conn,
            Query::new("DO $$ BEGIN RAISE WARNING 'noise'; END $$").into(),
        )
        .await
        .unwrap();

        // The connection is left at a clean ReadyForQuery boundary, so it can be
        // handed back to the pool.
        let server = conn.reattach().await.unwrap();
        assert!(server.in_sync());
    }

    #[tokio::test]
    async fn send_and_confirm_drains_to_ready_after_error_with_notice() {
        crate::logger();

        let server = test_server().await;
        let mut conn = ParallelConnection::new(server).unwrap();

        // A NoticeResponse precedes the ErrorResponse. The notice is skipped, the
        // error is surfaced, and drain_to_ready consumes the trailing ReadyForQuery
        // so the connection is not left mid-protocol.
        let result = CopySubscriber::send_and_confirm(
            &mut conn,
            Query::new("DO $$ BEGIN RAISE WARNING 'noise'; RAISE EXCEPTION 'boom'; END $$").into(),
        )
        .await;

        assert!(matches!(result, Err(Error::PgError(_))));

        // drain_to_ready left the connection at a ReadyForQuery boundary.
        let server = conn.reattach().await.unwrap();
        assert!(server.in_sync());
    }
}
