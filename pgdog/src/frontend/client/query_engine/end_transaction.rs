use tokio::time::Instant;

use crate::net::{NoticeResponse, ParameterStatus};

use super::fake::{FakeCommand, FakeResponse};
use super::*;

impl QueryEngine {
    pub(super) async fn end_transaction(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        rollback: bool,
    ) -> Result<(), Error> {
        let mut command = FakeCommand::new(if rollback { "ROLLBACK" } else { "COMMIT" });
        if !context.in_transaction() {
            command = command.with_notice(NoticeResponse::from(ErrorResponse::no_transaction()));
        }
        if client_request.is_executable() {
            let statuses = if self.backend.connected() {
                self.end_connected(context, client_request, rollback)
                    .await?
            } else {
                context.params.transaction_end_status(rollback).collect()
            };
            for status in statuses {
                command = command.with_parameter_status(status, None);
            }
            self.backend.transaction_ended();
            self.transaction_markers.transaction_ended().await?;
            context.transaction = None; // Clear transaction state
        }

        self.fake_command_response(
            context,
            &client_request.messages,
            &FakeResponse::new([command]),
        )
        .await?;

        if rollback {
            self.notify_buffer.clear();
        }

        Ok(())
    }

    async fn end_connected(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        rollback: bool,
    ) -> Result<Vec<ParameterStatus>, Error> {
        context.rollback = rollback;

        // 2pc is used for cross-shard writes and is not needed for rollbacks.
        let two_pc = self.backend.cluster()?.two_pc_enabled()
            && client_request.route().is_write()
            && !rollback
            && context.transaction().map(|t| t.write()).unwrap_or(false)
            && self.backend.connected_servers() > 1;

        let mut statuses = if two_pc {
            self.end_two_pc(false).await?;
            vec![]
        } else {
            let result = self
                .backend
                .end_transaction(self.transaction_markers.has_markers(), rollback)
                .await?;

            self.transaction_markers.set_lsn(result.lsn);
            result.parameter_status
        };

        if statuses.is_empty() {
            // Capture SET LOCAL changes before cleanup applies restored values.
            statuses.extend(context.params.transaction_end_status(rollback));
        } else {
            // FakeResponse emits parameter changes in reverse order.
            statuses.reverse();
        }

        self.backend.transaction_complete(rollback);
        self.temp_tables.finish_transaction(rollback);
        self.sync_lock();

        let now = self
            .backend
            .take_last_query_exec_time()
            .filter(|time| *time >= context.query_start)
            .unwrap_or_else(Instant::now);
        self.stats.query(now);
        self.stats.transaction(two_pc, now);

        self.cleanup_backend(context).await?;
        Ok(statuses)
    }

    pub(super) async fn end_two_pc(&mut self, rollback: bool) -> Result<(), Error> {
        let cluster = self.backend.cluster()?;

        if rollback {
            self.backend.execute("ROLLBACK").await?;
            self.backend.transaction_ended();
            self.two_pc.reset();
            return Ok(());
        }

        let identifier = cluster.identifier();
        let transaction = self.two_pc.transaction();

        // If interrupted here, the transaction must be rolled back.
        let _guard_phase_1 = self.two_pc.phase_one(&identifier).await?;
        self.backend
            .two_pc(transaction, TwoPcPhase::Phase1, false)
            .await?;

        debug!("[2pc] phase 1 complete");

        // If interrupted here, the transaction must be committed.
        let _guard_phase_2 = self.two_pc.phase_two(&identifier).await?;
        self.backend
            .two_pc(transaction, TwoPcPhase::Phase2, false)
            .await?;

        debug!("[2pc] phase 2 complete");

        // Remove transaction from 2pc state manager.
        self.two_pc.done().await?;
        self.backend.transaction_ended();

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_test;
    use crate::frontend::client::{Transaction, TransactionType};
    use crate::net::{Query, Stream};

    #[tokio::test]
    async fn test_transaction_state_not_cleared() {
        load_test();

        // Create a test client with DevNull stream (doesn't require real I/O)
        let mut client =
            crate::frontend::Client::new_test(Stream::dev_null(), Parameters::default());
        client.transaction = Some(Transaction::new(TransactionType::ReadWrite));

        // Create a default query engine (avoids backend connection)
        let mut engine = QueryEngine::from_client(&client).unwrap();
        // state copied from client
        let (mut context, client_request) = QueryEngineContext::new(&mut client);
        client_request.messages.push(Query::new("COMMIT").into());

        let result = engine
            .end_transaction(&mut context, client_request, false)
            .await;
        assert!(result.is_ok(), "end_transaction should succeed");

        assert_eq!(
            context
                .transaction
                .map(|transaction| transaction.transaction_type()),
            None,
            "transaction state should be cleared, but is {:?}",
            context
                .transaction
                .map(|transaction| transaction.transaction_type())
        );
    }
}
