use tokio::time::Instant;

use super::fake::{FakeCommand, FakeResponse};
use super::*;

impl QueryEngine {
    pub(super) async fn end_transaction(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        rollback: bool,
    ) -> Result<(), Error> {
        let messages = &client_request.messages;
        if !client_request.is_executable() {
            return self
                .fake_command_response(context, messages, &FakeResponse::new([]))
                .await;
        }

        // A failed transaction must roll back on every shard, even on COMMIT.
        let rollback = rollback || context.in_error();
        let connected = self.backend.connected();
        let two_pc = !rollback
            && self.backend.connected_servers() > 1
            && context.transaction().is_some_and(|t| t.write())
            && client_request.route().is_write()
            && self.backend.cluster()?.two_pc_enabled();

        let end = if two_pc {
            self.end_two_pc(false).await?;
            Default::default()
        } else {
            self.backend.end_transaction(rollback).await?
        };

        let rollback = rollback || end.error.is_some();
        let mut command = FakeCommand::new(if rollback { "ROLLBACK" } else { "COMMIT" });
        if let Some(notice) = end.notice {
            command = command.with_notice(notice);
        } else if !connected && !context.in_transaction() {
            command = command.with_notice(ErrorResponse::no_transaction().into());
        }
        let mut statuses = end.parameter_statuses;
        if connected && !two_pc {
            // FakeResponse reverses the order of parameters to match what Postgres is doing,
            // but this is coming from Postgres already in expected order.
            statuses.reverse();
        } else {
            statuses.extend(context.params.transaction_end_status(rollback));
        }
        for status in statuses {
            command = command.with_parameter_status(status, None);
        }

        self.backend.transaction_complete(rollback);
        context.transaction = None;
        self.temp_tables.finish_transaction(rollback);
        self.sync_lock();

        if rollback {
            self.notify_buffer.clear();
            context.params.rollback();
        } else if context.params.commit() {
            self.comms.update_params(context.params);
        }

        if connected {
            let now = Instant::now();
            self.stats.query(now);
            self.stats.transaction(two_pc, now);
            self.cleanup_backend(context).await?;
        }

        let response = match end.error {
            Some(error) => FakeResponse::new([]).with_error(error),
            None => FakeResponse::new([command]),
        };
        self.fake_command_response(context, messages, &response)
            .await
    }

    pub(super) async fn end_two_pc(&mut self, rollback: bool) -> Result<(), Error> {
        let cluster = self.backend.cluster()?;

        if rollback {
            self.backend.execute("ROLLBACK").await?;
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
        self.two_pc.done().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::client::{Transaction, TransactionType};
    use crate::net::Query;

    #[tokio::test]
    async fn test_transaction_state_cleared() -> Result<(), Error> {
        let mut client = test::test_client();
        client.transaction = Some(Transaction::new(TransactionType::ReadWrite));
        let mut engine = QueryEngine::from_client(&client)?;
        let (mut context, client_request) = QueryEngineContext::new(&mut client);
        client_request.messages.push(Query::new("COMMIT").into());

        engine
            .end_transaction(&mut context, client_request, false)
            .await?;
        assert!(context.transaction.is_none());
        Ok(())
    }
}
