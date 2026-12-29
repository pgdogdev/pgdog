use crate::frontend::client::{TransactionType, transaction_type::Transaction};

use super::fake::{FakeCommand, FakeResponse};
use super::*;

impl QueryEngine {
    /// BEGIN
    pub(super) async fn start_transaction(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        transaction_type: TransactionType,
    ) -> Result<(), Error> {
        context.transaction = Some(Transaction::started_at(
            transaction_type,
            context.statement_start.time(),
        ));
        context.params.begin();

        self.backend
            .start_transaction(transaction_type.read_only(), client_request)?;

        if self.backend.connected() {
            self.execute(context, client_request, None).await?;
        } else {
            self.fake_command_response(
                context,
                &client_request.messages,
                &FakeResponse::new([FakeCommand::new("BEGIN")]),
            )
            .await?;
        }

        Ok(())
    }
}
