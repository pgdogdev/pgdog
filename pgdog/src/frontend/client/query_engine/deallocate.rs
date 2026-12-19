use super::fake::FakeResponse;
use crate::frontend::{DeallocateTarget, prepared_statements::Deallocation};

use super::*;

impl QueryEngine {
    /// Handle `DEALLOCATE` the way Postgres would, without touching statements
    /// other clients share on the server connections.
    pub(super) async fn deallocate(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &mut ClientRequest,
        target: &DeallocateTarget,
    ) -> Result<(), Error> {
        if !self
            .transaction_error_check(context, client_request)
            .await?
        {
            return Ok(());
        }

        // Drivers parse and describe a statement before running it.
        // Only the request that executes it releases anything.
        if !client_request.runs_statement() {
            return self
                .fake_command_response(
                    context,
                    &client_request.messages,
                    &FakeResponse::command("DEALLOCATE"),
                )
                .await;
        }

        let response = match target {
            DeallocateTarget::Statement(name) => {
                match context.prepared_statements.deallocate(name) {
                    Deallocation::Closed => FakeResponse::command("DEALLOCATE"),
                    Deallocation::Missing => {
                        if let Some(transaction) = context.transaction.as_mut() {
                            transaction.set_error();
                        }
                        FakeResponse::new([])
                            .with_error(ErrorResponse::missing_prepared_statement(name))
                    }
                    Deallocation::Forward => {
                        return self.execute(context, client_request, None).await;
                    }
                }
            }
            DeallocateTarget::All => {
                if !context.prepared_statements.deallocate_all() {
                    return self.execute(context, client_request, None).await;
                }
                FakeResponse::command("DEALLOCATE ALL")
            }
        };

        self.fake_command_response(context, &client_request.messages, &response)
            .await
    }
}
