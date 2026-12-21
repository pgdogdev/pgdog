use super::{ClientRequest, Error, QueryEngine, QueryEngineContext, fake::FakeResponse};

impl QueryEngine {
    /// Respond to an empty simple query without checking out a server.
    pub(super) async fn healthcheck(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<(), Error> {
        self.fake_command_response(
            context,
            &client_request.messages,
            &FakeResponse::empty_query(),
        )
        .await
    }
}
