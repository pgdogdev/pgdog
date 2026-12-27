use super::*;
use crate::net::{ErrorResponse, NoticeResponse, ParameterStatus};

#[derive(Default, Debug)]
pub(crate) struct TransactionEnd {
    pub(crate) parameter_statuses: Vec<ParameterStatus>,
    pub(crate) notice: Option<NoticeResponse>,
    pub(crate) error: Option<ErrorResponse>,
}

impl Connection {
    /// End the transaction on all currently connected shards.
    pub(crate) async fn transaction_end(
        &mut self,
        rollback: bool,
    ) -> Result<TransactionEnd, Error> {
        let mut end = TransactionEnd::default();
        if !self.connected() {
            return Ok(end);
        }

        // The default route targets all participants, regardless of client routing hints.
        let query = Query::new(if rollback { "ROLLBACK" } else { "COMMIT" });
        self.binding
            .send(&ClientRequest::from(vec![query.into()]))
            .await?;

        while self.binding.has_more_messages() {
            let message = self.binding.read().await?;
            match message.code() {
                'N' if end.notice.is_none() => end.notice = Some(message.try_into()?),
                'S' => end.parameter_statuses.push(message.try_into()?),
                'E' if end.error.is_none() => end.error = Some(message.try_into()?),
                _ => (),
            }
        }
        Ok(end)
    }
}
