use crate::net::{CommandComplete, DataRow, Field, Protocol, ReadyForQuery, RowDescription};

use super::*;

impl QueryEngine {
    /// SHOW pgdog.shards.
    pub(super) async fn show_internal_value(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        field: String,
        value: String,
    ) -> Result<(), Error> {
        let bytes_sent = context
            .stream
            .send_many(&[
                RowDescription::new(&[Field::text(&field)]).message(),
                DataRow::from_columns(vec![value]).message(),
                CommandComplete::from_str("SHOW").message(),
                ReadyForQuery::in_transaction(context.in_transaction()).message(),
            ])
            .await?;

        self.stats.sent(bytes_sent);

        Ok(())
    }
}
