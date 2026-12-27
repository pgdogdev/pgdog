use pgdog_stats::Lsn;

use super::*;

#[derive(Debug, Default)]
pub(crate) struct TransactionEndResult {
    pub(crate) lsn: Option<Lsn>,
    pub(crate) parameter_status: Vec<ParameterStatus>,
}

impl TransactionEndResult {
    pub(super) fn handle(&mut self, message: Message) -> Result<(), Error> {
        match message.code() {
            'S' => self
                .parameter_status
                .push(ParameterStatus::from_bytes(message.to_bytes())?),
            'D' => {
                let row = DataRow::from_bytes(message.to_bytes())?;
                self.lsn = Some(
                    row.get::<Lsn>(0, Format::Text)
                        .ok_or(Error::Type(pgdog_postgres_types::Error::NotPgLsn))?,
                );
            }
            'E' => {
                return Err(Error::ExecutionError(Box::new(ErrorResponse::try_from(
                    message,
                )?)));
            }
            _ => (),
        }

        Ok(())
    }
}
