use pgdog_stats::Lsn;

use super::*;
// use crate::net::{DataRow, ErrorResponse, Message, Protocol};

#[derive(Debug, Clone, Default)]
pub(crate) struct TransactionEndResult {
    pub(crate) lsn: Option<Lsn>,
}

impl TransactionEndResult {
    pub(super) fn handle(&mut self, message: Message) -> Result<(), Error> {
        match message.code() {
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
