use pgdog_stats::Lsn;

use super::*;

#[derive(Debug, Clone, Default)]
pub(crate) struct ClientLinkResult {
    pub(crate) executed_stmts: usize,
    pub(crate) lsn: Option<Lsn>,
}

impl ClientLinkResult {
    pub(super) fn parse(messages: &[Message]) -> Result<Self, Error> {
        let mut executed_stmts = 0;
        let mut lsn = None;

        for message in messages {
            match message.code() {
                'C' => executed_stmts += 1,
                'D' => {
                    let row = DataRow::from_bytes(message.to_bytes())?;
                    lsn = Some(
                        row.get::<Lsn>(0, Format::Text)
                            .ok_or(Error::Type(pgdog_postgres_types::Error::NotPgLsn))?,
                    );
                }
                _ => (),
            }
        }

        Ok(Self {
            executed_stmts,
            lsn,
        })
    }
}
