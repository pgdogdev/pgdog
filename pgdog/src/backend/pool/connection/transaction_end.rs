use once_cell::sync::Lazy;
use pgdog_postgres_types::Format;
use pgdog_stats::Lsn;

use super::*;
use crate::net::{DataRow, ErrorResponse, NoticeResponse, ParameterStatus};

static COMMIT: Lazy<ClientRequest> =
    Lazy::new(|| ClientRequest::from(vec![Query::new("COMMIT").into()]));
static COMMIT_WITH_LSN: Lazy<ClientRequest> = Lazy::new(|| {
    ClientRequest::from(vec![
        Query::new("COMMIT").into(),
        Query::new(
            "SELECT CASE WHEN pg_is_in_recovery()
                   THEN pg_last_wal_replay_lsn()
                   ELSE pg_current_wal_insert_lsn()
              END",
        )
        .into(),
    ])
});
static ROLLBACK: Lazy<ClientRequest> =
    Lazy::new(|| ClientRequest::from(vec![Query::new("ROLLBACK").into()]));

#[derive(Default, Debug)]
pub(super) struct TransactionEndServer {
    pub(super) parameter_statuses: Vec<ParameterStatus>,
    pub(super) notice: Option<NoticeResponse>,
    pub(super) error: Option<ErrorResponse>,
    pub(super) lsn: Option<Lsn>,
}

impl TransactionEndServer {
    pub(super) async fn send(
        server: &mut LinkedServer,
        rollback: bool,
        fetch_lsn: bool,
    ) -> Result<Self, Error> {
        let mut end = Self::default();

        let req = if rollback {
            &ROLLBACK
        } else if fetch_lsn {
            &COMMIT_WITH_LSN
        } else {
            &COMMIT
        };

        server.send(req).await?;

        while server.has_more_messages() {
            let message = server.read().await?;
            match message.code() {
                'N' if end.notice.is_none() => end.notice = Some(message.try_into()?),
                'S' => end.parameter_statuses.push(message.try_into()?),
                'E' if end.error.is_none() && (!fetch_lsn || end.lsn.is_none()) => {
                    end.error = Some(message.try_into()?)
                }
                'D' if fetch_lsn => {
                    end.lsn = DataRow::try_from(message)?.get(0, Format::Text);
                }
                _ => (),
            }
        }

        Ok(end)
    }
}

#[derive(Default, Debug)]
pub(crate) struct TransactionEnd {
    pub(crate) parameter_statuses: Vec<ParameterStatus>,
    pub(crate) notice: Option<NoticeResponse>,
    pub(crate) error: Option<ErrorResponse>,
}

impl From<TransactionEndServer> for TransactionEnd {
    fn from(value: TransactionEndServer) -> Self {
        Self {
            parameter_statuses: value.parameter_statuses,
            notice: value.notice,
            error: value.error,
        }
    }
}

impl TransactionEnd {
    pub(super) fn merge(&mut self, other: Self) {
        if !other.parameter_statuses.is_empty() {
            for status in other.parameter_statuses {
                if self
                    .parameter_statuses
                    .iter()
                    .find(|existing| existing.name == status.name)
                    .is_none()
                {
                    self.parameter_statuses.push(status);
                }
            }
        }

        if self.notice.is_none() {
            self.notice = other.notice;
        }

        if self.error.is_none() {
            self.error = other.error;
        }
    }
}
