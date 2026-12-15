use std::time::Duration;

use pgdog_stats::State;
use tokio::time::Instant;

use super::Pool;

impl Pool {
    /// Pool state.
    pub(crate) fn state(&self) -> State {
        let now = Instant::now();
        let lsn_stats = self.lsn_stats();
        let guard = self.lock();

        State {
            checked_out: guard.checked_out(),
            idle: guard.idle(),
            total: guard.total(),
            online: guard.online,
            empty: guard.idle() == 0,
            min_pool_size: guard.min(),
            max_pool_size: guard.max(),
            paused: guard.paused,
            waiting: guard.waiting.len(),
            errors: guard.errors,
            out_of_sync: guard.out_of_sync,
            re_synced: guard.re_synced,
            locked: guard.count_locked_connections(),
            stats: *guard.stats,
            maxwait: guard
                .waiting
                .iter()
                .next()
                .map(|req| now.duration_since(req.request.created_at))
                .unwrap_or(Duration::ZERO),
            pooler_mode: self.config().pooler_mode,
            replica_lag: guard.replica_lag,
            force_close: guard.force_close,
            lsn_stats: *lsn_stats,
        }
    }
}
