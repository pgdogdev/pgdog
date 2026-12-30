//! Load balanced connection pool.

use std::{
    cmp::Reverse,
    sync::{
        Arc, Once,
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use futures::stream::{FuturesUnordered, StreamExt};
use pgdog_config::MAX_DURATION;
use pgdog_util::SharedStr;
use rand::seq::SliceRandom;
use smallvec::SmallVec;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::{config::config, net::messages::FrontendPid};
use crate::{
    config::{
        LabelFallback, LoadBalancerConfig, LoadBalancingStrategy, LsnFallback, ReadWriteSplit, Role,
    },
    net::Parameters,
};

use super::{Error, Guard, Oids, Pool, PoolConfig, PoolRole};
use crate::util::safe_timeout;

mod args;
pub(crate) mod ban;
pub(crate) mod monitor;
pub(crate) mod request;
pub(crate) mod target_health;
pub(crate) mod transaction_markers;

pub(crate) use args::LbArgs;
use ban::Ban;
pub(crate) use ban::UnbanReason;
use monitor::*;
pub(crate) use request::LbRequest;
pub(crate) use target_health::*;
pub(in crate::backend) use transaction_markers::TRANSACTION_MARKERS;

#[cfg(test)]
mod test;

/// Read targets selected for one request.
type Targets<'a> = SmallVec<[&'a Target; 32]>;

fn has_replica(candidates: &[&Target]) -> bool {
    candidates
        .iter()
        .any(|target| target.role() == Role::Replica)
}

fn has_unbanned_replica(candidates: &[&Target]) -> bool {
    candidates
        .iter()
        .any(|target| target.role() == Role::Replica && !target.ban.banned())
}

/// Decide if the primary stays in `candidates` for a read.
///
#[doc = include_str!("primary_reads.md")]
fn primary_reads(rw_split: ReadWriteSplit, read_only: bool, state: &LbRequestState<'_>) -> bool {
    use ReadWriteSplit::*;

    let candidates = &state.candidates;

    // No replica reached the LSN and the fallback is disabled:
    // only a primary that takes normal reads may serve.
    if state.force_primary {
        return true;
    }

    let has_unbanned_replica = || has_unbanned_replica(candidates);

    match rw_split {
        // If `read_only` is true, only allow if there's no replicas.
        IncludePrimary => !(read_only && has_unbanned_replica()),
        // Include primary only if all replicas have been eliminated by the replica
        // lag filter or are banned.
        #[allow(deprecated)]
        IncludePrimaryIfReplicaLag => !has_unbanned_replica(),
        IncludePrimaryIfReplicaBanned => {
            !(read_only && has_unbanned_replica())
                && (candidates
                    .iter()
                    .any(|target| target.role() == Role::Replica && target.ban.banned())
                    || candidates.len() == 1) // The second condition is for when there is only the primary (just one target, doesn't matter what role it is).
        }
        // Read from primary only if there is no replicas at all.
        // If replicas are banned that will lead to [`Error::AllReplicasDown`]
        ExcludePrimary => !has_replica(candidates),
        // We read from the primary anyway if we have no available replicas.
        // PreferPrimary makes all queries writes. If a query lands here,
        // it's because of pgdog.role=replica.
        PreferPrimary => !has_unbanned_replica(),
    }
}

/// Read query load balancer target.
#[derive(Clone, Debug)]
pub(crate) struct Target {
    pub(crate) pool: Pool,
    pub(crate) ban: Ban,
    role: PoolRole,
    /// Auto targets start as replicas before their roles are actually known.
    role_detected: Arc<AtomicBool>,
    /// Smooth weighted round-robin current weight tracker.
    current_weight: Arc<AtomicI64>,
}

impl Target {
    pub(super) fn new(pool: Pool, role: Role) -> Self {
        let ban = Ban::new(&pool);
        let role_detected = !pool.config().role_detection;

        // Set pool to last known role.
        pool.set_role(role);

        Self {
            ban,
            role: PoolRole::new(role),
            role_detected: Arc::new(AtomicBool::new(role_detected)),
            pool,
            current_weight: Arc::new(AtomicI64::new(0)),
        }
    }

    /// The target has replayed at least `lsn`.
    fn reached_lsn(&self, lsn: u64) -> bool {
        static AURORA_LSN_WARNING: Once = Once::new();

        let stats = self.pool.lsn_stats();
        if stats.aurora {
            // there is no simple way to get last written lsn and fetch
            // the lsn for aurora replicas, so we expect this feature not
            // used for the aurora environment.
            AURORA_LSN_WARNING.call_once(|| {
                warn!(
                    "Aurora replicas don't report their LSN, so they can't serve reads with \"pgdog_lsn\" [{}]",
                    self.pool.addr()
                );
            });
        }
        stats.lsn.lsn >= lsn
    }

    fn has_label(&self, label: &str) -> bool {
        self.pool
            .addr()
            .labels
            .iter()
            .any(|candidate| candidate == label)
    }

    /// Get role.
    pub(super) fn role(&self) -> Role {
        self.role.role()
    }

    /// Set a role and mark detection resolved for this target.
    pub(super) fn set_role(&self, role: Role) -> bool {
        let lb = self.role.set_role(role);
        let pool = self.pool.set_role(role);
        self.role_detected.store(true, Ordering::Release);

        debug_assert_eq!(
            lb, pool,
            "pool and lb role must agree: lb={lb}, pool={pool}"
        );

        lb && pool
    }

    /// The role for this target is no longer known, e.g.,
    /// we never received its LSN stats and we haven't detected
    /// a primary either.
    pub(super) fn unset_role(&self) {
        self.role_detected.store(false, Ordering::Release)
    }

    pub(super) fn health(&self) -> &TargetHealth {
        &self.pool.inner().health
    }
}

/// State for processing a single request.
#[derive(Debug, Default)]
struct LbRequestState<'a> {
    candidates: Targets<'a>,
    force_primary: bool,
    label_matched: bool,
}

impl LbRequestState<'_> {
    fn filter_by_reached_lsn(&mut self, request_lsn: u64) {
        self.candidates
            .retain(|target| target.role() == Role::Primary || target.reached_lsn(request_lsn));
    }
}

/// Load balancer.
#[derive(Clone, Default, Debug)]
pub(crate) struct LoadBalancer {
    /// Database name in pgdog.toml.
    pub(super) name: SharedStr,
    /// Shard number.
    shard: usize,
    /// Read/write targets.
    pub(super) targets: Vec<Target>,
    /// Connection checkout timeout.
    checkout_timeout: Duration,
    /// Round robin atomic counter.
    pub(super) round_robin: Arc<AtomicUsize>,
    /// Chosen load balancing strategy.
    pub(super) lb_strategy: LoadBalancingStrategy,
    /// Shutdown signal for the replicas monitor.
    pub(super) maintenance: CancellationToken,
    /// Pool elected as primary by automatic role detection.
    pub(super) elected_primary: Arc<watch::Sender<Option<Pool>>>,
    /// Read/write split.
    pub(super) rw_split: ReadWriteSplit,
    /// Load balancer settings from `[load_balancer]`, user override applied.
    pub(super) config: LoadBalancerConfig,
}

impl LoadBalancer {
    /// Create new replicas pools.
    pub(crate) fn new(
        LbArgs {
            name,
            shard,
            primary,
            addrs,
            lb_config,
            lb_strategy,
            rw_split,
            oids,
        }: LbArgs<'_>,
    ) -> LoadBalancer {
        let mut targets: Vec<_> = addrs
            .iter()
            .map(|config| {
                let role = match config.address.configured_role {
                    Role::Auto => Role::Replica,
                    role => role,
                };
                Target::new(Pool::with_oid_mapping(config, Arc::clone(&oids)), role)
            })
            .collect();

        let primary_target = primary
            .as_ref()
            .map(|pool| Target::new(pool.clone(), Role::Primary));

        if let Some(primary) = primary_target {
            targets.push(primary);
        }

        let first_config = primary
            .as_ref()
            .map(|pool| *pool.config())
            .or_else(|| addrs.first().map(|addr| addr.config));
        let checkout_timeout = first_config
            .map(|config| config.checkout_timeout)
            .unwrap_or(Duration::from_millis(
                config().config.general.checkout_timeout, // FIXME: This is a dumb workaround for tests that don't provide any targets.
            ));

        Self {
            name: name.clone(),
            shard,
            targets,
            checkout_timeout,
            round_robin: Arc::new(AtomicUsize::new(0)),
            lb_strategy,
            maintenance: CancellationToken::new(),
            elected_primary: Arc::new(watch::Sender::new(None)),
            rw_split,
            config: lb_config,
        }
    }

    /// Get the primary pool, if configured.
    pub(crate) fn primary(&self) -> Option<&Pool> {
        self.primary_target().map(|target| &target.pool)
    }

    /// Get the primary read target containing the pool, ban state, and health.
    ///
    /// Unlike [`primary()`], this returns the full target struct which allows
    /// access to ban and health state for monitoring and testing purposes.
    pub(crate) fn primary_target(&self) -> Option<&Target> {
        self.targets
            .iter()
            .rev() // If there is a primary, it's likely to be last.
            .find(|target| target.role() == Role::Primary)
    }

    /// Detect database roles from pg_is_in_recovery() and
    /// return new primary (if any), and replicas.
    pub(crate) fn redetect_roles(&self) -> bool {
        let mut promoted = false;

        let mut targets = self
            .targets
            .clone()
            .into_iter()
            .map(|target| (target.pool.lsn_stats(), target))
            .collect::<Vec<_>>();

        // Pick the primary with the greatest timeline, then the freshest
        // LSN stats, among targets with pg_is_in_recovery() = false.
        //
        // The old primary is still part of the config and will be demoted
        // to replica. If it's down, it will be banned from serving traffic.
        //
        let now = SystemTime::now();
        targets.sort_by_cached_key(|target| (Reverse(target.0.timeline), target.0.lsn_age(now)));

        let primary = targets
            .iter()
            .position(|target| !target.0.replica && target.0.valid());

        self.elected_primary.send_replace(None);

        if let Some(primary) = primary {
            promoted = targets[primary].1.set_role(Role::Primary);

            if promoted {
                warn!("new primary chosen: {}", targets[primary].1.pool.addr());
            }

            // Demote everyone else to replicas.
            targets
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != primary)
                .for_each(|(_, target)| {
                    target.1.set_role(Role::Replica);
                });
        } else {
            for (stats, target) in &targets {
                if stats.valid() {
                    target.set_role(Role::Replica);
                } else if self.role_detection_enabled() {
                    target.unset_role();
                }
            }
        }

        self.elected_primary.send_replace(self.primary().cloned());

        promoted
    }

    /// Launch replica pools and start the monitor.
    pub(crate) fn launch(&self) {
        let lsn_wait = self.config.lsn_wait;
        let lsn_wait_interval = if lsn_wait.enabled() {
            lsn_wait.interval()
        } else {
            // this will disable the fast lsn checks instead
            MAX_DURATION
        };

        self.targets
            .iter()
            .for_each(|target| target.pool.launch_with_lsn_wait(lsn_wait_interval));
        Monitor::spawn(self);
    }

    /// Check that the load balancer targets are all launched.
    pub(crate) fn online(&self) -> bool {
        self.targets.iter().all(|target| target.pool.lock().online)
    }

    /// Get a live connection from the pool.
    pub(crate) async fn get(&self, request: &LbRequest<'_>) -> Result<Guard, Error> {
        self.get_internal(request).await
    }

    /// Get parameters from first non-banned connection pool.
    pub(crate) async fn params(&self, request: &LbRequest<'_>) -> Result<&Arc<Parameters>, Error> {
        if let Some(target) = self.targets.iter().find(|target| !target.ban.banned()) {
            return target.pool.params(request).await;
        }

        Err(Error::AllReplicasDown)
    }

    /// Move connections from this replica set to another.
    ///
    /// Uses address-based matching so existing pools survive replica additions or
    /// removals: each old target is paired with the new target that shares its
    /// address. New targets with no matching old target start empty; old targets
    /// with no match in the new config have their connections dropped.
    ///
    /// Returns the amount of `Pools` that moved from one replica to the other.
    pub(crate) fn move_conns_to(&self, destination: &LoadBalancer) -> usize {
        let mut moved: usize = 0;

        for from in &self.targets {
            if let Some(to) = destination
                .targets
                .iter()
                .find(|to| from.pool.has_compatible_address_with(&to.pool))
            {
                from.pool.move_conns_to(&to.pool);
                moved += 1;

                // Carry over detected roles and LSN stats so the new load balancer
                // doesn't briefly appear read-only before the role detector runs.
                to.set_role(from.role());
                to.role_detected.store(
                    from.role_detected.load(Ordering::Acquire),
                    Ordering::Release,
                );
                to.pool.set_lsn_stats(from.pool.lsn_stats());
                to.ban.carry_manual_ban(&from.ban);
            }
        }
        destination.require_healthcheck_for_new_targets(&self.targets);

        moved
    }

    /// True if the LB has any target that can serve replica reads.
    pub(crate) fn has_replicas(&self) -> bool {
        self.targets
            .iter()
            .any(|target| target.role() == Role::Replica)
    }

    /// True if target roles are detected automatically.
    pub(crate) fn role_detection_enabled(&self) -> bool {
        !self.targets.is_empty()
            && self
                .targets
                .iter()
                .all(|target| target.pool.config().role_detection)
    }

    /// True if every target has a configured or detected role.
    pub(crate) fn roles_detected(&self) -> bool {
        self.targets
            .iter()
            .all(|target| target.role_detected.load(Ordering::Acquire))
    }

    /// Cancel a query if one is running.
    pub(crate) async fn cancel(&self, id: FrontendPid) -> Result<(), super::super::Error> {
        for target in &self.targets {
            target.pool.cancel(id).await?;
        }

        Ok(())
    }

    /// Collect all connection pools used for read queries.
    pub(crate) fn pools_with_roles_and_bans(&self) -> Vec<(Role, Ban, Pool)> {
        let result: Vec<_> = self
            .targets
            .iter()
            .map(|target| (target.role(), target.ban.clone(), target.pool.clone()))
            .collect();

        result
    }

    /// Wait until automatic role detection elects a primary.
    ///
    /// Fails with [`Error::CheckoutTimeout`] if no election happens in time.
    #[allow(clippy::unnecessary_lazy_evaluations)]
    async fn wait_primary(&self) -> Result<Pool, Error> {
        let mut receiver = self.elected_primary.subscribe();

        safe_timeout(self.checkout_timeout, receiver.wait_for(|p| p.is_some()))
            .await
            .map_err(|_| Error::CheckoutTimeout)?
            .ok()
            .and_then(|elected| elected.as_ref().cloned())
            .ok_or_else(|| Error::NoPrimary)
    }

    /// Check out a connection from the primary.
    ///
    /// In automatic mode, the caller waits for an election. Static
    /// replica-only configurations fail immediately with [`Error::NoPrimary`].
    pub(super) async fn get_primary(&self, request: &LbRequest<'_>) -> Result<Guard, Error> {
        if let Some(pool) = self.primary() {
            return pool.get(request).await;
        }

        if !self.role_detection_enabled() {
            return Err(Error::NoPrimary);
        }

        self.wait_primary().await?.get(request).await
    }

    fn select_by_label(
        &self,
        request: &LbRequest<'_>,
        state: &mut LbRequestState<'_>,
    ) -> Result<(), Error> {
        let candidates = &mut state.candidates;

        let Some(label) = request.label else {
            candidates.retain(|c| !c.pool.addr().label_required);
            return Ok(());
        };

        let with_labels: Targets = candidates
            .iter()
            .filter(|c| c.has_label(label))
            .copied()
            .collect();

        if !with_labels.is_empty() {
            *candidates = with_labels;
            state.label_matched = true;
        } else if self.config.label_fallback() == LabelFallback::Error {
            return Err(Error::NoReplicaWithLabel);
        }

        Ok(())
    }

    fn select_by_transaction_marker(
        &self,
        request: &LbRequest<'_>,
        state: &mut LbRequestState<'_>,
    ) {
        if let Some(ref marker) = request.transaction_marker
            && let Some(lsn) = TRANSACTION_MARKERS.marked(marker, &self.name, self.shard)
        {
            state.filter_by_reached_lsn(lsn.lsn);
        }
    }

    async fn select_by_lsn(
        &self,
        request: &LbRequest<'_>,
        state: &mut LbRequestState<'_>,
    ) -> Result<(), Error> {
        let Some(request_lsn) = request.lsn else {
            return Ok(());
        };

        if !has_replica(&state.candidates) {
            // if there is no replica then the usual logic with rw_split should
            // apply, by either using primary or failing with no replicas available
            return Ok(());
        }

        if self.config.lsn_wait.enabled()
            && !state
                .candidates
                .iter()
                .any(|target| target.role() == Role::Replica && target.reached_lsn(request_lsn))
        {
            Box::pin(self.wait_lsn(&state.candidates, request_lsn)).await?;
        }

        state.filter_by_reached_lsn(request_lsn);

        if state.candidates.is_empty() {
            return Err(Error::NoReplicaAtLsn);
        }

        // if we've filtered out some replicas
        if !has_replica(&state.candidates) {
            match self.config.lsn_fallback() {
                LsnFallback::Primary => state.force_primary = true,
                #[allow(deprecated)]
                LsnFallback::Error
                    if !matches!(
                        self.rw_split,
                        ReadWriteSplit::IncludePrimary | ReadWriteSplit::IncludePrimaryIfReplicaLag
                    ) =>
                {
                    return Err(Error::NoReplicaAtLsn);
                }
                LsnFallback::Error => {
                    // let the other logic decide
                }
            }
        }

        Ok(())
    }

    /// Choose the read candidates for a request, before ban checks and strategy ordering.
    async fn select(&self, request: &LbRequest<'_>) -> Result<LbRequestState<'_>, Error> {
        let candidates: Targets = self
            .targets
            .iter()
            .filter(|target| !target.pool.config().resharding_only) // Don't let reads on resharding-only replicas.
            .collect();

        let mut state = LbRequestState {
            candidates,
            ..Default::default()
        };

        self.select_by_label(request, &mut state)?;
        self.select_by_lsn(request, &mut state).await?;
        self.select_by_transaction_marker(request, &mut state);

        let primary_reads = primary_reads(self.rw_split, request.read_only, &state);

        if !primary_reads {
            state
                .candidates
                .retain(|target| target.role() == Role::Replica);
        }

        if state.candidates.is_empty() {
            return Err(Error::AllReplicasDown);
        }

        Ok(state)
    }

    /// Wait until a replica in `candidates` reaches `lsn`, or the `lsn_wait` timeout passes.
    ///
    /// Returns [`Error::Offline`] if the load balancer shuts down, so the caller can reload its cluster.
    async fn wait_lsn(&self, candidates: &[&Target], lsn: u64) -> Result<(), Error> {
        let mut reached: FuturesUnordered<_> = candidates
            .iter()
            .filter(|target| target.role() == Role::Replica && !target.pool.lsn_stats().aurora)
            .map(|target| {
                let mut receiver = target.pool.subscribe_lsn();
                async move {
                    let _ = receiver.wait_for(|replica_lsn| *replica_lsn >= lsn).await;
                }
            })
            .collect();

        tokio::select! {
            _ = safe_timeout(self.config.lsn_wait.timeout(), reached.next()) => Ok(()),
            _ = self.maintenance.cancelled() => Err(Error::Offline),
        }
    }

    /// Check out a read connection using the configured load balancing strategy.
    async fn get_internal(&self, request: &LbRequest<'_>) -> Result<Guard, Error> {
        use LoadBalancingStrategy::*;

        let state = self.select(request).await?;
        let candidates = &state.candidates;

        // Let requests with a matched label use banned targets when no unbanned replica remains.
        let ignore_ban = state.label_matched && !has_unbanned_replica(candidates);

        // Exclude banned targets from balancing unless they are needed as a fallback.
        let mut healthy: Targets = candidates
            .iter()
            .copied()
            .filter(|target| !target.ban.banned() || ignore_ban)
            .collect();

        if !healthy.is_empty() {
            match self.lb_strategy {
                Random => healthy.shuffle(&mut rand::rng()),
                RoundRobin => {
                    let first = self.round_robin.fetch_add(1, Ordering::Relaxed) % healthy.len();
                    healthy.rotate_left(first);
                }
                LeastActiveConnections => {
                    healthy.sort_by_cached_key(|target| target.pool.lock().checked_out());
                }
                WeightedRoundRobin => {
                    let total_weight: i64 = healthy
                        .iter()
                        .map(|target| target.pool.config().lb_weight as i64)
                        .sum();

                    if total_weight > 0 {
                        for target in &healthy {
                            target.current_weight.fetch_add(
                                target.pool.config().lb_weight as i64,
                                Ordering::Relaxed,
                            );
                        }

                        let max_idx = healthy
                            .iter()
                            .enumerate()
                            .max_by_key(|(_, t)| t.current_weight.load(Ordering::Relaxed))
                            .map(|(idx, _)| idx)
                            .unwrap_or_default();

                        healthy[max_idx]
                            .current_weight
                            .fetch_sub(total_weight, Ordering::Relaxed);

                        healthy.swap(0, max_idx);
                    }
                }
            }
        }

        // Only ban a candidate pool if there are other healthy alternates.
        let bannable = healthy.len() > 1;

        for target in &healthy {
            // we still check banned state since the candidate
            // could be banned in the middle of `get` awaiting
            if target.ban.banned() && !ignore_ban {
                continue;
            }
            match target.pool.get(request).await {
                Ok(conn) => return Ok(conn),
                Err(Error::Offline) => {
                    // We never mark one pool as offline and leave it in the load balancer.
                    // All pools are replaced at the same time.
                    return Err(Error::Offline);
                }
                Err(err) => {
                    if bannable {
                        target.ban.ban(err, target.pool.config().ban_timeout);
                    }
                }
            }
        }

        candidates
            .iter()
            .for_each(|target| target.ban.unban(true, UnbanReason::AllTargetsBanned));

        // If all targets are banned (manually), this should still
        // check that all pools are indeed offline and return the correct
        // error the cluster connection manager can re-load its cluster reference.
        if candidates.iter().all(|target| target.pool.offline()) {
            return Err(Error::Offline);
        }

        Err(Error::AllReplicasDown)
    }

    /// Shutdown replica pools.
    ///
    /// N.B. The primary pool is managed by `super::Shard`.
    pub(crate) fn shutdown(&self) {
        for target in &self.targets {
            target.pool.shutdown();
        }

        self.maintenance.cancel();
    }

    fn require_healthcheck_for_new_targets(&self, old_targets: &[Target]) {
        for target in &self.targets {
            let old_target = old_targets
                .iter()
                .find(|t| t.pool.has_compatible_address_with(&target.pool));

            match old_target {
                // Still waiting for its first health check, keep it banned.
                Some(old) if old.ban.error() == Some(Error::InitialHealthCheck) => {
                    target.ban.ban(Error::InitialHealthCheck, Duration::ZERO);
                    target.health().toggle(old.health().healthy());
                }

                // Existing target that is already serving traffic. Banning it
                // would dump the idle connections we just moved over.
                Some(_) => (),

                None if target.pool.config().require_healthcheck_on_discovery => {
                    target.ban.ban(Error::InitialHealthCheck, Duration::ZERO);
                    target.health().toggle(false);
                }

                None => (),
            }
        }
    }
}
