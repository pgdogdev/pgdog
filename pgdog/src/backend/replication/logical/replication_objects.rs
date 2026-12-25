use futures::future::{join_all, try_join_all};
use std::{collections::HashMap, time::Duration};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::Error;
use super::publisher::{Permanent, ReplicationSlot};
use super::subscriber::replication_origin::{Origins, ReplicationOrigin};
use crate::backend::Cluster;
use crate::backend::Error as BackendError;
use crate::backend::pool::LbRequest;
use crate::config::config;
use crate::tasks;
use crate::util::safe_timeout;

/// Shard -> Replication slot mapping.
pub(super) type Slots = HashMap<usize, ReplicationSlot<Permanent>>;

/// The slots and origins of one replication direction. The constructors only
/// build the handles: they create nothing in Postgres.
#[derive(Debug, Default, Clone)]
pub(crate) struct ReplicationObjects {
    pub(super) slots: Slots,
    pub(super) origins: Origins,
}

impl ReplicationObjects {
    /// A slot on every shard of `slots_on`, and its origins on every shard of `origins_on`.
    pub(super) async fn new(
        slots_on: &Cluster,
        origins_on: &Cluster,
        publication: &str,
        slot_name: &str,
    ) -> Result<Self, Error> {
        let Self { slots, .. } = Self::with_slots(slots_on, publication, slot_name).await?;
        let origins = ReplicationOrigin::for_slots(origins_on, &slots).await?;
        Ok(Self { slots, origins })
    }

    /// A slot on every shard of `slots_on`, without origins.
    pub(super) async fn with_slots(
        slots_on: &Cluster,
        publication: &str,
        slot_name: &str,
    ) -> Result<Self, Error> {
        let mut slots = Slots::new();
        for (number, shard) in slots_on.shards().iter().enumerate() {
            let addr = shard.primary(&LbRequest::default()).await?.addr().clone();
            let slot = ReplicationSlot::new_permanent(
                publication,
                &addr,
                Some(slot_name.to_owned()),
                number,
            );
            slots.insert(number, slot);
        }
        Ok(Self {
            slots,
            origins: Origins::default(),
        })
    }

    /// Create the slots, then the origins. On an error, some of them can exist.
    pub(crate) async fn create(&self, cancel: &CancellationToken) -> Result<(), Error> {
        if cancel.is_cancelled() {
            return Err(Error::ReplicationAborted);
        }

        let create_slots = self.slots.values().map(|slot| slot.reuse_or_create());
        try_join_all(create_slots).await?;

        let origins = self.origins.values().flatten();
        let create_origins = origins.map(ReplicationOrigin::recreate);
        try_join_all(create_origins).await?;

        Ok(())
    }

    /// Fail when a slot or an origin is missing, or when a slot lost its WAL.
    pub(super) async fn verify_exists(&self) -> Result<(), Error> {
        let slots = self.slots.values().map(|slot| slot.verify_exists());
        let origins = self.origins.values().flatten();
        let origins = origins.map(ReplicationOrigin::verify_exists);
        futures::try_join!(try_join_all(slots), try_join_all(origins))?;

        Ok(())
    }

    /// Leave out the slots that do not exist. A slot that lost its WAL still exists.
    pub(super) async fn existing(self) -> Result<Self, Error> {
        let mut slots = Slots::new();
        for (number, slot) in self.slots {
            match slot.verify_exists().await {
                Ok(()) | Err(Error::ReplicationSlotWalLost(_)) => {
                    slots.insert(number, slot);
                }
                Err(Error::MissingReplicationSlot(_)) => (),
                Err(err) => return Err(err),
            }
        }
        Ok(Self {
            slots,
            origins: self.origins,
        })
    }

    /// Leave out the slots that existed before this run.
    pub(super) fn owned(mut self) -> Self {
        self.slots.retain(|_, slot| !slot.existing());
        self
    }

    /// Leave out every slot.
    pub(super) fn without_slots(mut self) -> Self {
        self.slots.clear();
        self
    }

    /// Drop the slots and origins. A slot is dropped only when no clone of it is left.
    pub(crate) async fn remove(self) -> Result<(), Error> {
        let slots = remove_slots(self.slots);
        let origins = remove_origins(self.origins);
        slots.await?.and(origins.await?)
    }
}

fn remove_slots(slots: Slots) -> JoinHandle<Result<(), Error>> {
    tasks::spawn("replication slot cleanup", async move {
        let timeout =
            Duration::from_millis(config().config.resharding.replication_slot_drop_timeout);
        let removals = slots.into_values().map(|slot| async move {
            let slot_name = slot.name().to_owned();
            match safe_timeout(timeout, slot.drop_slot()).await {
                Ok(Err(Error::Backend(BackendError::ExecutionError(error))))
                    if error.code == "42704" =>
                {
                    warn!("replication slot \"{slot_name}\" was already gone");
                    Ok(())
                }
                Ok(result) => result,
                Err(_) => Err(Error::SlotDropTimeout(slot_name)),
            }
        });

        let result: Result<Vec<_>, _> = join_all(removals).await.into_iter().collect();
        if let Err(err) = &result {
            warn!("failed to drop replication slots: {err}");
        }

        result.map(|_| ())
    })
}

fn remove_origins(origins: Origins) -> JoinHandle<Result<(), Error>> {
    tasks::spawn("replication origin cleanup", async move {
        let removals = origins
            .into_values()
            .flatten()
            .map(|origin| async move { origin.drop_origin().await });

        let result: Result<Vec<_>, _> = join_all(removals).await.into_iter().collect();
        if let Err(err) = &result {
            warn!("failed to drop replication origins: {err}");
        }

        result.map(|_| ())
    })
}
