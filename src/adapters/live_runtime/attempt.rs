//! Scheduled attempts that ended without a commit: which are tried again, and how.

use super::super::cold_start::PreparedColdStartError;
use super::repair_supersession::superseded_points;
use super::*;
use evm_fork_cache::cold_start::StorageRoundFetchError;

const MAX_TRANSIENT_COLD_START_RETRIES: u32 = 5;

/// Why a scheduled attempt ended without a commit.
#[derive(Debug)]
pub(crate) enum AmmAttemptError {
    /// The runtime rejected the attempt.
    Runtime(AmmRuntimeCommandError),
    /// The provider did not deliver; the same attempt can succeed later.
    Transient(String),
    /// Another attempt would end the same way.
    Final(String),
}

impl fmt::Display for AmmAttemptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runtime(error) => error.fmt(f),
            Self::Transient(message) | Self::Final(message) => message.fmt(f),
        }
    }
}

impl From<AmmRuntimeCommandError> for AmmAttemptError {
    fn from(error: AmmRuntimeCommandError) -> Self {
        Self::Runtime(error)
    }
}

impl From<StorageRoundFetchError> for AmmAttemptError {
    fn from(error: StorageRoundFetchError) -> Self {
        Self::Transient(error.to_string())
    }
}

impl From<PreparedColdStartError> for AmmAttemptError {
    fn from(error: PreparedColdStartError) -> Self {
        if error.is_transient() {
            Self::Transient(error.to_string())
        } else {
            Self::Final(error.to_string())
        }
    }
}

impl AmmAttemptError {
    /// The discarded and the current point when only the canonical chain moved.
    pub(super) fn superseded(&self, chain_id: u64) -> Option<(AmmStatePoint, AmmStatePoint)> {
        match self {
            Self::Runtime(error) => superseded_points(error, chain_id),
            Self::Transient(_) | Self::Final(_) => None,
        }
    }

    pub(super) fn is_transient(&self) -> bool {
        match self {
            Self::Runtime(error) => matches!(
                error,
                AmmRuntimeCommandError::Subscriber(_)
                    | AmmRuntimeCommandError::Read(_)
                    | AmmRuntimeCommandError::CanonicalBacklog
                    | AmmRuntimeCommandError::MissingPreparedState { .. }
            ),
            Self::Transient(_) => true,
            Self::Final(_) => false,
        }
    }
}

impl AmmRuntimeActor {
    /// End one attempt to load a new pool: queue the same generation again, or give up for good.
    pub(super) fn fail_scheduled_pool(
        &mut self,
        work: &RuntimeWorkId,
        error: AmmAttemptError,
    ) -> Result<(), AmmRuntimeCommandError> {
        let mut scheduled = self
            .scheduled_work
            .get(work)
            .cloned()
            .ok_or_else(|| AmmRuntimeCommandError::StaleWork(work.clone()))?;
        let pool = scheduled.reservation.instance().clone();
        let from = self
            .pending_lifecycles
            .get(&pool)
            .copied()
            .unwrap_or(PoolRuntimeState::Queued);
        let outcome = match error.superseded(self.point.chain_id()) {
            Some((target, observed)) => AmmRuntimeEventKind::WorkSuperseded {
                work: work.clone(),
                target,
                observed,
            },
            None => AmmRuntimeEventKind::WorkFailed {
                work: work.clone(),
                message: error.to_string(),
            },
        };
        let superseded = matches!(outcome, AmmRuntimeEventKind::WorkSuperseded { .. });
        let retry = superseded
            || error.is_transient() && scheduled.retries < MAX_TRANSIENT_COLD_START_RETRIES;
        if !superseded {
            scheduled.retries += 1;
        }

        self.next_event_sequence(3)?;
        let requeued = if retry {
            self.resubmit_pool(&scheduled)?
        } else {
            None
        };
        if scheduled.queued {
            self.adjust_queue_depth(scheduled.class, -1);
        }
        self.scheduled_work.remove(work);
        self.active_work.remove(work);

        let to = if requeued.is_some() {
            PoolRuntimeState::Queued
        } else {
            PoolRuntimeState::Failed
        };
        self.pending_lifecycles.insert(pool.clone(), to);
        let mut events = vec![
            AmmRuntimeEventKind::PoolLifecycleTransition {
                pool: pool.clone(),
                from,
                to,
            },
            outcome,
        ];
        if let Some(next) = requeued {
            events.push(AmmRuntimeEventKind::WorkQueued {
                work: next.clone(),
                class: scheduled.class,
                kind: AmmWorkKind::ColdStart,
            });
            self.adjust_queue_depth(scheduled.class, 1);
            self.pending_pool_work
                .insert(pool.key().clone(), next.clone());
            self.active_work.insert(
                next.clone(),
                AmmWorkProgress::new(AmmWorkKind::ColdStart, 0, None)
                    .expect("zero with an unknown total is valid progress"),
            );
            scheduled.queued = true;
            self.scheduled_work.insert(next, scheduled);
        } else {
            self.engine.cancel_pool_reservation(&scheduled.reservation);
            self.pending_pool_work.remove(pool.key());
        }
        self.publish_runtime_events(events)
    }

    /// The new attempt for `scheduled`, or `None` when the worker is gone.
    fn resubmit_pool(
        &mut self,
        scheduled: &AmmScheduledPoolWork,
    ) -> Result<Option<RuntimeWorkId>, AmmRuntimeCommandError> {
        let Some(worker) = &self.cold_start_worker else {
            return Ok(None);
        };
        let pool = scheduled.reservation.instance().clone();
        let next_work_id = self.next_work_id.checked_next()?;
        let work = RuntimeWorkId::new(RuntimeOwnerId::Pool(pool.clone()), self.next_work_id);
        let submitted = worker.resubmit(AmmColdStartJob {
            work: work.clone(),
            pool,
            registration: scheduled.registration.clone(),
            policy: scheduled.policy,
            class: scheduled.class,
            target: AmmColdStartTarget::PendingRegistration,
        });
        if submitted.is_err() {
            return Ok(None);
        }

        self.next_work_id = next_work_id;
        Ok(Some(work))
    }

    /// Drop what ended attempts of `keys` left in the status, so each pool is reported once.
    pub(super) fn forget_ended_attempts(&mut self, keys: &BTreeSet<PoolKey>) {
        self.engine.forget_removed_pools(keys);
        let mut ended = Vec::new();
        self.pending_lifecycles.retain(|pool, _| {
            let forget = keys.contains(pool.key());
            if forget {
                ended.push(RuntimeOwnerId::Pool(pool.clone()));
            }
            !forget
        });
        for owner in &ended {
            self.resolve_failure(owner);
        }
    }
}
