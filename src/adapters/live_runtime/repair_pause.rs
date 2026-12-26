//! Repairs overtaken by a log of their own pool read again while no new block is delivered.

use super::super::PoolInstanceId;
use super::*;
use evm_fork_cache::PreparedAccountPatch;

/// Pools whose repair needs a fixed block, and the pause they share.
#[derive(Default)]
pub(super) struct AmmRepairPause {
    waiting: BTreeSet<PoolInstanceId>,
    running: Option<AmmRunningPause>,
    /// The point at which no waiting repair could start; the next pause waits for another one.
    blocked_at: Option<AmmStatePoint>,
    /// Whether the last pause was for repairs, so that loaded pools get their turn.
    ran_last: bool,
}

struct AmmRunningPause {
    until: Instant,
    work: BTreeSet<RuntimeWorkId>,
}

impl AmmRepairPause {
    pub(super) fn is_running(&self) -> bool {
        self.running.is_some()
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.running.as_ref().map(|pause| pause.until)
    }

    /// Whether the repair of `pool` must not start before the next pause.
    pub(super) fn holds_back(&self, pool: &PoolInstanceId) -> bool {
        !self.is_running() && self.waiting.contains(pool)
    }

    pub(super) fn forget(&mut self, pool: &PoolInstanceId) {
        self.waiting.remove(pool);
    }

    /// Let the running pause last until `work` has ended, if `pool` waited for it.
    pub(super) fn include(&mut self, pool: &PoolInstanceId, work: &RuntimeWorkId) {
        if let Some(pause) = &mut self.running
            && self.waiting.remove(pool)
        {
            pause.work.insert(work.clone());
        }
    }

    pub(super) fn yield_turn(&mut self) {
        self.ran_last = false;
    }
}

impl AmmScheduledFollowUpWork {
    pub(super) fn repair_action(&self) -> RepairAction {
        match &self.task {
            AmmFollowUpTask::Refresh { policy, .. } => RepairAction::ColdStart {
                pool: self.pool.key().clone(),
                policy: *policy,
            },
            AmmFollowUpTask::SlotPatch { slots } => RepairAction::VerifySlots(slots.clone()),
        }
    }
}

impl AmmRuntimeActor {
    /// Reads running for `pools`, or for every pool, no longer describe the current block.
    pub(super) fn supersede_reads(&mut self, pools: Option<&BTreeSet<PoolInstanceId>>) {
        for scheduled in self.scheduled_followups.values_mut() {
            scheduled.superseded |= pools.is_none_or(|pools| pools.contains(&scheduled.pool));
        }
    }

    /// Without a log of its own pool, state read at `baseline` still holds at the current block.
    pub(super) fn require_current_read(
        &self,
        scheduled: &AmmScheduledFollowUpWork,
        baseline: AmmStatePoint,
    ) -> Result<(), AmmRuntimeCommandError> {
        if baseline != self.point && scheduled.superseded {
            return Err(self.stale_baseline(baseline));
        }
        Ok(())
    }

    /// The part of `storage`, read for `pool` at `baseline`, that no finished pool holds newer.
    pub(super) fn current_storage(
        &self,
        pool: &PoolInstanceId,
        baseline: AmmStatePoint,
        mut storage: Vec<AmmPreparedStorage>,
    ) -> Vec<AmmPreparedStorage> {
        if baseline != self.point {
            storage.retain(|entry| {
                self.held_value(pool, entry)
                    .is_none_or(|held| !held.finished)
            });
        }
        storage
    }

    pub(super) fn current_refresh_accounts(
        &self,
        pool: &PoolInstanceId,
        baseline: AmmStatePoint,
        accounts: Option<PreparedAccountPatch>,
    ) -> Option<PreparedAccountPatch> {
        if baseline == self.point {
            return accounts;
        }
        self.current_accounts(pool, accounts.as_ref())
    }

    /// Read `pool` again during the next pause; without a subscriber nothing can be paused.
    pub(super) fn repair_in_pause(&mut self, pool: &PoolInstanceId) {
        if self.subscriber.is_some() {
            self.repair_pause.waiting.insert(pool.clone());
        }
    }

    pub(super) fn repair_pause_is_due(&self) -> bool {
        let pause = &self.repair_pause;
        self.trusted
            && !pause.is_running()
            && !pause.waiting.is_empty()
            && pause.blocked_at != Some(self.point)
            && !(pause.ran_last && self.adoption_is_due())
    }

    /// Stop delivery at the newest block and start every waiting repair there.
    pub(super) async fn begin_repair_pause(&mut self) {
        let Some(subscriber) = self.subscriber.clone() else {
            return;
        };
        let held = self
            .await_subscriber_fence(async move { subscriber.hold().await })
            .await;
        let Ok(until) = held else {
            self.repair_pause.blocked_at = Some(self.point);
            return;
        };

        self.repair_pause.running = Some(AmmRunningPause {
            until,
            work: BTreeSet::new(),
        });
        self.repair_pause.ran_last = true;
        self.drain_followup_intents();
        if let Some(pause) = &self.repair_pause.running
            && pause.work.is_empty()
        {
            self.repair_pause.blocked_at = Some(self.point);
        }
    }

    /// Resume delivery once every repair of the pause has ended.
    pub(super) async fn finish_repair_pause(&mut self) {
        let Some(pause) = &self.repair_pause.running else {
            return;
        };
        let open = |work| self.scheduled_followups.contains_key(work);
        if !pause.work.iter().any(open) {
            self.end_repair_pause().await;
        }
    }

    /// Resume delivery; repairs still reading go on like a first attempt.
    pub(super) async fn end_repair_pause(&mut self) {
        self.repair_pause.running = None;
        if let Some(subscriber) = &self.subscriber
            && subscriber.release().await.is_err()
        {
            self.detach_subscriber();
        }
    }
}
