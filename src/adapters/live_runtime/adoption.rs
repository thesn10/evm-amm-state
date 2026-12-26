//! Loaded pools join the registry: at once without a subscriber, else in packages during one pause.

use super::super::ownership::StateSlot;
use super::super::subscriber_driver::{AmmLoadedOwner, SubscriberTransaction};
use super::super::{
    AmmPendingRepair, AmmPoolReactiveHandler, ColdStartPolicy, PoolInstanceId, PoolStatus,
};
use super::adoption_queue::AmmAdoptionFailure;
use super::*;
use evm_fork_cache::PreparedAccountPatch;
use evm_fork_cache::cache::CodeSeedState;
use evm_fork_cache::reactive::DeliveryAudience;

/// One pool whose state was read completely at block `loaded`.
pub(super) struct AmmLoadedPool {
    work: RuntimeWorkId,
    instance: PoolInstanceId,
    registration: PoolRegistration,
    loaded: AmmStatePoint,
    storage: Vec<AmmPreparedStorage>,
    accounts: Option<PreparedAccountPatch>,
    deferred: Vec<DeferredWork>,
    /// Failed attempts to join alone.
    pub(super) errors: u32,
    pub(super) not_before: Option<tokio::time::Instant>,
}

impl AmmLoadedPool {
    /// A pool without read state, for the queue tests.
    #[cfg(test)]
    pub(super) fn new(
        work: RuntimeWorkId,
        instance: PoolInstanceId,
        registration: PoolRegistration,
        loaded: AmmStatePoint,
    ) -> Self {
        Self {
            work,
            instance,
            registration,
            loaded,
            storage: Vec::new(),
            accounts: None,
            deferred: Vec::new(),
            errors: 0,
            not_before: None,
        }
    }

    fn handler(&self) -> HandlerId {
        AmmPoolReactiveHandler::handler_id(&self.instance)
    }
}

/// The storage a package leaves in the cache before its missed logs are applied.
struct AmmPackageStorage {
    installed: Vec<AmmPreparedStorage>,
    /// Slots of active pools; their value is newer than what the package read.
    kept: Vec<AmmPreparedStorage>,
    /// Pools with slots from another block than their own that their logs or a repair still change.
    mixed: BTreeSet<PoolKey>,
}

/// The value of a slot that belongs to active pools.
pub(super) struct AmmHeldValue {
    value: U256,
    /// Whether one of them is usable; otherwise a repair may still replace the value.
    pub(super) finished: bool,
}

/// A subscriber paused until its transaction is committed or aborted.
type AmmSubscriberPause = (AmmSubscriberControl, SubscriberTransaction);

impl AmmRuntimeActor {
    /// Take over one completely loaded pool.
    pub(super) async fn commit_scheduled_pool(
        &mut self,
        prepared: AmmPreparedPoolState,
    ) -> Result<(), AmmRuntimeCommandError> {
        if self.subscriber.is_none() {
            self.drain_ready_canonical().await;
        }
        let (registration, loaded, storage, accounts, deferred, schedule) = prepared.into_parts();
        let (work, instance) = schedule.ok_or_else(|| {
            AmmRuntimeCommandError::ColdStartWorker(
                "scheduled prepared state has no generation proof".to_owned(),
            )
        })?;
        let pool = AmmLoadedPool {
            work: work.clone(),
            instance: instance.clone(),
            registration,
            loaded,
            storage,
            accounts,
            deferred,
            errors: 0,
            not_before: None,
        };
        self.loaded_pool_plan(&pool)?;
        self.validate_loaded_pool(&pool)?;
        if self
            .active_work
            .get(&work)
            .is_some_and(|progress| progress.completed() == 0)
        {
            self.report_scheduled_round(&work, 0, None)?;
        }

        if self.subscriber.is_none() {
            return self.adopt(&[pool]).await;
        }
        self.pending_lifecycles
            .insert(instance.clone(), PoolRuntimeState::CatchingUp);
        self.adoption.push(pool);
        self.publish_runtime_events(vec![AmmRuntimeEventKind::PoolLifecycleTransition {
            pool: instance,
            from: PoolRuntimeState::Hydrating,
            to: PoolRuntimeState::CatchingUp,
        }])
    }

    pub(super) fn adoption_is_due(&self) -> bool {
        self.trusted && !self.repair_pause.is_running() && self.adoption.is_due(self.point)
    }

    /// Let the waiting pools join in one pause; pools that cannot are tried again or given up.
    pub(super) async fn adopt_loaded_pools(&mut self) {
        self.engine.discard_preconfirmation(&mut self.cache);
        self.preconfirmations.send_replace(None);

        let package: Vec<_> = self
            .adoption
            .take()
            .into_iter()
            .filter_map(|pool| match self.loaded_pool_plan(&pool) {
                Ok(_) => Some(pool),
                // Cancelled work has reported its end already.
                Err(error) => {
                    drop(self.fail_scheduled_pool(&pool.work, error.into()));
                    None
                }
            })
            .collect();
        if package.is_empty() {
            return;
        }

        let point = self.point;
        match self.adopt(&package).await {
            Ok(()) => self.adoption.succeeded(),
            Err(error) => self.retry_package(package, error, point),
        }
    }

    /// Report why `package` did not join, and queue it again or give its pool up.
    fn retry_package(
        &mut self,
        package: Vec<AmmLoadedPool>,
        error: AmmRuntimeCommandError,
        point: AmmStatePoint,
    ) {
        let class = match &error {
            AmmRuntimeCommandError::Read(read) => Some(read.class),
            _ => None,
        };
        let message = error.to_string();
        let error = AmmAttemptError::from(error);
        let superseded = error.superseded(self.point.chain_id()).is_some();
        let failure = match class {
            Some(class) => AmmAdoptionFailure::Read(class),
            None if superseded || error.is_transient() => AmmAdoptionFailure::Passing,
            None => AmmAdoptionFailure::Lasting,
        };
        if !superseded {
            let pools = package.len();
            let _ = self.publish_runtime_events(vec![AmmRuntimeEventKind::DeliveryFailed {
                class,
                message: message.clone(),
                pools,
            }]);
        }

        if let Some(pool) = self.adoption.failed(package, failure, point) {
            let _ = self.fail_scheduled_pool(&pool.work, AmmAttemptError::Final(message));
        }
    }

    /// The subscription `pool` needs, if its request is still wanted.
    fn loaded_pool_plan(
        &self,
        pool: &AmmLoadedPool,
    ) -> Result<AmmSubscriberOwnerPlan, AmmRuntimeCommandError> {
        let stale = || AmmRuntimeCommandError::StaleWork(pool.work.clone());
        let scheduled = self.scheduled_work.get(&pool.work).ok_or_else(stale)?;
        let ownership = self.engine.ownership();
        if scheduled.reservation.instance() != &pool.instance
            || scheduled.registration.key != pool.registration.key
            || self.pending_pool_work.get(&pool.registration.key) != Some(&pool.work)
            || ownership.active_adapter(scheduled.adapter.key()) != Some(&scheduled.adapter)
            || (scheduled.discovery_owner.is_some() && scheduled.supporting_discovery.is_empty())
            || scheduled
                .supporting_discovery
                .iter()
                .any(|owner| ownership.active_discovery(owner.key()) != Some(owner))
        {
            return Err(stale());
        }
        if pool.registration.status != PoolStatus::Ready {
            return Err(AmmRuntimeCommandError::PoolNotReady(
                pool.registration.key.clone(),
            ));
        }
        Ok(self
            .engine
            .preview_reserved_pool_subscription(&scheduled.reservation, &pool.registration)?
            .into())
    }

    fn validate_loaded_pool(&self, pool: &AmmLoadedPool) -> Result<(), AmmRuntimeCommandError> {
        let deferred_slots = pool
            .deferred
            .iter()
            .filter_map(|work| match work {
                DeferredWork::VerifySlots(slots)
                | DeferredWork::Repair(RepairAction::VerifySlots(slots)) => Some(slots),
                _ => None,
            })
            .flatten()
            .copied()
            .collect();
        let registration = std::slice::from_ref(&pool.registration);
        self.validate_prepared_pool_state(registration, &pool.storage, true, &deferred_slots)?;
        self.validate_prepared_pool_accounts(registration, pool.accounts.as_ref(), true)
    }

    /// Install every pool of `package` at the current block, or none of them.
    async fn adopt(&mut self, package: &[AmmLoadedPool]) -> Result<(), AmmRuntimeCommandError> {
        self.require_trusted()?;
        let Some(subscriber) = self.subscriber.clone() else {
            if let Some(pool) = package.iter().find(|pool| pool.loaded != self.point) {
                return Err(self.stale_baseline(pool.loaded));
            }
            return self
                .install_package(
                    package.iter().collect(),
                    None,
                    ReactiveInputBatch::new(Vec::new()),
                    &BTreeSet::new(),
                )
                .await;
        };

        let owners = package
            .iter()
            .map(|pool| {
                self.loaded_pool_plan(pool)
                    .map(|plan| AmmLoadedOwner::new(plan, pool.loaded))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let control = subscriber.clone();
        let catch_up = self
            .await_subscriber_fence(async move { control.begin_catch_up(owners).await })
            .await?;

        let (replaced, current): (Vec<_>, Vec<_>) = package
            .iter()
            .partition(|pool| catch_up.replaced.contains(&pool.handler()));
        let expired = current
            .iter()
            .filter(|pool| catch_up.expired.contains(&pool.handler()))
            .map(|pool| pool.registration.key.clone())
            .collect();
        for pool in replaced {
            let _ = self.fail_scheduled_pool(&pool.work, self.stale_baseline(pool.loaded).into());
        }
        // Blocks processed before the pause may have ended a request or replaced the point.
        let checked = if catch_up.point == self.point {
            current
                .iter()
                .try_for_each(|pool| self.loaded_pool_plan(pool).map(drop))
        } else {
            Err(self.stale_baseline(catch_up.point))
        };
        if current.is_empty() || checked.is_err() {
            let _ = subscriber.abort(catch_up.transaction).await;
            return checked;
        }
        self.install_package(
            current,
            Some((subscriber, catch_up.transaction)),
            catch_up.logs,
            &expired,
        )
        .await
    }

    pub(super) fn stale_baseline(&self, actual: AmmStatePoint) -> AmmRuntimeCommandError {
        AmmRuntimeCommandError::StaleBaseline {
            expected: self.point,
            actual,
        }
    }

    /// Register `package`, bring it to the current block with `logs` and publish it.
    async fn install_package(
        &mut self,
        mut package: Vec<&AmmLoadedPool>,
        pause: Option<AmmSubscriberPause>,
        logs: ReactiveInputBatch<Ethereum>,
        expired: &BTreeSet<PoolKey>,
    ) -> Result<(), AmmRuntimeCommandError> {
        // The newest load of a slot shared inside the package is applied last.
        package.sort_by_key(|pool| pool.loaded.block_number());
        let reservations: Vec<_> = package
            .iter()
            .map(|pool| self.scheduled_work[&pool.work].reservation.clone())
            .collect();
        let added: Vec<_> = package.iter().map(|pool| pool.instance.clone()).collect();
        let accounts: Vec<_> = package
            .iter()
            .filter_map(|pool| self.current_accounts(&pool.instance, pool.accounts.as_ref()))
            .collect();
        let storage = self.package_storage(&package, &logs);
        let preflight = match self.validate_accounts(&accounts) {
            Ok(()) => self.reserve_critical().await,
            Err(error) => Err(error),
        };
        let permit = match preflight {
            Ok(permit) => permit,
            Err(error) => {
                self.end_pause(pause).await;
                return Err(error);
            }
        };

        let had_logs = !logs.records().is_empty();
        let rollback = self.apply_prepared_storage(&storage.installed);
        let reload: BTreeSet<_> = expired.union(&storage.mixed).cloned().collect();
        let registered = self
            .register_package(&package, &reservations, &added, pause.is_some())
            .and_then(|live| {
                let reload: Vec<_> = reload.iter().cloned().collect();
                self.engine.require_pool_reload(&reload);
                let repairs = self.apply_missed_logs(logs)?;
                Ok((live, repairs))
            });
        let result = match registered {
            Ok((live, repairs)) => {
                self.apply_prepared_storage(&storage.kept);
                self.publish_added_pools(
                    &added,
                    live,
                    &accounts,
                    pause
                        .as_ref()
                        .map(|(control, transaction)| (control, *transaction)),
                    permit,
                )
                .await
                .map(|_| repairs)
                .map_err(|error| (error, had_logs))
            }
            // A rejected batch is rolled back whole; a reported one stays applied
            Err(error) => {
                let applied = matches!(error, AmmRuntimeCommandError::UntrustedBatch(_));
                Err((error, applied))
            }
        };
        let repairs = match result {
            Ok(repairs) => repairs,
            Err((error, applied)) => {
                self.restore_prepared_storage(&rollback);
                // The journal keeps the logs it has seen, so they cannot be applied a second time.
                if applied || !self.engine.reopen_pool_reservations(&reservations) {
                    self.mark_untrusted();
                }
                self.end_pause(pause).await;
                return Err(error);
            }
        };

        for pool in package {
            self.finish_adoption(pool)?;
        }
        let mut unrepaired = self.degraded_pools(&added);
        for repair in repairs {
            unrepaired.remove(repair.pool());
            self.retain_followup_intent(
                repair.pool().clone(),
                AmmPendingFollowUpIntent::Repair(repair.action().clone()),
            );
        }
        for instance in added {
            if reload.contains(instance.key()) || unrepaired.contains(&instance) {
                self.retain_followup_intent(
                    instance.clone(),
                    AmmPendingFollowUpIntent::Repair(RepairAction::ColdStart {
                        pool: instance.key().clone(),
                        policy: ColdStartPolicy::Eager,
                    }),
                );
            }
        }
        self.drain_followup_intents();
        Ok(())
    }

    fn degraded_pools(&self, pools: &[PoolInstanceId]) -> BTreeSet<PoolInstanceId> {
        pools
            .iter()
            .filter(|pool| self.pool_status(pool.key()) == Some(PoolStatus::Degraded))
            .cloned()
            .collect()
    }

    fn pool_status(&self, key: &PoolKey) -> Option<PoolStatus> {
        self.engine.registry().pool(key).map(|pool| pool.status)
    }

    async fn end_pause(&mut self, pause: Option<AmmSubscriberPause>) {
        if let Some((subscriber, transaction)) = pause
            && subscriber.abort(transaction).await.is_err()
        {
            self.detach_subscriber();
        }
    }

    /// Code and balances read for `pool`, except where another pool already verified the account.
    pub(super) fn current_accounts(
        &self,
        pool: &PoolInstanceId,
        accounts: Option<&PreparedAccountPatch>,
    ) -> Option<PreparedAccountPatch> {
        let accounts = accounts?;
        let values = accounts.values().iter().filter(|value| {
            let address = value.address();
            let verified = matches!(
                self.cache.code_seed_state(&address),
                Some(CodeSeedState::Verified { code_hash, .. })
                    if *code_hash == value.proof().code_hash
            );
            !verified
                || self
                    .engine
                    .ownership()
                    .pools_for_address(address)
                    .iter()
                    .all(|owner| owner == pool)
        });
        // Runtime code does not change with the block, and balances without a log stay as loaded.
        Some(PreparedAccountPatch::new(
            self.point.block_hash(),
            accounts.verified_at_block(),
            values.cloned(),
        ))
    }

    fn validate_accounts(
        &self,
        accounts: &[PreparedAccountPatch],
    ) -> Result<(), AmmRuntimeCommandError> {
        accounts.iter().try_for_each(|accounts| {
            self.cache
                .validate_prepared_account_patch(accounts)
                .map_err(|error| AmmRuntimeCommandError::ColdStartWorker(error.to_string()))
        })
    }

    /// Decide for every slot of `package`, sorted by block, whose value counts.
    fn package_storage(
        &self,
        package: &[&AmmLoadedPool],
        logs: &ReactiveInputBatch<Ethereum>,
    ) -> AmmPackageStorage {
        let mut installed = BTreeMap::new();
        let mut kept = BTreeMap::new();
        let mut unsettled = BTreeSet::new();
        for pool in package {
            for entry in &pool.storage {
                let identity = (entry.address(), entry.slot());
                match self.held_value(&pool.instance, entry) {
                    Some(held) if pool.loaded != self.point => {
                        kept.insert(identity, held.value);
                        if !held.finished {
                            unsettled.insert(pool.registration.key.clone());
                        }
                    }
                    _ => {
                        installed.insert(identity, (entry.value(), pool.loaded));
                    }
                }
            }
        }

        let updated: BTreeSet<_> = (0..logs.records().len())
            .filter_map(|index| match logs.record_audience(index) {
                Some(DeliveryAudience::Owners(owners)) => Some(owners),
                _ => None,
            })
            .flatten()
            .collect();
        let foreign = |pool: &AmmLoadedPool, entry: &AmmPreparedStorage| {
            installed
                .get(&(entry.address(), entry.slot()))
                .is_none_or(|(_, loaded)| *loaded != pool.loaded)
        };
        let unsafe_slots: BTreeSet<_> = package
            .iter()
            .filter(|pool| updated.contains(&pool.handler()))
            .flat_map(|pool| pool.storage.iter().filter(|entry| foreign(pool, entry)))
            .map(|entry| (entry.address(), entry.slot()))
            .collect();
        let mixed = package
            .iter()
            .filter(|pool| {
                pool.storage
                    .iter()
                    .any(|entry| unsafe_slots.contains(&(entry.address(), entry.slot())))
            })
            .map(|pool| pool.registration.key.clone())
            .chain(unsettled)
            .collect();

        AmmPackageStorage {
            installed: installed
                .into_iter()
                .map(|((address, slot), (value, _))| AmmPreparedStorage::new(address, slot, value))
                .collect(),
            kept: kept
                .into_iter()
                .map(|((address, slot), value)| AmmPreparedStorage::new(address, slot, value))
                .collect(),
            mixed,
        }
    }

    /// What active pools other than `pool` hold in the slot of `entry`.
    pub(super) fn held_value(
        &self,
        pool: &PoolInstanceId,
        entry: &AmmPreparedStorage,
    ) -> Option<AmmHeldValue> {
        let owners = self
            .engine
            .ownership()
            .pools_for_slot(StateSlot::new(entry.address(), entry.slot()));
        let mut others = owners.iter().filter(|owner| *owner != pool).peekable();
        others.peek()?;
        Some(AmmHeldValue {
            value: self
                .cache
                .cached_storage_value(entry.address(), entry.slot())?,
            finished: others.any(|owner| self.pool_status(owner.key()) == Some(PoolStatus::Ready)),
        })
    }

    /// Make the pools of `package` active; returns those that now receive live delivery.
    fn register_package(
        &mut self,
        package: &[&AmmLoadedPool],
        reservations: &[AmmPoolGenerationReservation],
        added: &[PoolInstanceId],
        subscribed: bool,
    ) -> Result<Vec<PoolInstanceId>, AmmRuntimeCommandError> {
        for (pool, reservation) in package.iter().zip(reservations) {
            self.engine
                .commit_pool_reservation(reservation, pool.registration.clone())?;
        }
        if !subscribed {
            return Ok(Vec::new());
        }
        Ok(self.engine.acknowledge_live_delivery(added)?)
    }

    fn apply_missed_logs(
        &mut self,
        logs: ReactiveInputBatch<Ethereum>,
    ) -> Result<Vec<AmmPendingRepair>, AmmRuntimeCommandError> {
        if logs.records().is_empty() {
            return Ok(Vec::new());
        }
        let report = self
            .engine
            .ingest_batch_deferred_repairs(&mut self.cache, logs, &[])?;
        if let Some(message) = report.reactive.reports.iter().find_map(|report| {
            if let ReactiveReport::Error(error) = report.as_ref() {
                Some(error.message.clone())
            } else {
                None
            }
        }) {
            return Err(AmmRuntimeCommandError::UntrustedBatch(message));
        }
        Ok(report.pending_repairs().to_vec())
    }

    /// Close the request of an installed pool.
    fn finish_adoption(&mut self, pool: &AmmLoadedPool) -> Result<(), AmmRuntimeCommandError> {
        let Some(scheduled) = self.scheduled_work.remove(&pool.work) else {
            return Err(AmmRuntimeCommandError::StaleWork(pool.work.clone()));
        };
        let instance = scheduled.reservation.instance().clone();
        self.pending_pool_work.remove(instance.key());
        self.active_work.remove(&pool.work);
        self.registration_evidence
            .insert(instance.clone(), scheduled.evidence);
        if !scheduled.revalidations.is_empty() {
            self.registration_revalidation
                .insert(instance.clone(), scheduled.revalidations);
        }
        self.publish_runtime_events(vec![AmmRuntimeEventKind::WorkCompleted {
            work: pool.work.clone(),
        }])?;
        if !pool.deferred.is_empty() {
            self.retain_followup_intent(
                instance,
                AmmPendingFollowUpIntent::Deferred(pool.deferred.clone()),
            );
        }
        Ok(())
    }
}
