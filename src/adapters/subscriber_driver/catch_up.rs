//! Owners whose state was read at an older block join at the current one, with the logs they missed.
use std::collections::BTreeSet;

use evm_fork_cache::reactive::{DeliveryAudience, DeliveryScope, ReactiveInputDelivery};
use futures::{FutureExt, StreamExt, TryStreamExt, stream};

use super::reconciliation::fetch_block_logs;
use super::*;

/// One owner and the block its state was read at.
pub(crate) struct AmmLoadedOwner {
    plan: AmmSubscriberOwnerPlan,
    loaded: AmmStatePoint,
}

impl AmmLoadedOwner {
    pub(crate) const fn new(plan: AmmSubscriberOwnerPlan, loaded: AmmStatePoint) -> Self {
        Self { plan, loaded }
    }

    fn expects(&self, log: &RpcLog) -> bool {
        self.plan
            .interests()
            .iter()
            .any(|interest| matches!(interest, ReactiveInterest::Logs(logs) if logs.matches(log)))
    }
}

/// Owners staged at `point`, with delivery paused until the transaction ends.
pub(crate) struct AmmSubscriberCatchUp {
    pub(crate) transaction: SubscriberTransaction,
    pub(crate) point: AmmStatePoint,
    /// Every staged owner's logs after its own block, through `point`.
    pub(crate) logs: ReactiveInputBatch<Ethereum>,
    /// Owners left out because their block is no longer canonical.
    pub(crate) replaced: BTreeSet<HandlerId>,
    /// Staged owners whose block is older than the retained history; their logs are missing.
    pub(crate) expired: BTreeSet<HandlerId>,
}

/// A pause that starts after every block already received.
pub(super) enum PauseRequest {
    CatchUp {
        owners: Vec<AmmLoadedOwner>,
        response: oneshot::Sender<Result<AmmSubscriberCatchUp, AmmSubscriberDriverError>>,
    },
    Hold {
        response: oneshot::Sender<Result<Instant, AmmSubscriberDriverError>>,
    },
}

/// Why and since when delivery is paused beyond a transaction.
#[derive(Default)]
pub(super) struct DeliveryHold {
    /// Transactions inside a held pause do not end it.
    held: bool,
    since: Option<Instant>,
}

impl AmmSubscriberControl {
    /// Pause delivery at the newest block, stage `owners` there and fetch the logs they missed.
    pub(crate) async fn begin_catch_up(
        &self,
        owners: Vec<AmmLoadedOwner>,
    ) -> Result<AmmSubscriberCatchUp, AmmSubscriberDriverError> {
        self.request(|response| {
            SubscriberControlCommand::Pause(PauseRequest::CatchUp { owners, response })
        })
        .await
    }

    /// Pause delivery at the newest block until [`Self::release`], at the latest by the
    /// returned time.
    pub(crate) async fn hold(&self) -> Result<Instant, AmmSubscriberDriverError> {
        self.request(|response| SubscriberControlCommand::Pause(PauseRequest::Hold { response }))
            .await
    }

    pub(crate) async fn release(&self) -> Result<(), AmmSubscriberDriverError> {
        self.request(|response| SubscriberControlCommand::Release { response })
            .await
    }
}

impl<P> AlloyAmmSubscriberDriver<P>
where
    P: Provider<Ethereum> + Clone + Send + Sync + 'static,
{
    /// Deliver every block already received, so that pauses never follow each other directly.
    pub(super) async fn deliver_waiting_blocks(&mut self) -> Result<(), AmmSubscriberDriverError> {
        while !self.paused && !self.stop_requested {
            let Some(batch) = self.subscriber.next_scoped_batch().now_or_never() else {
                break;
            };
            match batch? {
                Some(batch) => self.handle_batch(batch).await?,
                None => self.stop_requested = true,
            }
        }
        while !self.paused
            && !self.stop_requested
            && self.canonical_log_source != CanonicalLogSource::SubscriptionOnly
            && let Some((number, (header, _))) = self.pending_headers.pop_first()
        {
            let sealable = self.subscription_seal_reason(number, &header);
            self.deliver_through_sealed(header, Instant::now(), Duration::ZERO, sealable)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn grant_pause(&mut self, request: PauseRequest) {
        match request {
            PauseRequest::CatchUp { owners, response } => {
                let _ = response.send(self.begin_catch_up(owners).await);
            }
            PauseRequest::Hold { response } => {
                self.hold.held = true;
                self.pause();
                let limit = self.subscriber.config().canonical_head_request_timeout;
                if response.send(Ok(Instant::now() + limit)).is_err() {
                    self.release();
                }
            }
        }
    }

    pub(super) fn release(&mut self) {
        self.hold.held = false;
        if self.pending.is_none() {
            self.resume(self.runtime.latest_snapshot().point());
        }
    }

    pub(super) fn pause(&mut self) {
        self.paused = true;
        self.hold.since.get_or_insert_with(Instant::now);
        self.state.send_replace(AmmSubscriberDriverState::Paused);
    }

    /// End a transaction's pause at `point`, unless delivery is held beyond it.
    pub(super) fn resume(&mut self, point: AmmStatePoint) {
        if self.hold.held {
            return;
        }
        self.paused = false;
        if let Some(since) = self.hold.since.take() {
            let micros = u64::try_from(since.elapsed().as_micros()).unwrap_or(u64::MAX);
            AmmSubscriberDriverCounters::add(&self.stats.delivery_pauses, 1);
            AmmSubscriberDriverCounters::add(&self.stats.delivery_paused_micros, micros);
            self.stats
                .longest_delivery_pause_micros
                .fetch_max(micros, AtomicOrdering::Relaxed);
        }
        self.publish_running(point);
    }

    async fn begin_catch_up(
        &mut self,
        owners: Vec<AmmLoadedOwner>,
    ) -> Result<AmmSubscriberCatchUp, AmmSubscriberDriverError> {
        self.require_automatic_source_mutation_allowed()?;
        if self.pending.is_some() {
            return Err(AmmSubscriberDriverError::TransactionInProgress);
        }
        let point = self.runtime.latest_snapshot().point();
        let oldest = self.canonical_lineage.keys().next().copied();
        let (expired, retained): (Vec<_>, Vec<_>) = owners
            .into_iter()
            .partition(|owner| Some(owner.loaded.block_number()) < oldest);
        let (current, replaced): (Vec<_>, Vec<_>) = retained.into_iter().partition(|owner| {
            self.retains_block(owner.loaded.block_number(), owner.loaded.block_hash())
        });

        self.pause();
        let staged = self.stage(
            current.iter().chain(&expired).map(|owner| &owner.plan),
            SubscriberOwnerStart::PostBlock(state_point_block(point)),
        );
        let result = match staged {
            Ok(epochs) => {
                let limit = self.subscriber.config().canonical_head_request_timeout;
                let logs = tokio::time::timeout(limit, self.missed_logs(&epochs, &current, point))
                    .await
                    .unwrap_or_else(|_| {
                        let message = format!("catch-up did not finish within {limit:?}");
                        Err(AmmSubscriberDriverError::Provider(
                            AmmReadError::unanswered(message),
                        ))
                    });
                logs.map(|logs| (epochs.clone(), logs))
                    .inspect_err(|_| self.abort_staged(&epochs))
            }
            Err(error) => Err(error),
        };
        let (epochs, logs) = result.inspect_err(|_| {
            self.resume(point);
        })?;

        let transaction = self.allocate_transaction()?;
        self.pending = Some(PendingSubscriberTransaction::Add {
            id: transaction,
            epochs,
        });
        Ok(AmmSubscriberCatchUp {
            transaction,
            point,
            logs,
            replaced: owner_ids(replaced),
            expired: owner_ids(expired),
        })
    }

    /// Certify the staged owners at `point` and read what each missed since its own block.
    async fn missed_logs(
        &mut self,
        epochs: &[SubscriberOwnerEpoch],
        owners: &[AmmLoadedOwner],
        point: AmmStatePoint,
    ) -> Result<ReactiveInputBatch<Ethereum>, AmmSubscriberDriverError> {
        let block = state_point_block(point);
        let options = self.reconcile_options(block);
        self.subscriber
            .reconcile_interest_owners_with_options(epochs, block, options)
            .await?;

        let behind = |block: &BlockRef| {
            let number = block.number;
            owners
                .iter()
                .filter(move |owner| owner.loaded.block_number() < number)
        };
        let reads = self
            .canonical_lineage
            .values()
            .filter(|block| behind(block).next().is_some())
            .map(|block| {
                let interests: Vec<_> = behind(block)
                    .flat_map(|owner| owner.plan.interests())
                    .filter_map(|interest| match interest {
                        ReactiveInterest::Logs(logs) => Some(logs.provider_filter.clone()),
                        _ => None,
                    })
                    .collect();
                (*block, self.block_filters(&interests))
            })
            .collect::<Vec<_>>();
        let limit = self.read_limit();
        let provider = self.subscriber.provider().clone();
        let stats = Arc::clone(&self.stats);
        // Pinned to each block's hash: a lagging node fails instead of returning too few logs.
        let blocks: Vec<_> = stream::iter(reads)
            .map(|(block, filters)| {
                let (provider, stats) = (provider.clone(), Arc::clone(&stats));
                async move {
                    fetch_block_logs(&provider, &stats, &block, filters, limit)
                        .await
                        .map(|logs| (block, logs))
                }
            })
            .buffered(self.subscriber.config().max_reconcile_requests_in_flight)
            .try_collect()
            .await?;

        let mut deliveries = Vec::new();
        for (block, mut logs) in blocks {
            // Merged reads are wider than the interests
            logs.retain(|_, log| behind(&block).any(|owner| owner.expects(log)));
            #[cfg(feature = "uniswap-v3")]
            let logs = {
                let mut logs = logs;
                self.complete_staking_evidence(point.chain_id(), &block, &mut logs)
                    .await?;
                logs
            };
            deliveries.extend(logs.into_values().map(|log| {
                let (interested, others): (Vec<_>, Vec<_>) =
                    behind(&block).partition(|owner| owner.expects(&log));
                // Evidence for another log matches no interest of its own.
                let audience = if interested.is_empty() {
                    others
                } else {
                    interested
                };
                ReactiveInputDelivery::new(
                    fetched_log_record(point.chain_id(), block, log),
                    DeliveryAudience::Owners(
                        audience
                            .into_iter()
                            .map(|owner| owner.plan.owner().clone())
                            .collect(),
                    ),
                    DeliveryScope::OwnerCatchup,
                )
            }));
        }
        Ok(ReactiveInputBatch::from_deliveries(deliveries))
    }
}

fn owner_ids(owners: Vec<AmmLoadedOwner>) -> BTreeSet<HandlerId> {
    owners
        .into_iter()
        .map(|owner| owner.plan.owner().clone())
        .collect()
}
