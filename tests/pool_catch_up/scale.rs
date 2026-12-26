//! Many pools behind one contract, told apart only by an indexed id, as Uniswap V4 pools are.

use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};

use alloy_primitives::{Address, B256, Log, LogData, U256, keccak256};
use evm_amm_state::adapters::{
    AdapterColdStartPlanner, AdapterEvent, AdapterEventKind, AdapterEventResult, AmmAdapter,
    ColdStartOutcome, ColdStartPlan, ColdStartPolicy, ColdStartReport, ColdStartResults,
    ColdStartRunReport, ColdStartStep, CustomPoolKey, EventSource, PoolKey, PoolRegistration,
    PoolStateDependencies, PoolStatus, ProtocolId, StateSlot, StateUpdate, StateView,
    UnsupportedReason, UpdateQuality,
};

use evm_amm_state::adapters::CanonicalLogSource;
use serde_json::Value;

use super::*;

const PROTOCOL: &str = "indexed";
const CHANGED: B256 = B256::repeat_byte(0xc5);
const MANAGER: Address = Address::repeat_byte(0xfb);

pub struct IndexedAdapter;

/// Logs handed to a pool that names another id or another event.
static FOREIGN_DECODED: AtomicUsize = AtomicUsize::new(0);

fn id_of(pool: &PoolRegistration) -> B256 {
    match &pool.key {
        PoolKey::Custom(CustomPoolKey::Bytes32 { id, .. }) => *id,
        other => panic!("unexpected key {other:?}"),
    }
}

fn indexed_pool(index: u64) -> PoolRegistration {
    PoolRegistration::new(PoolKey::Custom(CustomPoolKey::Bytes32 {
        protocol: PROTOCOL,
        id: keccak256(index.to_be_bytes()),
    }))
}

impl AmmAdapter for IndexedAdapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::Custom(PROTOCOL)
    }

    fn event_sources(&self, pool: &PoolRegistration) -> Vec<EventSource> {
        vec![
            EventSource::indexed_bytes32(MANAGER, vec![CHANGED], 1).with_indexed_topics([
                vec![id_of(pool)],
                Vec::new(),
                Vec::new(),
            ]),
        ]
    }

    fn state_dependencies(&self, pool: &PoolRegistration) -> PoolStateDependencies {
        PoolStateDependencies::default()
            .with_associated_addresses([MANAGER])
            .with_slots([StateSlot::new(MANAGER, id_of(pool).into())])
    }

    fn cold_start_planner(
        &self,
        pool: &PoolRegistration,
        policy: ColdStartPolicy,
    ) -> Result<Box<dyn AdapterColdStartPlanner>, UnsupportedReason> {
        Ok(Box::new(Planner {
            slot: id_of(pool).into(),
            policy,
        }))
    }

    fn decode_event(
        &self,
        pool: &PoolRegistration,
        log: &Log,
        _view: &dyn StateView,
    ) -> AdapterEventResult {
        if log.topics() != [CHANGED, id_of(pool)] {
            FOREIGN_DECODED.fetch_add(1, Ordering::Relaxed);
        }
        let update = StateUpdate::slot(
            MANAGER,
            id_of(pool).into(),
            U256::from_be_slice(&log.data.data),
        );
        AdapterEventResult::event(
            AdapterEvent::new(
                pool.key.clone(),
                MANAGER,
                CHANGED,
                AdapterEventKind::Unknown,
                UpdateQuality::Exact,
            )
            .with_updates([update]),
        )
    }
}

struct Planner {
    slot: U256,
    policy: ColdStartPolicy,
}

impl AdapterColdStartPlanner for Planner {
    fn initial_plan(&mut self, _state: &dyn StateView) -> ColdStartPlan {
        let mut plan = ColdStartPlan::default();
        plan.verify.push((MANAGER, self.slot));
        plan
    }

    fn on_results(&mut self, _results: &ColdStartResults, _state: &dyn StateView) -> ColdStartStep {
        ColdStartStep::Done
    }

    fn finish(
        &mut self,
        pool: &mut PoolRegistration,
        _run: &ColdStartRunReport,
    ) -> ColdStartOutcome {
        pool.status = PoolStatus::Ready;
        let mut report = ColdStartReport::new(pool.key.clone(), self.policy);
        report.status = PoolStatus::Ready;
        report.verified_slots = vec![(MANAGER, self.slot)];
        ColdStartOutcome::Ready(report)
    }
}

/// A driver that reads logs by block and subscribes headers only.
async fn subscribe_heads(
    runtime: &AmmRuntimeHandle,
    chain: &Chain,
) -> Result<AmmSubscriberDriverHandle> {
    let config = AmmSubscriberDriverConfig::default()
        .with_canonical_log_source(CanonicalLogSource::Reconcile);
    let driver = runtime
        .attach_alloy_subscriber(
            AlloySubscriber::new(
                chain.provider::<Ethereum>().await?,
                SubscriberMode::PubSub,
                SubscriberConfig::default(),
            ),
            config,
        )
        .await?;
    chain.wait_for_subscriber().await;
    Ok(driver)
}

fn log_subscriptions(chain: &Chain) -> usize {
    let subscriptions = chain.requests("eth_subscribe");
    subscriptions
        .iter()
        .filter(|request| request[0] == "logs")
        .count()
}

/// An event of the shared contract that no pool here waits for.
fn foreign(event: B256, pool: u64) -> Log {
    Log {
        address: MANAGER,
        data: LogData::new_unchecked(
            vec![event, id_of(&indexed_pool(pool))],
            U256::from(7).to_be_bytes_vec().into(),
        ),
    }
}

/// A trade in `pool`, so that the block cannot be sealed on its bloom.
fn trade(pool: u64) -> Tx {
    Tx::Raw {
        writes: Vec::new(),
        logs: vec![Log {
            address: MANAGER,
            data: LogData::new_unchecked(
                vec![CHANGED, id_of(&indexed_pool(pool))],
                U256::from(1).to_be_bytes_vec().into(),
            ),
        }],
    }
}

/// How many ids the second topic of a log request names.
fn ids(request: &Value) -> usize {
    request[0]["topics"][1].as_array().map_or(1, Vec::len)
}

async fn queue(runtime: &AmmRuntimeHandle, pools: Range<u64>) -> Result<()> {
    runtime
        .queue_cold_start(
            pools.map(indexed_pool).collect(),
            AmmColdStartOptions::default(),
        )
        .await?;
    Ok(())
}

fn count(runtime: &AmmRuntimeHandle, accepted: impl Fn(&PoolRuntimeState) -> bool) -> usize {
    let states = states(&runtime.latest_status());
    states.iter().filter(|state| accepted(state)).count()
}

/// Mine up to `blocks` empty blocks until `done`.
async fn mine_until(
    runtime: &AmmRuntimeHandle,
    chain: &Chain,
    blocks: usize,
    done: impl Fn() -> bool,
) -> Result<()> {
    for _ in 0..blocks {
        if done() {
            break;
        }
        chain.mine(&[]);
        follow(runtime, chain).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn pools_of_one_contract_share_the_log_request_of_a_block() -> Result<()> {
    const POOLS: u64 = 40;
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let runtime = runtime(&chain, 8).await?;
            subscribe_heads(&runtime, &chain).await?;
            queue(&runtime, 0..POOLS).await?;
            usable(&runtime, POOLS as usize).await;

            let before = chain.requests("eth_getLogs").len();
            chain.mine(&[trade(0)]);
            follow(&runtime, &chain).await?;
            let requests = chain.requests("eth_getLogs").len() - before;
            runtime.shutdown().await?;

            assert_eq!(requests, 1);
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn pools_join_beyond_the_topic_limit_of_the_node() -> Result<()> {
    const LIMIT: u64 = 1_000;
    const POOLS: u64 = LIMIT + 4;
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let runtime = runtime(&chain, 8).await?;
            subscribe_heads(&runtime, &chain).await?;
            // The trade gives the log stream the block it is caught up from later.
            queue(&runtime, 0..1).await?;
            usable(&runtime, 1).await;
            chain.mine(&[trade(0)]);
            follow(&runtime, &chain).await?;
            queue(&runtime, 1..LIMIT).await?;
            usable(&runtime, LIMIT as usize).await;
            chain.mine(&[]);
            follow(&runtime, &chain).await?;

            // A request for one block by its hash has no such limit.
            chain.on_request(|chain, method| {
                let rejected = method == "eth_getLogs"
                    && chain.requests(method).last().is_some_and(|request| {
                        ids(request) > LIMIT as usize && request[0]["blockHash"].is_null()
                    });
                match rejected {
                    true => Err("query exceeds max topics per position 1000".to_owned()),
                    false => Ok(()),
                }
            });
            queue(&runtime, LIMIT..POOLS).await?;
            let joined = || count(&runtime, is_usable);
            mine_until(&runtime, &chain, 8, || joined() == POOLS as usize).await?;
            let joined = joined();
            runtime.shutdown().await?;

            assert_eq!(joined, POOLS as usize);
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_the_node_rejects_fails_and_lets_the_others_join() -> Result<()> {
    const REJECTED: u64 = 1;
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let runtime = runtime(&chain, 1).await?;
            subscribe(&runtime, &chain).await?;
            queue(&runtime, 0..1).await?;
            usable(&runtime, 1).await;
            let mut events = runtime.subscribe_events();
            chain.refuse_with(-32602);

            let id = id_of(&indexed_pool(REJECTED)).to_string();
            chain.on_request(move |chain, method| {
                let rejected = method == "eth_subscribe"
                    && chain
                        .requests(method)
                        .last()
                        .is_some_and(|request| request.to_string().contains(&id));
                match rejected {
                    true => Err("filter not supported".to_owned()),
                    false => Ok(()),
                }
            });
            queue(&runtime, REJECTED..5).await?;
            let settled = || count(&runtime, |state| *state == PoolRuntimeState::CatchingUp) == 0;
            tokio::time::sleep(Duration::from_millis(200)).await;
            mine_until(&runtime, &chain, 20, settled).await?;
            let joined = count(&runtime, is_usable);
            let failed = count(&runtime, |state| *state == PoolRuntimeState::Failed);
            assert_eq!((joined, failed), (4, 1));
            let (class, pools) = delivery_failures(&mut events).await.pop().unwrap();
            assert_eq!((class, pools), (Some(AmmReadClass::Rejected), 1));

            // Asking again for the same pools takes the failed one back
            chain.on_request(|_, _| Ok(()));
            let options = AmmColdStartOptions::default().with_skip_existing(true);
            let pools = (0..5).map(indexed_pool).collect();
            let queued = runtime.queue_cold_start(pools, options).await?;
            assert_eq!(queued.len(), 1);
            mine_until(&runtime, &chain, 8, || count(&runtime, is_usable) == 5).await?;
            assert_eq!(count(&runtime, is_usable), 5);
            assert_eq!(runtime.latest_status().failures().count(), 0);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn heads_alone_are_subscribed_through_adoption_and_restart() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let runtime = runtime(&chain, 8).await?;
            let driver = subscribe_heads(&runtime, &chain).await?;
            queue(&runtime, 0..3).await?;
            usable(&runtime, 3).await;

            driver.shutdown().await?;
            let driver = subscribe_heads(&runtime, &chain).await?;
            chain.mine(&[trade(0)]);
            follow(&runtime, &chain).await?;
            queue(&runtime, 3..4).await?;
            usable(&runtime, 4).await;

            assert!(driver.stats().reconciliation_logs_fetched() > 0);
            assert_eq!(log_subscriptions(&chain), 0);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn logs_of_unknown_ids_and_events_reach_no_pool() -> Result<()> {
    const STRANGER: u64 = 99;
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let runtime = runtime(&chain, 8).await?;
            let driver = subscribe_heads(&runtime, &chain).await?;
            queue(&runtime, 0..2).await?;
            usable(&runtime, 2).await;
            // Its event joins the merged read of every emitter
            runtime
                .queue_cold_start(vec![v2_pool(&chain, 0x31)], AmmColdStartOptions::default())
                .await?;
            usable(&runtime, 3).await;
            let fetched = driver.stats().reconciliation_logs_fetched();

            let others = Tx::Raw {
                writes: Vec::new(),
                logs: vec![
                    foreign(CHANGED, STRANGER),
                    foreign(keccak256("Sync(uint112,uint112)"), 0),
                ],
            };
            // The pool that joins next is caught up over this block too
            chain.mine(&[others, trade(1)]);
            follow(&runtime, &chain).await?;
            queue(&runtime, 2..3).await?;
            usable(&runtime, 4).await;

            assert!(driver.stats().reconciliation_logs_fetched() >= fetched + 3);
            assert_eq!(FOREIGN_DECODED.load(Ordering::Relaxed), 0);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}
