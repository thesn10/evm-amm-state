//! Pools loaded at an older block reach the live block, against a simulated pubsub node.
#![cfg(feature = "live-runtime")]

#[path = "pool_catch_up/chain.rs"]
mod chain;
#[path = "pool_catch_up/recovery.rs"]
mod recovery;
#[path = "pool_catch_up/repairs.rs"]
mod repairs;
#[path = "pool_catch_up/scale.rs"]
mod scale;
#[path = "pool_catch_up/silence.rs"]
mod silence;
#[path = "pool_catch_up/v3.rs"]
mod v3;
#[path = "pool_catch_up/watched.rs"]
mod watched;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use alloy_primitives::{Address, Log, LogData, U256, keccak256};
use anyhow::Result;
use chain::{Chain, GENESIS, Tx};
use evm_amm_state::adapters::{
    AdapterRegistry, AmmCanonicalBatch, AmmColdStartOptions, AmmColdStartWorkerConfig, AmmObserver,
    AmmReadClass, AmmRuntime, AmmRuntimeBaseline, AmmRuntimeConfig, AmmRuntimeEventKind,
    AmmRuntimeHandle, AmmRuntimeStatusSnapshot, AmmSubscriberDriverConfig,
    AmmSubscriberDriverHandle, ConcentratedLiquidityAdapter, PoolKey, PoolRegistration,
    PoolRuntimeState, PoolStatus, ProtocolMetadata, RuntimeOwnerId, UniswapV2Adapter,
    UniswapV2Metadata, uniswap_v2_pair_code_seed,
};
use evm_amm_state::alloy_network::{AnyNetwork, Ethereum};
use evm_amm_state::revm::state::{AccountInfo, Bytecode};
use evm_fork_cache::cache::EvmCache;
use evm_fork_cache::reactive::{
    AlloySubscriber, ReactiveInputBatch, SubscriberConfig, SubscriberMode,
};
use watched::WatchedAdapter;

const TOKEN0: Address = Address::repeat_byte(0xa0);
const TOKEN1: Address = Address::repeat_byte(0xa1);
const V2_RESERVES: U256 = U256::from_limbs([8, 0, 0, 0]);

fn v2_pool(chain: &Chain, id: u8) -> PoolRegistration {
    let address = Address::repeat_byte(id);
    let code = Bytecode::new_raw(uniswap_v2_pair_code_seed(address).runtime_bytecode);
    let account = AccountInfo {
        code_hash: code.hash_slow(),
        code: Some(code),
        ..AccountInfo::default()
    };
    chain.install(
        address,
        account,
        &[
            (U256::from(6), U256::from_be_slice(TOKEN0.as_slice())),
            (U256::from(7), U256::from_be_slice(TOKEN1.as_slice())),
            (V2_RESERVES, reserves(u64::from(id))),
        ],
    );
    PoolRegistration::new(PoolKey::UniswapV2(address))
        .with_state_address(address)
        .with_metadata(ProtocolMetadata::UniswapV2(
            UniswapV2Metadata::default()
                .with_token0(TOKEN0)
                .with_token1(TOKEN1)
                .with_fee_bps(30),
        ))
}

fn reserves(amount: u64) -> U256 {
    U256::from(amount) | (U256::from(amount + 1) << 112)
}

async fn runtime(chain: &Chain, concurrency: usize) -> Result<AmmRuntimeHandle> {
    let provider = Arc::new(chain.provider::<AnyNetwork>().await?);
    let mut cache = EvmCache::new(Arc::clone(&provider)).await;
    cache.advance_block(&chain.head())?;
    let mut registry = AdapterRegistry::new();
    registry.register_adapter(Arc::new(UniswapV2Adapter::default()))?;
    registry.register_adapter(Arc::new(WatchedAdapter(watched::WATCHED)))?;
    registry.register_adapter(Arc::new(WatchedAdapter(watched::RELOADED)))?;
    registry.register_adapter(Arc::new(WatchedAdapter(watched::SHARED)))?;
    registry.register_adapter(Arc::new(WatchedAdapter(watched::SHARED_WATCHED)))?;
    registry.register_adapter(Arc::new(WatchedAdapter(watched::CONFLICTING)))?;
    registry.register_adapter(Arc::new(scale::IndexedAdapter))?;
    registry.register_adapter(Arc::new(ConcentratedLiquidityAdapter::default()))?;
    let runtime = AmmRuntime::spawn(
        cache,
        registry,
        AmmRuntimeBaseline::from_verified_header(1, chain.head())?,
        AmmRuntimeConfig::default(),
    )?;
    runtime
        .attach_cold_start_worker(
            provider,
            AmmColdStartWorkerConfig::default()
                .with_max_concurrency(concurrency)
                .with_queue_capacity(usize::MAX),
        )
        .await?;
    Ok(runtime)
}

async fn subscribe(runtime: &AmmRuntimeHandle, chain: &Chain) -> Result<AmmSubscriberDriverHandle> {
    let driver = runtime
        .attach_alloy_subscriber(
            AlloySubscriber::new(
                chain.provider::<Ethereum>().await?,
                SubscriberMode::PubSub,
                SubscriberConfig::default(),
            ),
            AmmSubscriberDriverConfig::default(),
        )
        .await?;
    chain.wait_for_subscriber().await;
    Ok(driver)
}

/// Wait until the runtime stands at the head of the chain.
async fn follow(runtime: &AmmRuntimeHandle, chain: &Chain) -> Result<()> {
    let mut snapshots = runtime.subscribe_snapshots();
    let head = chain.head().hash;
    let reached = tokio::time::timeout(
        Duration::from_secs(5),
        snapshots.wait_for(|snapshot| snapshot.point().block_hash() == head),
    )
    .await;
    anyhow::ensure!(
        reached.is_ok(),
        "runtime stopped at {:?}, {:?}",
        runtime.latest_snapshot().point(),
        runtime.latest_status().health()
    );
    Ok(())
}

/// Class and package size of every delivery failure reported so far.
async fn delivery_failures(events: &mut AmmObserver) -> Vec<(Option<AmmReadClass>, usize)> {
    let mut failures = Vec::new();
    let quiet = Duration::from_millis(50);
    while let Ok(Ok(event)) = tokio::time::timeout(quiet, events.next_event()).await {
        if let AmmRuntimeEventKind::DeliveryFailed { class, pools, .. } = event.kind() {
            failures.push((*class, *pools));
        }
    }
    failures
}

/// The first status `accepted` agrees with.
async fn status_where(
    runtime: &AmmRuntimeHandle,
    accepted: impl Fn(&AmmRuntimeStatusSnapshot) -> bool,
) -> Arc<AmmRuntimeStatusSnapshot> {
    let mut status = runtime.subscribe_status();
    let found = tokio::time::timeout(Duration::from_secs(10), async {
        status
            .wait_for(|status| accepted(status))
            .await
            .expect("runtime is open")
            .clone()
    })
    .await;
    found.unwrap_or_else(|_| {
        panic!(
            "states {:?}, failures {:?}",
            states(&runtime.latest_status()),
            runtime.latest_status().failures().collect::<Vec<_>>()
        )
    })
}

fn states(status: &AmmRuntimeStatusSnapshot) -> Vec<PoolRuntimeState> {
    status
        .lifecycles()
        .pools()
        .map(|(_, state)| state)
        .collect()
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

async fn ingest_empty(runtime: &AmmRuntimeHandle, chain: &Chain) -> Result<()> {
    let batch = AmmCanonicalBatch::from_verified_block(
        1,
        chain.mine(&[]),
        0,
        ReactiveInputBatch::new(Vec::new()),
    )?;
    runtime.ingest_batch(batch).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_pool_loads_at_the_block_current_when_it_starts() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pools = vec![v2_pool(&chain, 0x31), v2_pool(&chain, 0x32)];
            let runtime = runtime(&chain, 1).await?;
            chain.hold("eth_call");
            runtime
                .queue_cold_start(pools, AmmColdStartOptions::default())
                .await?;
            chain.wait_for_requests("eth_call", 1).await;
            ingest_empty(&runtime, &chain).await?;
            chain.release("eth_call");

            let second = Address::repeat_byte(0x32);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !chain
                    .reads()
                    .iter()
                    .any(|read| read.slots.contains(&(second, V2_RESERVES)))
                {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let blocks: Vec<_> = chain
                .reads()
                .into_iter()
                .filter(|read| read.slots.contains(&(second, V2_RESERVES)))
                .map(|read| read.block)
                .collect();
            assert_eq!(blocks, [GENESIS + 1]);
            // Dropping Tokio under an open read never returns.
            usable(&runtime, 2).await;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loading_pool_survives_a_second_request() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (first, second) = (v2_pool(&chain, 0x31), v2_pool(&chain, 0x32));
            let runtime = runtime(&chain, 1).await?;
            let options = AmmColdStartOptions::default().with_skip_existing(true);
            chain.hold("eth_call");
            runtime
                .queue_cold_start(vec![first.clone()], options)
                .await?;
            chain.wait_for_requests("eth_call", 1).await;
            let queued = runtime
                .queue_cold_start(vec![first, second], options)
                .await?;
            assert_eq!(queued.len(), 1);
            chain.release("eth_call");
            let status = usable(&runtime, 2).await;
            assert_eq!(status.failures().count(), 0);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_started_pool_finishes_before_new_pools_of_its_class() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pools = [0x31, 0x32, 0x33].map(|id| watched::pool(&chain, watched::WATCHED, id));
            let runtime = runtime(&chain, 1).await?;
            let mut events = runtime.subscribe_events();
            let queued = runtime
                .queue_cold_start(pools.to_vec(), AmmColdStartOptions::default())
                .await?;

            let mut rounds = Vec::new();
            let mut finished = 0;
            tokio::time::timeout(Duration::from_secs(5), async {
                while finished < queued.len() {
                    match events.next_event().await.expect("runtime is open").kind() {
                        AmmRuntimeEventKind::ColdStartRoundStarted { work, .. } => {
                            rounds.push(work.clone());
                        }
                        AmmRuntimeEventKind::WorkCompleted { .. } => finished += 1,
                        AmmRuntimeEventKind::WorkFailed { message, .. } => {
                            panic!("cold start failed: {message}")
                        }
                        _ => {}
                    }
                }
            })
            .await?;
            let expected: Vec<_> = queued
                .iter()
                .flat_map(|pool| vec![pool.work().clone(); watched::SLOTS.len()])
                .collect();
            assert_eq!(rounds, expected);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_overtaken_by_a_block_loads_again_without_a_subscriber() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pool = v2_pool(&chain, 0x31);
            let runtime = runtime(&chain, 1).await?;
            chain.hold("eth_call");
            runtime
                .queue_cold_start(vec![pool], AmmColdStartOptions::default())
                .await?;
            chain.wait_for_requests("eth_call", 1).await;
            ingest_empty(&runtime, &chain).await?;
            chain.release("eth_call");

            let status = status_where(&runtime, |status| {
                states(status)
                    .iter()
                    .all(|state| *state == PoolRuntimeState::Searchable)
            })
            .await;
            assert_eq!(states(&status).len(), 1);
            assert_eq!(status.failures().count(), 0);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_whose_block_was_replaced_while_loading_loads_again() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pool = watched::pool(&chain, watched::WATCHED, 0x31);
            let address = Address::repeat_byte(0x31);
            let runtime = runtime(&chain, 1).await?;
            subscribe(&runtime, &chain).await?;
            chain.mine(&[watched::change(address, 7)]);
            follow(&runtime, &chain).await?;
            chain.hold("eth_getStorageAt");
            runtime
                .queue_cold_start(vec![pool], AmmColdStartOptions::default())
                .await?;
            chain.wait_for_requests("eth_getStorageAt", 1).await;
            chain.reorg(GENESIS + 1);
            chain.mine(&[watched::change(address, 8)]);
            follow(&runtime, &chain).await?;
            chain.release("eth_getStorageAt");

            status_where(&runtime, |status| {
                states(status) == [PoolRuntimeState::Live]
            })
            .await;
            assert_eq!(
                runtime
                    .latest_snapshot()
                    .cache_snapshot()
                    .storage_value(address, watched::SLOTS[1]),
                Some(U256::from(8))
            );
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_errors_are_retried_a_bounded_number_of_times() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pool = watched::pool(&chain, watched::WATCHED, 0x31);
            let runtime = runtime(&chain, 1).await?;
            chain.on_request(|_, method| match method {
                "eth_getStorageAt" => Err("upstream overloaded".to_owned()),
                _ => Ok(()),
            });
            let mut events = runtime.subscribe_events();
            let queued = runtime
                .queue_cold_start(vec![pool.clone()], AmmColdStartOptions::default())
                .await?;

            let status = status_where(&runtime, |status| {
                states(status) == [PoolRuntimeState::Failed]
            })
            .await;
            let mut attempts = 0;
            while let Ok(event) =
                tokio::time::timeout(Duration::from_millis(50), events.next_event()).await
            {
                let event = event.expect("runtime is open");
                attempts += usize::from(matches!(
                    event.kind(),
                    AmmRuntimeEventKind::WorkFailed { .. }
                ));
            }
            assert_eq!(attempts, 6);
            assert!(
                status
                    .failure(&RuntimeOwnerId::Pool(queued[0].pool().clone()))
                    .is_some_and(|failure| failure.message().contains("upstream overloaded"))
            );

            chain.on_request(|_, _| Ok(()));
            runtime
                .queue_cold_start(vec![pool], AmmColdStartOptions::default())
                .await?;
            let status = status_where(&runtime, |status| {
                states(status) == [PoolRuntimeState::Searchable]
            })
            .await;
            assert_eq!(status.failures().count(), 0);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

fn is_usable(state: &PoolRuntimeState) -> bool {
    matches!(state, PoolRuntimeState::Searchable | PoolRuntimeState::Live)
}

/// Wait until exactly `count` pools are known and all of them are usable.
async fn usable(runtime: &AmmRuntimeHandle, count: usize) -> Arc<AmmRuntimeStatusSnapshot> {
    status_where(runtime, |status| {
        let states = states(status);
        states.len() == count && states.iter().all(is_usable)
    })
    .await
}

fn slot(runtime: &AmmRuntimeHandle, address: Address, slot: U256) -> Option<U256> {
    runtime
        .latest_snapshot()
        .cache_snapshot()
        .storage_value(address, slot)
}

fn times_read(chain: &Chain, slot: (Address, U256)) -> usize {
    let reads = chain.reads();
    reads
        .iter()
        .filter(|read| read.slots.contains(&slot))
        .count()
}

/// Load `pools` at the current block, but let their answers arrive after `blocks` are mined.
async fn load_behind(
    runtime: &AmmRuntimeHandle,
    chain: &Chain,
    pools: Vec<PoolRegistration>,
    blocks: &[&[Tx]],
) -> Result<()> {
    let reads = || chain.requests("eth_call").len() + chain.requests("eth_getStorageAt").len();
    let (before, count) = (reads(), pools.len());
    chain.hold("eth_call");
    chain.hold("eth_getStorageAt");
    runtime
        .queue_cold_start(pools, AmmColdStartOptions::default())
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while reads() < before + count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;
    for block in blocks {
        chain.mine(block);
        follow(runtime, chain).await?;
    }
    chain.release("eth_call");
    chain.release("eth_getStorageAt");
    Ok(())
}

/// Every slot a fresh load at the head reads holds the same value in `runtime`.
async fn assert_same_as_fresh(
    caught_up: &AmmRuntimeHandle,
    chain: &Chain,
    pool: PoolRegistration,
) -> Result<()> {
    let before = chain.reads().len();
    let fresh = runtime(chain, 1).await?;
    fresh
        .queue_cold_start(vec![pool], AmmColdStartOptions::default())
        .await?;
    usable(&fresh, 1).await;
    let slots: BTreeSet<_> = chain
        .reads()
        .split_off(before)
        .into_iter()
        .flat_map(|read| read.slots)
        .collect();
    let mut compared = 0;
    for (address, key) in slots {
        if let Some(expected) = slot(&fresh, address, key) {
            assert_eq!(
                slot(caught_up, address, key),
                Some(expected),
                "{address} {key}"
            );
            compared += 1;
        }
    }
    assert!(compared > 0);
    fresh.shutdown().await?;
    Ok(())
}

fn sync(id: u8, amount: u64) -> Tx {
    let address = Address::repeat_byte(id);
    let data = [amount, amount + 1]
        .iter()
        .flat_map(|reserve| U256::from(*reserve).to_be_bytes::<32>())
        .collect::<Vec<_>>();
    Tx::Raw {
        writes: vec![(address, V2_RESERVES, reserves(amount))],
        logs: vec![Log {
            address,
            data: LogData::new_unchecked(vec![keccak256("Sync(uint112,uint112)")], data.into()),
        }],
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pools_finish_while_every_read_meets_a_new_block() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let ids = 0x31..0x37_u8;
            let pools: Vec<_> = ids
                .clone()
                .map(|id| match id % 2 {
                    0 => v2_pool(&chain, id),
                    _ => watched::pool(&chain, watched::SHARED, id),
                })
                .collect();
            let runtime = runtime(&chain, 2).await?;
            subscribe(&runtime, &chain).await?;
            chain.on_request(move |chain, method| {
                if matches!(method, "eth_call" | "eth_getStorageAt") {
                    let amount = chain.head().inner.number;
                    chain.mine(&[sync(0x32, amount), sync(0x34, amount)]);
                }
                Ok(())
            });
            runtime
                .queue_cold_start(pools, AmmColdStartOptions::default())
                .await?;

            let status = usable(&runtime, ids.len()).await;
            assert_eq!(status.failures().count(), 0);
            follow(&runtime, &chain).await?;
            let head = chain.head().inner.number;
            assert!(head > GENESIS + 6);
            for id in ids {
                let address = Address::repeat_byte(id);
                let key = if id % 2 == 0 { V2_RESERVES } else { U256::ZERO };
                assert_eq!(
                    slot(&runtime, address, key),
                    Some(chain.storage(head, address, key))
                );
                assert_eq!(times_read(&chain, (address, key)), 1, "{address}");
            }
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn caught_up_pools_hold_the_state_of_a_fresh_load() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (v2, v3) = (v2_pool(&chain, 0x31), v3::pool(&chain));
            let runtime = runtime(&chain, 2).await?;
            subscribe(&runtime, &chain).await?;
            load_behind(
                &runtime,
                &chain,
                vec![v2.clone(), v3.clone()],
                &[
                    &[sync(0x31, 70)],
                    &[v3::swap(1_000_000)],
                    &[v3::mint(-120, 180, 5_000_000), sync(0x31, 80)],
                    &[v3::swap(40_000_000)],
                    &[],
                ],
            )
            .await?;
            usable(&runtime, 2).await;
            for moving in [
                (Address::repeat_byte(0x31), V2_RESERVES),
                (v3::POOL, U256::ZERO),
            ] {
                assert_eq!(times_read(&chain, moving), 1);
            }
            assert_same_as_fresh(&runtime, &chain, v2.clone()).await?;
            assert_same_as_fresh(&runtime, &chain, v3.clone()).await?;

            chain.mine(&[sync(0x31, 90), v3::swap(2_000_000)]);
            follow(&runtime, &chain).await?;
            assert_same_as_fresh(&runtime, &chain, v2).await?;
            assert_same_as_fresh(&runtime, &chain, v3).await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_older_than_the_known_blocks_is_repaired_before_use() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pool = v2_pool(&chain, 0x31);
            let runtime = runtime(&chain, 1).await?;
            subscribe(&runtime, &chain).await?;
            let mut blocks: Vec<&[Tx]> = vec![&[]; 200];
            let change = [sync(0x31, 70)];
            blocks[0] = &change;
            load_behind(&runtime, &chain, vec![pool], &blocks).await?;
            usable(&runtime, 1).await;
            let address = Address::repeat_byte(0x31);
            assert_eq!(slot(&runtime, address, V2_RESERVES), Some(reserves(70)));
            assert_eq!(times_read(&chain, (address, V2_RESERVES)), 2);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_older_load_leaves_the_slot_of_a_finished_pool_alone() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let finished = watched::pool(&chain, watched::SHARED, 0x31);
            let late = watched::pool(&chain, watched::SHARED, 0x32);
            let later = watched::pool(&chain, watched::SHARED, 0x33);
            let change =
                |id, value| watched::change_of(watched::SHARED, Address::repeat_byte(id), value);
            let vault =
                |runtime: &AmmRuntimeHandle| slot(runtime, watched::VAULT, watched::SLOTS[1]);
            let runtime = runtime(&chain, 1).await?;
            subscribe(&runtime, &chain).await?;
            runtime
                .queue_cold_start(vec![finished], AmmColdStartOptions::default())
                .await?;
            usable(&runtime, 1).await;

            load_behind(&runtime, &chain, vec![late], &[&[change(0x31, 7)]]).await?;
            usable(&runtime, 2).await;
            assert_eq!(vault(&runtime), Some(U256::from(7)));

            // Its own older log must not win over the newer one of the finished pool either.
            load_behind(
                &runtime,
                &chain,
                vec![later],
                &[&[change(0x33, 8)], &[change(0x31, 9)]],
            )
            .await?;
            usable(&runtime, 3).await;
            assert_eq!(vault(&runtime), Some(U256::from(9)));
            assert_eq!(
                slot(&runtime, Address::repeat_byte(0x33), U256::ZERO),
                Some(U256::from(8))
            );
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reorg_during_or_after_catch_up_leaves_canonical_state() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pool = v2_pool(&chain, 0x31);
            let address = Address::repeat_byte(0x31);
            let runtime = runtime(&chain, 1).await?;
            subscribe(&runtime, &chain).await?;
            // The branch the driver is catching up on disappears under its log request.
            let replaced = AtomicBool::new(false);
            chain.on_request(move |chain, method| {
                if method == "eth_getLogs"
                    && chain.head().inner.number == GENESIS + 2
                    && !replaced.swap(true, Ordering::Relaxed)
                {
                    chain.reorg(GENESIS + 2);
                    chain.mine(&[sync(0x31, 72)]);
                }
                Ok(())
            });
            load_behind(
                &runtime,
                &chain,
                vec![pool.clone()],
                &[&[sync(0x31, 70)], &[sync(0x31, 71)]],
            )
            .await?;
            usable(&runtime, 1).await;
            follow(&runtime, &chain).await?;
            assert_eq!(slot(&runtime, address, V2_RESERVES), Some(reserves(72)));

            // Reaches back before the block the pool was loaded at.
            chain.reorg(GENESIS + 1);
            for amount in [80, 81, 82] {
                chain.mine(&[sync(0x31, amount)]);
                follow(&runtime, &chain).await?;
            }
            // A repair that read a replaced block is tried again at the next one
            mine_until(&runtime, &chain, 20, || count(&runtime, is_usable) == 1).await?;
            usable(&runtime, 1).await;
            follow(&runtime, &chain).await?;
            assert_same_as_fresh(&runtime, &chain, pool).await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_connection_during_catch_up_installs_nothing_partial() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pools = vec![v2_pool(&chain, 0x31), v2_pool(&chain, 0x32)];
            let runtime = runtime(&chain, 2).await?;
            subscribe(&runtime, &chain).await?;
            load_behind(
                &runtime,
                &chain,
                pools.clone(),
                &[&[sync(0x31, 70)], &[sync(0x32, 71)]],
            )
            .await?;
            let lost = AtomicBool::new(false);
            chain.on_request(move |chain, method| {
                if method == "eth_getLogs" && !lost.swap(true, Ordering::Relaxed) {
                    chain.disconnect();
                }
                Ok(())
            });
            let mut snapshots = runtime.subscribe_snapshots();
            let mut mined = 0;
            while states(&runtime.latest_status())
                .iter()
                .any(|state| !is_usable(state))
            {
                {
                    let snapshot = snapshots.borrow_and_update();
                    let registry = snapshot.registry();
                    let ready = |pool: &PoolKey| {
                        registry.registry().pool(pool).unwrap().status == PoolStatus::Ready
                    };
                    for (pool, _) in registry.pools().filter(|(pool, _)| ready(pool)) {
                        let address = pool.address().unwrap();
                        assert_eq!(
                            snapshot
                                .cache_snapshot()
                                .storage_value(address, V2_RESERVES),
                            Some(chain.storage(
                                snapshot.point().block_number(),
                                address,
                                V2_RESERVES
                            ))
                        );
                    }
                }
                let idle = Duration::from_millis(50);
                if tokio::time::timeout(idle, snapshots.changed())
                    .await
                    .is_err()
                {
                    mined += 1;
                    chain.mine(&[]);
                }
                anyhow::ensure!(mined < 200, "{:?}", states(&runtime.latest_status()));
            }
            // A block announced into the lost connection is only noticed with the next one.
            chain.mine(&[]);
            follow(&runtime, &chain).await?;
            for pool in pools {
                assert_same_as_fresh(&runtime, &chain, pool).await?;
            }
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}
