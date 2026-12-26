//! Pools loaded at an older block reach the live block, against a simulated pubsub node.
#![cfg(feature = "live-runtime")]

#[path = "pool_catch_up/chain.rs"]
mod chain;
#[path = "pool_catch_up/watched.rs"]
mod watched;

use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, U256};
use anyhow::Result;
use chain::{Chain, GENESIS};
use evm_amm_state::adapters::{
    AdapterRegistry, AmmCanonicalBatch, AmmColdStartOptions, AmmColdStartWorkerConfig, AmmRuntime,
    AmmRuntimeBaseline, AmmRuntimeConfig, AmmRuntimeEventKind, AmmRuntimeHandle,
    AmmRuntimeStatusSnapshot, AmmSubscriberDriverConfig, PoolKey, PoolRegistration,
    PoolRuntimeState, ProtocolMetadata, RuntimeOwnerId, UniswapV2Adapter, UniswapV2Metadata,
    uniswap_v2_pair_code_seed,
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
    let runtime = AmmRuntime::spawn(
        cache,
        registry,
        AmmRuntimeBaseline::from_verified_header(1, chain.head())?,
        AmmRuntimeConfig::default(),
    )?;
    runtime
        .attach_cold_start_worker(
            provider,
            AmmColdStartWorkerConfig::default().with_max_concurrency(concurrency),
        )
        .await?;
    Ok(runtime)
}

async fn subscribe(runtime: &AmmRuntimeHandle, chain: &Chain) -> Result<()> {
    runtime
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
    Ok(())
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
