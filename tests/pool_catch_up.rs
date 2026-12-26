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
    AmmRuntimeBaseline, AmmRuntimeConfig, AmmRuntimeEventKind, AmmRuntimeHandle, PoolKey,
    PoolRegistration, ProtocolMetadata, UniswapV2Adapter, UniswapV2Metadata,
    uniswap_v2_pair_code_seed,
};
use evm_amm_state::alloy_network::AnyNetwork;
use evm_amm_state::revm::state::{AccountInfo, Bytecode};
use evm_fork_cache::cache::EvmCache;
use evm_fork_cache::reactive::ReactiveInputBatch;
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
