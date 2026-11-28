//! Uniswap V4 RPC parity tests (env-gated, `#[ignore]`).
//!
//! Given `E2E_RPC_URL` (an archive node), these pin mainnet's hookless
//! ETH/USDC 0.05% pool and prove against on-chain ground truth that:
//!
//! 1. the one-shot sync program reproduces the pool's `PoolManager` storage
//!    (statics, tick records, bitmap words) slot for slot;
//! 2. a cold-started registration quotes exactly like the `V4Quoter` at the
//!    same block: against the lazy cache for any size, and offline against
//!    nothing but the cold start's snapshot for swaps inside the warm window.
//!
//! ```text
//! E2E_RPC_URL=<archive-url> cargo test --features uniswap-v4 --test uniswap_v4_rpc -- --ignored
//! ```

use std::sync::Arc;

use alloy_primitives::aliases::{I24, U24};
use alloy_primitives::{Address, B256, Bytes, U256, address, b256};
use alloy_sol_types::SolCall;
use anyhow::{Context, Result, anyhow, ensure};
use evm_amm_state::alloy_eips::{BlockId, BlockNumberOrTag};
use evm_amm_state::alloy_network::TransactionBuilder;
use evm_amm_state::alloy_provider::network::AnyNetwork;
use evm_amm_state::alloy_provider::{Provider, RootProvider};
use evm_amm_state::alloy_rpc_types_eth::TransactionRequest;

use evm_amm_state::adapters::storage::{v3_tick_bitmap_storage_key_with_base, v3_word_position};
use evm_amm_state::adapters::uniswap_v4::{ResolvedV4Pool, tick_info_slots};
use evm_amm_state::adapters::v3_sync::run_full_sync;
use evm_amm_state::adapters::{
    AdapterCache, AdapterRegistry, AmmAdapter, CacheError, CallOutcome, CallTxContext,
    ColdStartPolicy, PoolKey, PoolRegistration, ProtocolMetadata, SimConfig, SlotChange, StateDiff,
    StateUpdate, StateView, UniswapV4Adapter, UniswapV4Metadata, overlay_call_raw_with_context,
};
use evm_fork_cache::cache::{EvmCache, EvmOverlay, EvmSnapshot};

alloy_sol_types::sol! {
    struct PoolKeyAbi {
        address currency0;
        address currency1;
        uint24 fee;
        int24 tickSpacing;
        address hooks;
    }

    struct QuoteExactSingleParams {
        PoolKeyAbi poolKey;
        bool zeroForOne;
        uint128 exactAmount;
        bytes hookData;
    }

    function quoteExactInputSingle(QuoteExactSingleParams params)
        returns (uint256 amountOut, uint256 gasEstimate);
}

const FORK_BLOCK: u64 = 26_516_421;

const POOL_MANAGER: Address = address!("000000000004444c5dc75cB358380D2e3dE08A90");
const V4_QUOTER: Address = address!("52f0e24d1c21c8a0cb1e5a5dd6198556bd9e1203");
const USDC: Address = address!("A0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
const WETH: Address = address!("C02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2");
const POOL_ID: B256 = b256!("21c67e77068de97969ba93d4aab21826d33ca12bb9f565d8496e8fda8a82ca27");
const FEE: u32 = 500;
const TICK_SPACING: i32 = 10;

fn rpc_url() -> Option<String> {
    std::env::var("E2E_RPC_URL").ok()
}

fn block() -> BlockId {
    BlockId::Number(BlockNumberOrTag::Number(FORK_BLOCK))
}

async fn provider(url: &str) -> Result<RootProvider<AnyNetwork>> {
    RootProvider::<AnyNetwork>::connect(url)
        .await
        .context("connect RPC url")
}

async fn storage_at(provider: &RootProvider<AnyNetwork>, slot: U256) -> Result<U256> {
    Ok(provider
        .get_storage_at(POOL_MANAGER, slot)
        .block_id(block())
        .await?)
}

fn registration() -> PoolRegistration {
    PoolRegistration::new(PoolKey::UniswapV4(POOL_ID)).with_metadata(ProtocolMetadata::UniswapV4(
        UniswapV4Metadata::new(POOL_MANAGER, Address::ZERO, USDC, FEE, TICK_SPACING)
            .with_quoter(V4_QUOTER)
            .with_wrapped_native(WETH),
    ))
}

fn registry() -> Result<AdapterRegistry> {
    let mut registry = AdapterRegistry::new();
    registry.register_adapter(Arc::new(UniswapV4Adapter::default()))?;
    Ok(registry)
}

async fn quoter_truth(
    provider: &RootProvider<AnyNetwork>,
    zero_for_one: bool,
    amount_in: u128,
) -> Result<U256> {
    let calldata = Bytes::from(
        quoteExactInputSingleCall {
            params: QuoteExactSingleParams {
                poolKey: PoolKeyAbi {
                    currency0: Address::ZERO,
                    currency1: USDC,
                    fee: U24::from(FEE),
                    tickSpacing: I24::try_from(TICK_SPACING)?,
                    hooks: Address::ZERO,
                },
                zeroForOne: zero_for_one,
                exactAmount: amount_in,
                hookData: Bytes::new(),
            },
        }
        .abi_encode(),
    );
    let tx = TransactionRequest::default()
        .with_to(V4_QUOTER)
        .with_input(calldata);
    let out = provider.call(tx.into()).block(block()).await?;
    Ok(quoteExactInputSingleCall::abi_decode_returns_validate(&out)?.amountOut)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires E2E_RPC_URL archive node; run with --ignored"]
async fn full_sync_matches_pool_manager_storage() -> Result<()> {
    let Some(url) = rpc_url() else {
        eprintln!("E2E_RPC_URL unset; skipping");
        return Ok(());
    };
    let provider = provider(&url).await?;
    let pool = ResolvedV4Pool::resolve(&registration()).map_err(|e| anyhow!(e))?;
    let spec = pool.sync_spec();

    let snapshot = run_full_sync(&provider, block(), POOL_MANAGER, &spec)
        .await
        .map_err(|e| anyhow!("full sync failed: {e}"))?;

    ensure!(
        snapshot.ticks.len() > 20,
        "expected a deep pool, got {} ticks",
        snapshot.ticks.len()
    );
    ensure!(
        snapshot
            .ticks
            .windows(2)
            .all(|pair| pair[0].tick < pair[1].tick),
        "ticks must be strictly ascending"
    );
    ensure!(
        !snapshot.statics[0].1.is_zero(),
        "slot0 must be initialized"
    );

    for (slot, value) in &snapshot.statics {
        assert_eq!(
            storage_at(&provider, *slot).await?,
            *value,
            "static slot {slot:#x}"
        );
    }
    let picks = [
        &snapshot.ticks[0],
        &snapshot.ticks[snapshot.ticks.len() / 2],
        &snapshot.ticks[snapshot.ticks.len() - 1],
    ];
    for tick in picks {
        assert_eq!(tick.info[3], U256::ZERO, "V4 tick records hold three words");
        for (key, expected) in tick_info_slots(&pool.layout, tick.tick)
            .into_iter()
            .zip(tick.info)
        {
            assert_eq!(
                storage_at(&provider, key).await?,
                expected,
                "tick {} slot {key:#x}",
                tick.tick
            );
        }
    }
    let entries = snapshot.storage_entries(&spec);
    let first_word = v3_word_position(snapshot.ticks[0].tick, TICK_SPACING);
    for word in [first_word, 300i16] {
        let key = v3_tick_bitmap_storage_key_with_base(word, pool.layout.tick_bitmap_base_slot);
        let reconstructed = entries
            .iter()
            .find(|(slot, _)| *slot == key)
            .map(|(_, value)| *value)
            .expect("bitmap word materialized");
        assert_eq!(
            storage_at(&provider, key).await?,
            reconstructed,
            "bitmap word {word}"
        );
    }

    let mut cache = EvmCache::at_block(Arc::new(provider.clone()), block()).await;
    for account in [POOL_MANAGER, V4_QUOTER] {
        cache.ensure_account(account).await?;
    }
    snapshot.inject(&mut cache, POOL_MANAGER, &spec);
    let mut offline = OfflineCache::new(cache.snapshot());
    let amount_in = 500_000_000_000_000_000_000u128;
    let quote = UniswapV4Adapter::default()
        .simulate_swap(
            &registration(),
            &mut offline,
            WETH,
            USDC,
            U256::from(amount_in),
            &SimConfig::default(),
        )
        .map_err(|e| anyhow!("offline sim failed: {e}"))?;
    let missing = offline.overlay.missing_state();
    assert!(
        missing.storage.is_empty() && missing.code_hashes.is_empty(),
        "full sync left state cold: {missing:?}"
    );
    assert_eq!(
        quote.amount_out,
        quoter_truth(&provider, true, amount_in).await?
    );

    println!(
        "V4 full sync verified: {} ticks, {} materialized slots in one eth_call",
        snapshot.ticks.len(),
        entries.len(),
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires E2E_RPC_URL archive node; run with --ignored"]
async fn cold_start_quotes_match_v4_quoter_online_and_offline() -> Result<()> {
    let Some(url) = rpc_url() else {
        eprintln!("E2E_RPC_URL unset; skipping");
        return Ok(());
    };
    let provider = provider(&url).await?;
    let adapter = UniswapV4Adapter::default();
    let config = SimConfig::default();

    let mut cache = EvmCache::at_block(Arc::new(provider.clone()), block()).await;
    for account in [POOL_MANAGER, V4_QUOTER] {
        cache.ensure_account(account).await?;
    }
    let mut registration = registration();
    registry()?.cold_start(&mut registration, &mut cache, ColdStartPolicy::Eager)?;
    let warmed = cache.snapshot();
    let ProtocolMetadata::UniswapV4(metadata) = &registration.metadata else {
        unreachable!();
    };
    ensure!(
        !metadata.warmed_slots.is_empty(),
        "cold start must record its warmed slots"
    );

    let lazy_cases: [(Address, Address, u128); 3] = [
        (WETH, USDC, 1_000_000_000_000_000_000),
        (WETH, USDC, 500_000_000_000_000_000_000),
        (USDC, WETH, 2_000_000_000_000),
    ];
    for (token_in, token_out, amount_in) in lazy_cases {
        let truth = quoter_truth(&provider, token_in == WETH, amount_in).await?;
        let online = adapter
            .simulate_swap(
                &registration,
                &mut cache,
                token_in,
                token_out,
                U256::from(amount_in),
                &config,
            )
            .map_err(|e| anyhow!("online sim failed: {e}"))?;
        assert_eq!(
            online.amount_out, truth,
            "{token_in} -> {token_out} x {amount_in}"
        );
        println!(
            "V4 quote parity: {amount_in} {token_in} -> {} {token_out}",
            truth
        );
    }

    let in_window_cases: [(Address, Address, u128); 2] = [
        (WETH, USDC, 10_000_000_000_000_000_000),
        (USDC, WETH, 10_000_000_000),
    ];
    for (token_in, token_out, amount_in) in in_window_cases {
        let truth = quoter_truth(&provider, token_in == WETH, amount_in).await?;
        let mut offline = OfflineCache::new(Arc::clone(&warmed));
        let quote = adapter
            .simulate_swap(
                &registration,
                &mut offline,
                token_in,
                token_out,
                U256::from(amount_in),
                &config,
            )
            .map_err(|e| anyhow!("offline sim failed: {e}"))?;
        let missing = offline.overlay.missing_state();
        assert!(
            missing
                .storage
                .iter()
                .all(|(address, _)| *address != POOL_MANAGER),
            "cold start left PoolManager slots cold: {:?}",
            missing.storage
        );
        assert!(
            missing.code_hashes.is_empty()
                && !missing.accounts.contains(&POOL_MANAGER)
                && !missing.accounts.contains(&V4_QUOTER),
            "offline quote read unknown pool state: {missing:?}"
        );
        assert_eq!(quote.amount_out, truth, "offline {token_in} -> {token_out}");
    }
    Ok(())
}

struct OfflineCache {
    snapshot: Arc<EvmSnapshot>,
    overlay: EvmOverlay,
}

impl OfflineCache {
    fn new(snapshot: Arc<EvmSnapshot>) -> Self {
        Self {
            overlay: EvmOverlay::new(Arc::clone(&snapshot), None),
            snapshot,
        }
    }
}

fn offline_error(what: &str) -> CacheError {
    CacheError::Backend(Box::new(std::io::Error::other(format!(
        "{what} is unavailable on the offline cache"
    ))))
}

impl StateView for OfflineCache {
    fn storage(&self, address: Address, slot: U256) -> Option<U256> {
        self.snapshot.storage_value(address, slot)
    }
}

impl AdapterCache for OfflineCache {
    fn cached_storage(&self, address: Address, slot: U256) -> Option<U256> {
        self.snapshot.storage_value(address, slot)
    }

    fn apply_updates(&mut self, _updates: &[StateUpdate]) -> StateDiff {
        StateDiff::default()
    }

    fn verify_slots(&mut self, _slots: &[(Address, U256)]) -> Result<Vec<SlotChange>, CacheError> {
        Err(offline_error("verify_slots"))
    }

    fn purge_storage(&mut self, _address: Address) -> StateDiff {
        StateDiff::default()
    }

    fn purge_slots(&mut self, _address: Address, _slots: &[U256]) -> StateDiff {
        StateDiff::default()
    }

    fn read_storage_slot(&mut self, address: Address, slot: U256) -> Result<U256, CacheError> {
        self.snapshot
            .storage_value(address, slot)
            .ok_or_else(|| offline_error("lazy storage read"))
    }

    fn call_raw(
        &mut self,
        from: Address,
        to: Address,
        calldata: Bytes,
        _commit: bool,
    ) -> Result<CallOutcome, CacheError> {
        self.overlay
            .call_raw(from, to, calldata)
            .map(CallOutcome::from)
            .map_err(|error| CacheError::Backend(Box::new(error)))
    }

    fn call_raw_with_code_overrides(
        &mut self,
        from: Address,
        to: Address,
        calldata: Bytes,
        code_overrides: &[(Address, Bytes)],
        _commit: bool,
    ) -> Result<CallOutcome, CacheError> {
        self.overlay
            .call_raw_with_code_overrides(from, to, calldata, code_overrides)
            .map(CallOutcome::from)
            .map_err(|error| CacheError::Backend(Box::new(error)))
    }

    fn call_raw_with_context(
        &mut self,
        from: Address,
        to: Address,
        calldata: Bytes,
        code_overrides: &[(Address, Bytes)],
        context: &CallTxContext,
        _commit: bool,
    ) -> Result<CallOutcome, CacheError> {
        overlay_call_raw_with_context(
            &mut self.overlay,
            from,
            to,
            calldata,
            code_overrides,
            context,
        )
    }
}
