//! Uniswap V4 adapter: hookless pools inside the singleton `PoolManager`.
//!
//! Every V4 pool lives in one `PoolManager` mapping, `_pools[poolId]`, whose
//! `Pool.State` struct has the same shape as a Uniswap V3 pool's storage:
//!
//! | offset from `keccak256(poolId . 6)` | field |
//! | --- | --- |
//! | `+0` | `slot0` (`sqrtPriceX96`, `tick`, `protocolFee`, `lpFee`) |
//! | `+1`, `+2` | `feeGrowthGlobal0X128`, `feeGrowthGlobal1X128` |
//! | `+3` | `liquidity` |
//! | `+4` | `ticks` mapping (three words per `TickInfo`) |
//! | `+5` | `tickBitmap` mapping |
//!
//! The layout is fixed by `v4-core`'s `StateLibrary`, so cold start needs no
//! discover round: it verifies the statics, a bounded bitmap window around the
//! current tick and the initialized ticks in it (the V3 planner's three
//! rounds), or hydrates the whole bitmap in one storage program through the
//! V3 sync generator. Swaps also touch `protocolFeesAccrued[currency]`
//! (`PoolManager` slot 1) when the pool charges a protocol fee, so cold start
//! warms both currencies' cells too.
//!
//! Quotes run the deployed `V4Quoter.quoteExactInputSingle`, which unlocks the
//! `PoolManager`, swaps and reverts with the amounts; no token is touched.
//!
//! Events are replayed on the **quote surface**: `Swap` writes the new price,
//! tick and active liquidity, `ModifyLiquidity` updates both boundary ticks,
//! their bitmap bits and the active liquidity, and `ProtocolFeeUpdated` writes
//! the fee bits of `slot0`. Fee-growth accumulators do not change any quote and
//! are left as warmed. A transition whose parent cells are not resident falls
//! back to re-verifying the cells it touches.
//!
//! Pools with hooks are rejected: a hook runs arbitrary code around swaps and
//! liquidity changes, so neither the storage-only cold start nor event replay
//! would be exact.

use std::collections::BTreeSet;

use alloy_primitives::{Address, B256, Bytes, Log, U256, aliases::I24, aliases::U24, keccak256};
use alloy_sol_types::{SolCall, SolEvent};

use super::cold_start::{
    AdapterColdStartPlanner, ColdStartPlan, ColdStartResults, ColdStartRunReport, ColdStartStep,
    SlotFetch,
};
use super::sim::{SimConfig, SimError, SwapQuote, quote_via_call_from};
use super::storage::{
    V3StorageLayout, v3_tick_bitmap_storage_key_with_base, v3_tick_info_storage_keys_with_base,
    v3_word_position,
};
use super::uniswap_v3::V3_TICK_WORD_RADIUS;
use super::v3_sync::{V3_MAX_TICK, V3_MIN_TICK, V3SyncSpec};
use super::{
    AdapterCache, AdapterEvent, AdapterEventError, AdapterEventKind, AdapterEventResult,
    AdapterRegistry, AmmAdapter, ColdStartOutcome, ColdStartPolicy, ColdStartReport, DeferredWork,
    EventSource, PoolKey, PoolRegistration, PoolStateDependencies, PoolStatus, ProtocolId,
    ProtocolMetadata, RepairAction, SlotChange, StateDiff, StateSlot, StateUpdate, StateView,
    UniswapV4Metadata, UnsupportedReason, UpdateQuality,
};

mod abi {
    alloy_sol_types::sol! {
        event Swap(bytes32 indexed id, address indexed sender, int128 amount0, int128 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick, uint24 fee);
        event ModifyLiquidity(bytes32 indexed id, address indexed sender, int24 tickLower, int24 tickUpper, int256 liquidityDelta, bytes32 salt);
        event ProtocolFeeUpdated(bytes32 indexed id, uint24 protocolFee);

        struct PoolKey {
            address currency0;
            address currency1;
            uint24 fee;
            int24 tickSpacing;
            address hooks;
        }

        struct QuoteExactSingleParams {
            PoolKey poolKey;
            bool zeroForOne;
            uint128 exactAmount;
            bytes hookData;
        }

        function quoteExactInputSingle(QuoteExactSingleParams params)
            external
            returns (uint256 amountOut, uint256 gasEstimate);
    }
}
use abi::{ModifyLiquidity, ProtocolFeeUpdated, Swap, quoteExactInputSingleCall};

/// `PoolManager` storage slot of `mapping(PoolId => Pool.State) _pools`.
pub const POOLS_SLOT: u64 = 6;
/// `PoolManager` storage slot of `mapping(Currency => uint256) protocolFeesAccrued`.
pub const PROTOCOL_FEES_ACCRUED_SLOT: u64 = 1;
/// Storage words of one `Pool.TickInfo` (`liquidityGross|liquidityNet`, two fee-growth words).
pub const TICK_INFO_WORDS: usize = 3;

const FEE_GROWTH_GLOBAL0_OFFSET: u64 = 1;
const FEE_GROWTH_GLOBAL1_OFFSET: u64 = 2;
const LIQUIDITY_OFFSET: u64 = 3;
const TICKS_OFFSET: u64 = 4;
const TICK_BITMAP_OFFSET: u64 = 5;

const TICK_SHIFT: usize = 160;
const PROTOCOL_FEE_SHIFT: usize = 184;

/// Event topics the adapter subscribes to on the `PoolManager`.
pub fn event_topics() -> Vec<B256> {
    vec![
        Swap::SIGNATURE_HASH,
        ModifyLiquidity::SIGNATURE_HASH,
        ProtocolFeeUpdated::SIGNATURE_HASH,
    ]
}

/// `PoolManager` slot where `_pools[pool_id]` starts (its `slot0`).
pub fn pool_state_slot(pool_id: B256) -> U256 {
    let mut preimage = [0u8; 64];
    preimage[..32].copy_from_slice(pool_id.as_slice());
    preimage[32..].copy_from_slice(&U256::from(POOLS_SLOT).to_be_bytes::<32>());
    keccak256(preimage).into()
}

/// `PoolManager` slot of `protocolFeesAccrued[currency]`.
pub fn protocol_fees_accrued_slot(currency: Address) -> U256 {
    let mut preimage = [0u8; 64];
    preimage[12..32].copy_from_slice(currency.as_slice());
    preimage[32..].copy_from_slice(&U256::from(PROTOCOL_FEES_ACCRUED_SLOT).to_be_bytes::<32>());
    keccak256(preimage).into()
}

/// The pool's `Pool.State` expressed as a V3-style layout inside the `PoolManager`.
pub fn storage_layout(pool_id: B256, tick_spacing: i32) -> V3StorageLayout {
    let base = pool_state_slot(pool_id);
    V3StorageLayout::new(
        base,
        base + U256::from(LIQUIDITY_OFFSET),
        base + U256::from(TICKS_OFFSET),
        base + U256::from(TICK_BITMAP_OFFSET),
        tick_spacing,
    )
}

/// The three storage keys of `ticks[tick]` for a pool with `layout`.
pub fn tick_info_slots(layout: &V3StorageLayout, tick: i32) -> [U256; TICK_INFO_WORDS] {
    let [word0, word1, word2, _] =
        v3_tick_info_storage_keys_with_base(tick, layout.ticks_base_slot);
    [word0, word1, word2]
}

/// A V4 registration resolved against its metadata, with every invariant checked.
#[derive(Clone, Debug)]
pub struct ResolvedV4Pool {
    /// The `PoolManager` holding the pool.
    pub pool_manager: Address,
    /// The pool id (`keccak256(abi.encode(PoolKey))`).
    pub pool_id: B256,
    /// `PoolKey.currency0`.
    pub currency0: Address,
    /// `PoolKey.currency1`.
    pub currency1: Address,
    /// `PoolKey.fee`.
    pub fee: u32,
    /// `PoolKey.tickSpacing`.
    pub tick_spacing: i32,
    /// The pool's storage layout inside the `PoolManager`.
    pub layout: V3StorageLayout,
}

impl ResolvedV4Pool {
    /// Resolve `pool`, failing when the key, metadata or hooks are unusable.
    pub fn resolve(pool: &PoolRegistration) -> Result<Self, &'static str> {
        let PoolKey::UniswapV4(pool_id) = pool.key else {
            return Err("Uniswap V4 pool key");
        };
        let ProtocolMetadata::UniswapV4(metadata) = &pool.metadata else {
            return Err("Uniswap V4 metadata");
        };
        Self::from_metadata(pool_id, metadata)
    }

    fn from_metadata(pool_id: B256, metadata: &UniswapV4Metadata) -> Result<Self, &'static str> {
        if !metadata.hooks.is_zero() {
            return Err("Uniswap V4 pools with hooks are unsupported");
        }
        let pool_manager = metadata.pool_manager.ok_or("Uniswap V4 pool manager")?;
        let tick_spacing = metadata
            .tick_spacing
            .filter(|spacing| *spacing > 0)
            .ok_or("Uniswap V4 positive tick spacing")?;
        if metadata.pool_id() != Some(pool_id) {
            return Err("Uniswap V4 pool id does not match the pool key metadata");
        }
        Ok(Self {
            pool_manager,
            pool_id,
            currency0: metadata.currency0.ok_or("Uniswap V4 currency0")?,
            currency1: metadata.currency1.ok_or("Uniswap V4 currency1")?,
            fee: metadata.fee.ok_or("Uniswap V4 fee")?,
            tick_spacing,
            layout: storage_layout(pool_id, tick_spacing),
        })
    }

    /// `slot0`, both fee-growth globals, `liquidity` and both currencies'
    /// `protocolFeesAccrued` cells: every non-tick cell a swap reads.
    pub fn static_slots(&self) -> Vec<U256> {
        let base = self.layout.slot0_slot;
        vec![
            base,
            base + U256::from(FEE_GROWTH_GLOBAL0_OFFSET),
            base + U256::from(FEE_GROWTH_GLOBAL1_OFFSET),
            self.layout.liquidity_slot,
            protocol_fees_accrued_slot(self.currency0),
            protocol_fees_accrued_slot(self.currency1),
        ]
    }

    /// The one-shot full-sync spec over the pool's whole tick bitmap.
    pub fn sync_spec(&self) -> V3SyncSpec {
        V3SyncSpec::uniswap_v4(self.layout, self.static_slots())
    }

    fn bitmap_slot(&self, tick: i32) -> (U256, usize) {
        let compressed = tick.div_euclid(self.tick_spacing);
        let word = v3_word_position(tick, self.tick_spacing);
        let bit = compressed.rem_euclid(256) as usize;
        (
            v3_tick_bitmap_storage_key_with_base(word, self.layout.tick_bitmap_base_slot),
            bit,
        )
    }
}

fn v4_metadata(pool: &PoolRegistration) -> Option<&UniswapV4Metadata> {
    match &pool.metadata {
        ProtocolMetadata::UniswapV4(metadata) => Some(metadata),
        _ => None,
    }
}

/// Adapter for hookless Uniswap V4 pools.
#[derive(Clone, Debug, Default)]
pub struct UniswapV4Adapter {
    _private: (),
}

impl AmmAdapter for UniswapV4Adapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::UniswapV4
    }

    fn event_sources(&self, pool: &PoolRegistration) -> Vec<EventSource> {
        let Ok(resolved) = ResolvedV4Pool::resolve(pool) else {
            return Vec::new();
        };
        vec![
            EventSource::indexed_bytes32(resolved.pool_manager, event_topics(), 1)
                .with_indexed_topics([vec![resolved.pool_id], Vec::new(), Vec::new()]),
        ]
    }

    /// Routes by the indexed pool id in O(1) instead of scanning every pool
    /// sharing the `PoolManager`.
    fn route_log(&self, log: &Log, registry: &AdapterRegistry) -> Option<PoolKey> {
        let topics = log.topics();
        if !event_topics().contains(topics.first()?) {
            return None;
        }
        let key = PoolKey::UniswapV4(*topics.get(1)?);
        let pool = registry.pool(&key)?;
        (v4_metadata(pool)?.pool_manager == Some(log.address)).then_some(key)
    }

    fn state_dependencies(&self, pool: &PoolRegistration) -> PoolStateDependencies {
        let Ok(resolved) = ResolvedV4Pool::resolve(pool) else {
            return PoolStateDependencies::default();
        };
        let warmed = v4_metadata(pool)
            .map(|metadata| metadata.warmed_slots.clone())
            .filter(|slots| !slots.is_empty())
            .unwrap_or_else(|| resolved.static_slots());
        PoolStateDependencies::default()
            .with_associated_addresses([resolved.pool_manager])
            .with_slots(
                warmed
                    .into_iter()
                    .map(|slot| StateSlot::new(resolved.pool_manager, slot)),
            )
    }

    fn allows_slot_patch(&self, pool: &PoolRegistration, address: Address, _slot: U256) -> bool {
        ResolvedV4Pool::resolve(pool).is_ok_and(|resolved| resolved.pool_manager == address)
    }

    fn record_patched_slots(&self, pool: &mut PoolRegistration, slots: &BTreeSet<(Address, U256)>) {
        let Ok(resolved) = ResolvedV4Pool::resolve(pool) else {
            return;
        };
        let pool_slots = slots.iter().filter_map(|(slot_address, slot)| {
            (*slot_address == resolved.pool_manager).then_some(*slot)
        });
        if let ProtocolMetadata::UniswapV4(metadata) = &mut pool.metadata {
            metadata.warmed_slots.extend(pool_slots);
            metadata.warmed_slots.sort_unstable();
            metadata.warmed_slots.dedup();
        }
    }

    fn cold_start_planner(
        &self,
        pool: &PoolRegistration,
        policy: ColdStartPolicy,
    ) -> Result<Box<dyn AdapterColdStartPlanner>, UnsupportedReason> {
        let resolved = ResolvedV4Pool::resolve(pool).map_err(UnsupportedReason::MissingMetadata)?;
        let radius = v4_metadata(pool)
            .and_then(|metadata| metadata.warm_word_radius)
            .unwrap_or(V3_TICK_WORD_RADIUS);
        Ok(Box::new(UniswapV4ColdStartPlanner::new(
            resolved, policy, radius,
        )))
    }

    fn verified_code_targets(&self, pool: &PoolRegistration) -> Vec<Address> {
        let Ok(resolved) = ResolvedV4Pool::resolve(pool) else {
            return Vec::new();
        };
        std::iter::once(resolved.pool_manager)
            .chain(v4_metadata(pool).and_then(|metadata| metadata.quoter))
            .collect()
    }

    fn decode_event(
        &self,
        pool: &PoolRegistration,
        log: &Log,
        view: &dyn StateView,
    ) -> AdapterEventResult {
        let Some(topic0) = log.topics().first().copied() else {
            return AdapterEventResult::ignored();
        };
        if !event_topics().contains(&topic0) {
            return AdapterEventResult::ignored();
        }
        let resolved = match ResolvedV4Pool::resolve(pool) {
            Ok(resolved) => resolved,
            Err(reason) => {
                return AdapterEventResult::error(AdapterEventError::Unsupported(
                    UnsupportedReason::MissingMetadata(reason),
                ));
            }
        };
        if log.address != resolved.pool_manager || log.topics().get(1) != Some(&resolved.pool_id) {
            return AdapterEventResult::ignored();
        }

        if topic0 == Swap::SIGNATURE_HASH {
            decode_swap(pool, &resolved, log)
        } else if topic0 == ModifyLiquidity::SIGNATURE_HASH {
            decode_modify_liquidity(pool, &resolved, log, view)
        } else {
            decode_protocol_fee(pool, &resolved, log)
        }
    }

    fn after_apply(
        &self,
        _pool: &PoolRegistration,
        _event: &AdapterEvent,
        diff: &StateDiff,
    ) -> RepairAction {
        let slots: Vec<(Address, U256)> = diff
            .skipped_masks
            .iter()
            .map(|skipped| (skipped.address, skipped.slot))
            .chain(
                diff.skipped
                    .iter()
                    .map(|skipped| (skipped.address, skipped.slot)),
            )
            .collect();
        if slots.is_empty() {
            RepairAction::None
        } else {
            RepairAction::VerifySlots(slots)
        }
    }

    /// Quote via `V4Quoter.quoteExactInputSingle((poolKey, zeroForOne,
    /// exactAmount, hookData = ""))`.
    ///
    /// `token_in` / `token_out` may name the pool's currencies or, for a native
    /// currency, the configured [`UniswapV4Metadata::wrapped_native`].
    fn simulate_swap(
        &self,
        pool: &PoolRegistration,
        cache: &mut dyn AdapterCache,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        config: &SimConfig,
    ) -> Result<SwapQuote, SimError> {
        let resolved = ResolvedV4Pool::resolve(pool).map_err(SimError::MissingMetadata)?;
        let metadata = v4_metadata(pool).ok_or(SimError::MissingMetadata("Uniswap V4 metadata"))?;
        let currency_in = metadata
            .currency_of(token_in)
            .ok_or_else(|| SimError::Custom(format!("token {token_in} is not in the V4 pool")))?;
        let currency_out = metadata
            .currency_of(token_out)
            .ok_or_else(|| SimError::Custom(format!("token {token_out} is not in the V4 pool")))?;
        if currency_in == currency_out {
            return Err(SimError::Custom(
                "Uniswap V4 swap needs two distinct currencies".to_owned(),
            ));
        }
        let exact_amount = u128::try_from(amount_in)
            .map_err(|_| SimError::Custom("Uniswap V4 amount exceeds uint128".to_owned()))?;
        let tick_spacing = I24::try_from(resolved.tick_spacing)
            .map_err(|_| SimError::Custom("Uniswap V4 tick spacing exceeds int24".to_owned()))?;

        let calldata = quoteExactInputSingleCall {
            params: abi::QuoteExactSingleParams {
                poolKey: abi::PoolKey {
                    currency0: resolved.currency0,
                    currency1: resolved.currency1,
                    fee: U24::from(resolved.fee),
                    tickSpacing: tick_spacing,
                    hooks: Address::ZERO,
                },
                zeroForOne: currency_in == resolved.currency0,
                exactAmount: exact_amount,
                hookData: Bytes::new(),
            },
        }
        .abi_encode();
        let output = quote_via_call_from(
            cache,
            config.from,
            metadata.quote_target(config),
            Bytes::from(calldata),
        )?;
        let amount_out = quoteExactInputSingleCall::abi_decode_returns_validate(&output)
            .map_err(|_| SimError::MalformedOutput("quoteExactInputSingle return"))?
            .amountOut;
        Ok(SwapQuote::new(amount_out))
    }
}

fn event(
    pool: &PoolRegistration,
    resolved: &ResolvedV4Pool,
    topic0: B256,
    kind: AdapterEventKind,
    quality: UpdateQuality,
) -> AdapterEvent {
    AdapterEvent::new(
        pool.key.clone(),
        resolved.pool_manager,
        topic0,
        kind,
        quality,
    )
}

fn low_bits(bits: usize) -> U256 {
    (U256::from(1) << bits) - U256::from(1)
}

fn int24_bits(value: i32) -> U256 {
    U256::from((value as u32) & 0x00ff_ffff)
}

fn decode_swap(
    pool: &PoolRegistration,
    resolved: &ResolvedV4Pool,
    log: &Log,
) -> AdapterEventResult {
    let Ok(swap) = Swap::decode_log_data_validate(&log.data) else {
        return AdapterEventResult::error(AdapterEventError::MalformedLog(
            "malformed Uniswap V4 Swap log",
        ));
    };
    let price_and_tick =
        U256::from(swap.sqrtPriceX96) | (int24_bits(swap.tick.as_i32()) << TICK_SHIFT);
    let updates = [
        StateUpdate::slot_masked(
            resolved.pool_manager,
            resolved.layout.slot0_slot,
            low_bits(PROTOCOL_FEE_SHIFT),
            price_and_tick,
        ),
        StateUpdate::slot(
            resolved.pool_manager,
            resolved.layout.liquidity_slot,
            U256::from(swap.liquidity),
        ),
    ];
    AdapterEventResult::event(
        event(
            pool,
            resolved,
            Swap::SIGNATURE_HASH,
            AdapterEventKind::Swap,
            UpdateQuality::ExactIfApplied,
        )
        .with_updates(updates),
    )
}

fn decode_protocol_fee(
    pool: &PoolRegistration,
    resolved: &ResolvedV4Pool,
    log: &Log,
) -> AdapterEventResult {
    let Ok(update) = ProtocolFeeUpdated::decode_log_data_validate(&log.data) else {
        return AdapterEventResult::error(AdapterEventError::MalformedLog(
            "malformed Uniswap V4 ProtocolFeeUpdated log",
        ));
    };
    let protocol_fee = U256::from(update.protocolFee.to::<u32>()) << PROTOCOL_FEE_SHIFT;
    AdapterEventResult::event(
        event(
            pool,
            resolved,
            ProtocolFeeUpdated::SIGNATURE_HASH,
            AdapterEventKind::Unknown,
            UpdateQuality::ExactIfApplied,
        )
        .with_updates([StateUpdate::slot_masked(
            resolved.pool_manager,
            resolved.layout.slot0_slot,
            low_bits(24) << PROTOCOL_FEE_SHIFT,
            protocol_fee,
        )]),
    )
}

/// Why a `ModifyLiquidity` transition could not be derived from resident state.
#[derive(Debug)]
struct ParentMissing;

/// One boundary tick of a `ModifyLiquidity`: its tick-info writes and, when
/// its `liquidityGross` crosses zero inside a resident bitmap word, the bit to flip.
struct TickTransition {
    updates: Vec<StateUpdate>,
    flip: Option<BitmapFlip>,
}

struct BitmapFlip {
    slot: U256,
    word: U256,
    bit: usize,
}

fn decode_modify_liquidity(
    pool: &PoolRegistration,
    resolved: &ResolvedV4Pool,
    log: &Log,
    view: &dyn StateView,
) -> AdapterEventResult {
    let Ok(modify) = ModifyLiquidity::decode_log_data_validate(&log.data) else {
        return AdapterEventResult::error(AdapterEventError::MalformedLog(
            "malformed Uniswap V4 ModifyLiquidity log",
        ));
    };
    let Ok(delta) = i128::try_from(modify.liquidityDelta) else {
        return AdapterEventResult::error(AdapterEventError::MalformedLog(
            "Uniswap V4 liquidityDelta exceeds int128",
        ));
    };
    let kind = if delta.is_negative() {
        AdapterEventKind::LiquidityRemoved
    } else {
        AdapterEventKind::LiquidityAdded
    };
    let topic0 = ModifyLiquidity::SIGNATURE_HASH;
    if delta == 0 {
        return AdapterEventResult::event(event(
            pool,
            resolved,
            topic0,
            kind,
            UpdateQuality::Ignored,
        ));
    }
    let (tick_lower, tick_upper) = (modify.tickLower.as_i32(), modify.tickUpper.as_i32());

    match modify_liquidity_updates(resolved, view, tick_lower, tick_upper, delta) {
        Ok(updates) => AdapterEventResult::event(
            event(pool, resolved, topic0, kind, UpdateQuality::Exact).with_updates(updates),
        ),
        Err(ParentMissing) => AdapterEventResult::event(
            event(pool, resolved, topic0, kind, UpdateQuality::RequiresRepair).with_repair(
                RepairAction::VerifySlots(modify_liquidity_surface(
                    resolved, tick_lower, tick_upper,
                )),
            ),
        ),
    }
}

/// Every cell a `ModifyLiquidity` over `[tick_lower, tick_upper)` can change on the quote surface.
fn modify_liquidity_surface(
    resolved: &ResolvedV4Pool,
    tick_lower: i32,
    tick_upper: i32,
) -> Vec<(Address, U256)> {
    [tick_lower, tick_upper]
        .into_iter()
        .flat_map(|tick| {
            tick_info_slots(&resolved.layout, tick)
                .into_iter()
                .chain([resolved.bitmap_slot(tick).0])
        })
        .chain([resolved.layout.slot0_slot, resolved.layout.liquidity_slot])
        .map(|slot| (resolved.pool_manager, slot))
        .collect()
}

fn modify_liquidity_updates(
    resolved: &ResolvedV4Pool,
    view: &dyn StateView,
    tick_lower: i32,
    tick_upper: i32,
    delta: i128,
) -> Result<Vec<StateUpdate>, ParentMissing> {
    let manager = resolved.pool_manager;
    let slot0 = view
        .storage(manager, resolved.layout.slot0_slot)
        .ok_or(ParentMissing)?;
    let current_tick = int24_from_word(slot0 >> TICK_SHIFT);

    let lower = tick_transition(resolved, view, tick_lower, current_tick, delta, false)?;
    let upper = tick_transition(resolved, view, tick_upper, current_tick, delta, true)?;
    let flips: Vec<BitmapFlip> = [lower.flip, upper.flip].into_iter().flatten().collect();
    let mut updates: Vec<StateUpdate> = lower.updates.into_iter().chain(upper.updates).collect();
    updates.extend(bitmap_writes(manager, &flips));

    if (tick_lower..tick_upper).contains(&current_tick) {
        let liquidity = view
            .storage(manager, resolved.layout.liquidity_slot)
            .ok_or(ParentMissing)?;
        let liquidity = add_delta(low_u128(liquidity), delta).ok_or(ParentMissing)?;
        updates.push(StateUpdate::slot(
            manager,
            resolved.layout.liquidity_slot,
            U256::from(liquidity),
        ));
    }
    Ok(updates)
}

/// Both boundary ticks can flip a bit in the same bitmap word, so flips are
/// combined per word on top of its resident value.
fn bitmap_writes(manager: Address, flips: &[BitmapFlip]) -> Vec<StateUpdate> {
    let mut words: Vec<(U256, U256)> = Vec::new();
    for flip in flips {
        let bit = U256::from(1) << flip.bit;
        match words.iter_mut().find(|(slot, _)| *slot == flip.slot) {
            Some((_, word)) => *word ^= bit,
            None => words.push((flip.slot, flip.word ^ bit)),
        }
    }
    words
        .into_iter()
        .map(|(slot, word)| StateUpdate::slot(manager, slot, word))
        .collect()
}

fn tick_transition(
    resolved: &ResolvedV4Pool,
    view: &dyn StateView,
    tick: i32,
    current_tick: i32,
    delta: i128,
    upper: bool,
) -> Result<TickTransition, ParentMissing> {
    let manager = resolved.pool_manager;
    let [word0_slot, fee0_slot, fee1_slot] = tick_info_slots(&resolved.layout, tick);
    let (bitmap_slot, bit) = resolved.bitmap_slot(tick);
    let bitmap = view.storage(manager, bitmap_slot);
    let initialized = bitmap.map(|word| word.bit(bit));
    let word0 = match (view.storage(manager, word0_slot), initialized) {
        (Some(word0), _) => word0,
        (None, Some(false)) => U256::ZERO,
        (None, Some(true)) => return Err(ParentMissing),
        // Neither the tick nor its bitmap word is resident: nothing about it can go stale.
        (None, None) => {
            return Ok(TickTransition {
                updates: Vec::new(),
                flip: None,
            });
        }
    };

    let gross_before = low_u128(word0);
    let net_before = low_u128(word0 >> 128usize) as i128;
    let gross_after = add_delta(gross_before, delta).ok_or(ParentMissing)?;
    let net_after = if upper {
        net_before.checked_sub(delta)
    } else {
        net_before.checked_add(delta)
    }
    .ok_or(ParentMissing)?;
    let flipped = (gross_before == 0) != (gross_after == 0);

    let mut updates = Vec::new();
    if gross_after == 0 {
        updates.extend(
            [word0_slot, fee0_slot, fee1_slot]
                .map(|slot| StateUpdate::slot(manager, slot, U256::ZERO)),
        );
    } else {
        updates.push(StateUpdate::slot(
            manager,
            word0_slot,
            pack_gross_net(gross_after, net_after),
        ));
        if gross_before == 0 {
            let below = tick <= current_tick;
            let outside = |offset: u64| {
                below
                    .then(|| view.storage(manager, resolved.layout.slot0_slot + U256::from(offset)))
                    .flatten()
                    .unwrap_or(U256::ZERO)
            };
            updates.push(StateUpdate::slot(
                manager,
                fee0_slot,
                outside(FEE_GROWTH_GLOBAL0_OFFSET),
            ));
            updates.push(StateUpdate::slot(
                manager,
                fee1_slot,
                outside(FEE_GROWTH_GLOBAL1_OFFSET),
            ));
        }
    }
    let flip = bitmap.filter(|_| flipped).map(|word| BitmapFlip {
        slot: bitmap_slot,
        word,
        bit,
    });
    Ok(TickTransition { updates, flip })
}

fn add_delta(value: u128, delta: i128) -> Option<u128> {
    if delta.is_negative() {
        value.checked_sub(delta.unsigned_abs())
    } else {
        value.checked_add(delta as u128)
    }
}

fn low_u128(word: U256) -> u128 {
    (word & low_bits(128)).to::<u128>()
}

fn pack_gross_net(gross: u128, net: i128) -> U256 {
    U256::from(gross) | (U256::from(net as u128) << 128)
}

fn int24_from_word(word: U256) -> i32 {
    let raw = (word & U256::from(0x00ff_ffffu32)).to::<u32>();
    ((raw << 8) as i32) >> 8
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Statics,
    Bitmap,
    Ticks,
}

/// Three verify rounds: the statics, the bitmap words within `radius` of the
/// current tick, then all three words of every initialized tick in them.
struct UniswapV4ColdStartPlanner {
    pool: ResolvedV4Pool,
    policy: ColdStartPolicy,
    radius: i16,
    phase: Phase,
    window: Vec<(i16, U256)>,
    verified: Vec<(Address, U256)>,
    changed: Vec<SlotChange>,
    proven_zero: Vec<(Address, U256)>,
    failed: Vec<(Address, U256)>,
    deferred: Vec<DeferredWork>,
    slot0_cold: bool,
}

impl UniswapV4ColdStartPlanner {
    fn new(pool: ResolvedV4Pool, policy: ColdStartPolicy, radius: i16) -> Self {
        Self {
            pool,
            policy,
            radius,
            phase: Phase::Statics,
            window: Vec::new(),
            verified: Vec::new(),
            changed: Vec::new(),
            proven_zero: Vec::new(),
            failed: Vec::new(),
            deferred: Vec::new(),
            slot0_cold: false,
        }
    }

    fn manager(&self) -> Address {
        self.pool.pool_manager
    }

    fn plan(&mut self, slots: Vec<U256>) -> ColdStartPlan {
        let manager = self.manager();
        let verify: Vec<(Address, U256)> = slots.into_iter().map(|slot| (manager, slot)).collect();
        self.verified.extend_from_slice(&verify);
        ColdStartPlan {
            verify,
            ..Default::default()
        }
    }

    fn window_around(&self, tick: i32) -> Vec<(i16, U256)> {
        let spacing = self.pool.tick_spacing;
        let radius = i32::from(self.radius.max(0));
        let current = i32::from(v3_word_position(tick, spacing));
        let lowest = i32::from(v3_word_position(V3_MIN_TICK, spacing));
        let highest = i32::from(v3_word_position(V3_MAX_TICK, spacing));
        ((current - radius).max(lowest)..=(current + radius).min(highest))
            .map(|word| {
                let word = word as i16;
                (
                    word,
                    v3_tick_bitmap_storage_key_with_base(
                        word,
                        self.pool.layout.tick_bitmap_base_slot,
                    ),
                )
            })
            .collect()
    }

    fn fetched(
        &self,
        results: &ColdStartResults,
        state: &dyn StateView,
        slot: U256,
    ) -> Option<U256> {
        let manager = self.manager();
        results
            .fetched
            .iter()
            .find(|outcome| outcome.address == manager && outcome.slot == slot)
            .and_then(|outcome| match &outcome.fetch {
                SlotFetch::Value(value) => Some(*value),
                SlotFetch::Zero => Some(U256::ZERO),
                _ => None,
            })
            .or_else(|| state.storage(manager, slot))
    }

    fn initialized_ticks(&self, word: i16, bitmap: U256) -> impl Iterator<Item = i32> + '_ {
        (0..256i32)
            .filter(move |bit| bitmap.bit(*bit as usize))
            .map(move |bit| (i32::from(word) * 256 + bit) * self.pool.tick_spacing)
            .filter(|tick| (V3_MIN_TICK..=V3_MAX_TICK).contains(tick))
    }
}

impl AdapterColdStartPlanner for UniswapV4ColdStartPlanner {
    fn initial_plan(&mut self, _state: &dyn StateView) -> ColdStartPlan {
        let statics = self.pool.static_slots();
        self.plan(statics)
    }

    fn on_results(&mut self, results: &ColdStartResults, state: &dyn StateView) -> ColdStartStep {
        self.changed.extend(results.verified.iter().cloned());
        self.proven_zero.extend(
            results
                .fetched
                .iter()
                .filter(|outcome| matches!(outcome.fetch, SlotFetch::Zero))
                .map(|outcome| (outcome.address, outcome.slot)),
        );
        self.failed.extend(
            results
                .fetched
                .iter()
                .filter(|outcome| {
                    matches!(
                        outcome.fetch,
                        SlotFetch::FetchFailed { .. } | SlotFetch::NotAttempted
                    )
                })
                .map(|outcome| (outcome.address, outcome.slot)),
        );
        if !self.failed.is_empty() {
            return ColdStartStep::Done;
        }

        match self.phase {
            Phase::Statics => {
                let slot0 = results
                    .fetched
                    .iter()
                    .find(|outcome| outcome.slot == self.pool.layout.slot0_slot)
                    .and_then(|outcome| match outcome.fetch {
                        SlotFetch::Value(value) => Some(value),
                        _ => None,
                    });
                let Some(slot0) = slot0 else {
                    self.slot0_cold = true;
                    return ColdStartStep::Done;
                };
                self.window = self.window_around(int24_from_word(slot0 >> TICK_SHIFT));
                let bitmap_slots: Vec<U256> = self.window.iter().map(|(_, slot)| *slot).collect();
                match self.policy {
                    ColdStartPolicy::Strict | ColdStartPolicy::Eager => {
                        self.phase = Phase::Bitmap;
                        ColdStartStep::Continue(self.plan(bitmap_slots))
                    }
                    ColdStartPolicy::HotSlotsOnly => ColdStartStep::Done,
                    ColdStartPolicy::Lazy => {
                        let manager = self.manager();
                        self.deferred.push(DeferredWork::VerifySlots(
                            bitmap_slots
                                .into_iter()
                                .map(|slot| (manager, slot))
                                .collect(),
                        ));
                        ColdStartStep::Done
                    }
                }
            }
            Phase::Bitmap => {
                let words: Vec<(i16, Option<U256>)> = self
                    .window
                    .iter()
                    .map(|(word, slot)| (*word, self.fetched(results, state, *slot)))
                    .collect();
                if let Some(missing) = words.iter().position(|(_, bitmap)| bitmap.is_none()) {
                    self.failed.push((self.manager(), self.window[missing].1));
                    return ColdStartStep::Done;
                }
                let tick_slots: Vec<U256> = words
                    .into_iter()
                    .flat_map(|(word, bitmap)| {
                        self.initialized_ticks(word, bitmap.unwrap_or_default())
                            .collect::<Vec<_>>()
                    })
                    .flat_map(|tick| tick_info_slots(&self.pool.layout, tick))
                    .collect();
                if tick_slots.is_empty() {
                    return ColdStartStep::Done;
                }
                self.phase = Phase::Ticks;
                ColdStartStep::Continue(self.plan(tick_slots))
            }
            Phase::Ticks => ColdStartStep::Done,
        }
    }

    fn materialization_updates(&self) -> Vec<StateUpdate> {
        if self.slot0_cold {
            return Vec::new();
        }
        self.proven_zero
            .iter()
            .map(|(address, slot)| StateUpdate::slot(*address, *slot, U256::ZERO))
            .collect()
    }

    fn finish(
        &mut self,
        pool: &mut PoolRegistration,
        _report: &ColdStartRunReport,
    ) -> ColdStartOutcome {
        let mut report = ColdStartReport::new(pool.key.clone(), self.policy);
        report.verified_slots = self.verified.clone();
        report.changed_slots = self.changed.clone();

        let repair = if self.slot0_cold {
            Some(vec![(self.manager(), self.pool.layout.slot0_slot)])
        } else if !self.failed.is_empty() {
            Some(self.failed.clone())
        } else {
            None
        };
        if let Some(slots) = repair {
            report.status = PoolStatus::Degraded;
            pool.status = PoolStatus::Degraded;
            return ColdStartOutcome::NeedsRepair(report, RepairAction::VerifySlots(slots));
        }

        record_warmed_slots(pool, self.manager(), &self.verified);
        pool.status = PoolStatus::Ready;
        report.status = PoolStatus::Ready;
        if self.deferred.is_empty() {
            ColdStartOutcome::Ready(report)
        } else {
            report.deferred = self.deferred.clone();
            ColdStartOutcome::ReadyWithDeferred(report, self.deferred.clone())
        }
    }
}

/// Record the `PoolManager` slots in `entries` as the pool's warmed set.
pub(crate) fn record_warmed_slots(
    pool: &mut PoolRegistration,
    manager: Address,
    entries: &[(Address, U256)],
) {
    let ProtocolMetadata::UniswapV4(metadata) = &mut pool.metadata else {
        return;
    };
    let mut slots: Vec<U256> = entries
        .iter()
        .filter(|(address, _)| *address == manager)
        .map(|(_, slot)| *slot)
        .collect();
    slots.sort_unstable();
    slots.dedup();
    metadata.warmed_slots = slots;
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use alloy_primitives::{LogData, address, b256};

    use super::*;

    const MANAGER: Address = address!("000000000004444c5dc75cB358380D2e3dE08A90");
    const USDC: Address = address!("A0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    const WETH: Address = address!("C02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2");
    /// ETH/USDC 0.05 %, tick spacing 10, no hooks.
    const ETH_USDC_ID: B256 =
        b256!("21c67e77068de97969ba93d4aab21826d33ca12bb9f565d8496e8fda8a82ca27");

    fn registration() -> PoolRegistration {
        PoolRegistration::new(PoolKey::UniswapV4(ETH_USDC_ID)).with_metadata(
            ProtocolMetadata::UniswapV4(
                UniswapV4Metadata::new(MANAGER, Address::ZERO, USDC, 500, 10)
                    .with_wrapped_native(WETH),
            ),
        )
    }

    fn resolved() -> ResolvedV4Pool {
        ResolvedV4Pool::resolve(&registration()).unwrap()
    }

    #[derive(Default)]
    struct MapView(HashMap<(Address, U256), U256>);

    impl MapView {
        fn with(mut self, slot: U256, value: U256) -> Self {
            self.0.insert((MANAGER, slot), value);
            self
        }
    }

    impl StateView for MapView {
        fn storage(&self, address: Address, slot: U256) -> Option<U256> {
            self.0.get(&(address, slot)).copied()
        }
    }

    fn slot0(tick: i32) -> U256 {
        U256::from(1u64 << 40) | (int24_bits(tick) << TICK_SHIFT) | (U256::from(500) << 208)
    }

    fn log(data: LogData) -> Log {
        Log {
            address: MANAGER,
            data,
        }
    }

    fn modify_log(tick_lower: i32, tick_upper: i32, delta: i128) -> Log {
        log(ModifyLiquidity {
            id: ETH_USDC_ID,
            sender: Address::repeat_byte(0x11),
            tickLower: I24::try_from(tick_lower).unwrap(),
            tickUpper: I24::try_from(tick_upper).unwrap(),
            liquidityDelta: alloy_primitives::I256::try_from(delta).unwrap(),
            salt: B256::ZERO,
        }
        .encode_log_data())
    }

    fn slot_writes(result: &AdapterEventResult) -> HashMap<U256, U256> {
        result
            .event
            .as_ref()
            .unwrap()
            .updates
            .iter()
            .filter_map(|update| match update {
                StateUpdate::Slot { slot, value, .. } => Some((*slot, *value)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn pool_id_matches_the_mainnet_eth_usdc_pool() {
        let metadata = UniswapV4Metadata::new(MANAGER, Address::ZERO, USDC, 500, 10);
        assert_eq!(metadata.pool_id(), Some(ETH_USDC_ID));
    }

    #[test]
    fn slots_match_the_mainnet_layout() {
        assert_eq!(
            pool_state_slot(ETH_USDC_ID),
            U256::from_be_bytes(
                b256!("da8cac368d67cd2f2d8aaa5cc531768e0fa3b1d205c5c5de60da078e1f59bdfc").0
            )
        );
        let accrued = protocol_fees_accrued_slot(USDC);
        let mut preimage = [0u8; 64];
        preimage[12..32].copy_from_slice(USDC.as_slice());
        preimage[63] = 1;
        assert_eq!(accrued, U256::from_be_bytes(keccak256(preimage).0));
    }

    #[test]
    fn wrapped_native_stands_in_for_the_native_currency() {
        let pool = registration();
        assert_eq!(pool.tokens(), Some(vec![WETH, USDC]));
        let ProtocolMetadata::UniswapV4(metadata) = &pool.metadata else {
            unreachable!()
        };
        assert_eq!(metadata.currency_of(WETH), Some(Address::ZERO));
        assert_eq!(metadata.currency_of(Address::ZERO), Some(Address::ZERO));
        assert_eq!(metadata.currency_of(USDC), Some(USDC));
        assert_eq!(metadata.currency_of(Address::repeat_byte(0x99)), None);
    }

    #[test]
    fn hooked_or_mismatched_pools_fail_closed() {
        let hooked = PoolRegistration::new(PoolKey::UniswapV4(ETH_USDC_ID)).with_metadata(
            ProtocolMetadata::UniswapV4(
                UniswapV4Metadata::new(MANAGER, Address::ZERO, USDC, 500, 10)
                    .with_hooks(Address::repeat_byte(0x44)),
            ),
        );
        assert!(ResolvedV4Pool::resolve(&hooked).is_err());
        let wrong_id = PoolRegistration::new(PoolKey::UniswapV4(B256::repeat_byte(1)))
            .with_metadata(registration().metadata);
        assert!(ResolvedV4Pool::resolve(&wrong_id).is_err());
        assert!(
            UniswapV4Adapter::default()
                .cold_start_planner(&hooked, ColdStartPolicy::Eager)
                .is_err()
        );
    }

    #[test]
    fn routes_only_pool_manager_logs_of_registered_pools() {
        let mut registry = AdapterRegistry::new();
        registry.register_pool(registration()).unwrap();
        let adapter = UniswapV4Adapter::default();
        let modify = modify_log(-10, 10, 1);
        assert_eq!(
            adapter.route_log(&modify, &registry),
            Some(PoolKey::UniswapV4(ETH_USDC_ID))
        );
        let elsewhere = Log {
            address: Address::repeat_byte(0x01),
            data: modify.data.clone(),
        };
        assert_eq!(adapter.route_log(&elsewhere, &registry), None);
    }

    #[test]
    fn swap_writes_price_tick_and_liquidity_but_keeps_the_fees() {
        let pool = registration();
        let swap = log(Swap {
            id: ETH_USDC_ID,
            sender: Address::repeat_byte(0x11),
            amount0: 1,
            amount1: -1,
            sqrtPriceX96: alloy_primitives::aliases::U160::from(12345u64),
            liquidity: 777,
            tick: I24::try_from(-202_273).unwrap(),
            fee: U24::from(500),
        }
        .encode_log_data());
        let result = UniswapV4Adapter::default().decode_event(&pool, &swap, &MapView::default());
        let event = result.event.unwrap();
        assert_eq!(event.quality, UpdateQuality::ExactIfApplied);
        let StateUpdate::SlotMasked { mask, value, .. } = &event.updates[0] else {
            panic!("slot0 must be a masked write");
        };
        let fees_and_price = slot0(0) & !*mask;
        assert_eq!(fees_and_price, U256::from(500) << 208);
        assert_eq!(int24_from_word(*value >> TICK_SHIFT), -202_273);
        assert_eq!(
            event.updates[1],
            StateUpdate::slot(MANAGER, resolved().layout.liquidity_slot, U256::from(777))
        );
    }

    #[test]
    fn new_position_initializes_ticks_flips_bits_and_adds_active_liquidity() {
        let pool = resolved();
        let (lower, upper) = (-200, 300);
        let (lower_bitmap, lower_bit) = pool.bitmap_slot(lower);
        let (upper_bitmap, upper_bit) = pool.bitmap_slot(upper);
        assert_ne!(lower_bitmap, upper_bitmap);
        let fee_growth0 = U256::from(41);
        let view = MapView::default()
            .with(pool.layout.slot0_slot, slot0(5))
            .with(pool.layout.slot0_slot + U256::from(1), fee_growth0)
            .with(pool.layout.liquidity_slot, U256::from(100))
            .with(lower_bitmap, U256::ZERO)
            .with(upper_bitmap, U256::ZERO);

        let result = UniswapV4Adapter::default().decode_event(
            &registration(),
            &modify_log(lower, upper, 50),
            &view,
        );
        assert_eq!(result.event.as_ref().unwrap().quality, UpdateQuality::Exact);
        let writes = slot_writes(&result);
        let [lower0, lower_fee0, _] = tick_info_slots(&pool.layout, lower);
        let [upper0, upper_fee0, _] = tick_info_slots(&pool.layout, upper);
        assert_eq!(writes[&lower0], pack_gross_net(50, 50));
        assert_eq!(writes[&upper0], pack_gross_net(50, -50));
        assert_eq!(
            writes[&lower_fee0], fee_growth0,
            "below the price: outside = global"
        );
        assert_eq!(
            writes[&upper_fee0],
            U256::ZERO,
            "above the price: outside = 0"
        );
        assert_eq!(writes[&lower_bitmap], U256::from(1) << lower_bit);
        assert_eq!(writes[&upper_bitmap], U256::from(1) << upper_bit);
        assert_eq!(writes[&pool.layout.liquidity_slot], U256::from(150));
    }

    #[test]
    fn removing_the_last_liquidity_clears_the_ticks_and_their_bits() {
        let pool = resolved();
        let (lower, upper) = (0, 20);
        let (bitmap_slot, lower_bit) = pool.bitmap_slot(lower);
        let (_, upper_bit) = pool.bitmap_slot(upper);
        let bits = (U256::from(1) << lower_bit) | (U256::from(1) << upper_bit);
        let [lower0, lower1, lower2] = tick_info_slots(&pool.layout, lower);
        let [upper0, ..] = tick_info_slots(&pool.layout, upper);
        let view = MapView::default()
            .with(pool.layout.slot0_slot, slot0(-50))
            .with(bitmap_slot, bits)
            .with(lower0, pack_gross_net(70, 70))
            .with(lower1, U256::from(9))
            .with(upper0, pack_gross_net(70, -70));

        let result = UniswapV4Adapter::default().decode_event(
            &registration(),
            &modify_log(lower, upper, -70),
            &view,
        );
        let writes = slot_writes(&result);
        assert_eq!(writes[&lower0], U256::ZERO);
        assert_eq!(writes[&lower1], U256::ZERO);
        assert_eq!(writes[&lower2], U256::ZERO);
        assert_eq!(writes[&upper0], U256::ZERO);
        assert_eq!(
            writes[&bitmap_slot],
            U256::ZERO,
            "both flips land in one word"
        );
        assert!(
            !writes.contains_key(&pool.layout.liquidity_slot),
            "the range is above the price"
        );
    }

    #[test]
    fn a_tick_marked_initialized_without_its_info_requests_a_resync() {
        let pool = resolved();
        let (bitmap_slot, bit) = pool.bitmap_slot(-10);
        let view = MapView::default()
            .with(pool.layout.slot0_slot, slot0(0))
            .with(pool.layout.liquidity_slot, U256::from(1))
            .with(bitmap_slot, U256::from(1) << bit);

        let result = UniswapV4Adapter::default().decode_event(
            &registration(),
            &modify_log(-10, 10, 5),
            &view,
        );
        let event = result.event.unwrap();
        assert_eq!(event.quality, UpdateQuality::RequiresRepair);
        assert!(event.updates.is_empty());
        let RepairAction::VerifySlots(slots) = event.repair else {
            panic!("expected a resync");
        };
        assert!(slots.contains(&(MANAGER, tick_info_slots(&pool.layout, -10)[0])));
        assert!(slots.contains(&(MANAGER, pool.layout.liquidity_slot)));
    }

    #[test]
    fn ticks_outside_the_resident_window_are_left_alone() {
        let pool = resolved();
        let view = MapView::default()
            .with(pool.layout.slot0_slot, slot0(0))
            .with(pool.layout.liquidity_slot, U256::from(10));

        let result = UniswapV4Adapter::default().decode_event(
            &registration(),
            &modify_log(-500_000, 500_000, 5),
            &view,
        );
        let writes = slot_writes(&result);
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[&pool.layout.liquidity_slot], U256::from(15));
    }

    #[test]
    fn protocol_fee_update_rewrites_only_the_protocol_fee_bits() {
        let update = log(ProtocolFeeUpdated {
            id: ETH_USDC_ID,
            protocolFee: U24::from(0x07d07du32),
        }
        .encode_log_data());
        let result =
            UniswapV4Adapter::default().decode_event(&registration(), &update, &MapView::default());
        let StateUpdate::SlotMasked { mask, value, .. } = &result.event.unwrap().updates[0] else {
            panic!("expected a masked write");
        };
        assert_eq!(*mask, low_bits(24) << PROTOCOL_FEE_SHIFT);
        assert_eq!(*value >> PROTOCOL_FEE_SHIFT, U256::from(0x07d07du32));
    }

    #[test]
    fn cold_start_verifies_statics_window_and_three_tick_words() {
        let pool = resolved();
        let adapter = UniswapV4Adapter::default();
        let mut registration = registration();
        let mut planner = adapter
            .cold_start_planner(&registration, ColdStartPolicy::Eager)
            .unwrap();
        let view = MapView::default();

        let statics = planner.initial_plan(&view);
        assert_eq!(
            statics.verify,
            pool.static_slots()
                .into_iter()
                .map(|slot| (MANAGER, slot))
                .collect::<Vec<_>>()
        );

        let tick = -202_272;
        let outcome =
            |slot: U256, fetch: SlotFetch| super::super::SlotOutcome::new(MANAGER, slot, fetch);
        let round1 = ColdStartResults {
            fetched: statics
                .verify
                .iter()
                .map(|(_, slot)| {
                    if *slot == pool.layout.slot0_slot {
                        outcome(*slot, SlotFetch::Value(slot0(tick)))
                    } else {
                        outcome(*slot, SlotFetch::Zero)
                    }
                })
                .collect(),
            ..ColdStartResults::default()
        };
        let ColdStartStep::Continue(bitmap_plan) = planner.on_results(&round1, &view) else {
            panic!("expected the bitmap round");
        };
        assert_eq!(bitmap_plan.verify.len(), 5);

        let initialized = -202_280;
        let (word_slot, bit) = pool.bitmap_slot(initialized);
        let round2 = ColdStartResults {
            fetched: bitmap_plan
                .verify
                .iter()
                .map(|(_, slot)| {
                    if *slot == word_slot {
                        outcome(*slot, SlotFetch::Value(U256::from(1) << bit))
                    } else {
                        outcome(*slot, SlotFetch::Zero)
                    }
                })
                .collect(),
            ..ColdStartResults::default()
        };
        let ColdStartStep::Continue(tick_plan) = planner.on_results(&round2, &view) else {
            panic!("expected the tick round");
        };
        assert_eq!(
            tick_plan.verify,
            tick_info_slots(&pool.layout, initialized)
                .into_iter()
                .map(|slot| (MANAGER, slot))
                .collect::<Vec<_>>()
        );

        let round3 = ColdStartResults {
            fetched: tick_plan
                .verify
                .iter()
                .map(|(_, slot)| outcome(*slot, SlotFetch::Value(U256::from(3))))
                .collect(),
            ..ColdStartResults::default()
        };
        assert!(matches!(
            planner.on_results(&round3, &view),
            ColdStartStep::Done
        ));
        let outcome = planner.finish(&mut registration, &ColdStartRunReport::default());
        assert!(matches!(outcome, ColdStartOutcome::Ready(_)));
        assert_eq!(registration.status, PoolStatus::Ready);
        let ProtocolMetadata::UniswapV4(metadata) = &registration.metadata else {
            unreachable!()
        };
        assert_eq!(metadata.warmed_slots.len(), 6 + 5 + 3);
        assert!(
            planner
                .materialization_updates()
                .contains(&StateUpdate::slot(
                    MANAGER,
                    pool.layout.liquidity_slot,
                    U256::ZERO
                ))
        );
    }

    #[test]
    fn an_uninitialized_pool_needs_repair() {
        let mut registration = registration();
        let mut planner = UniswapV4Adapter::default()
            .cold_start_planner(&registration, ColdStartPolicy::Eager)
            .unwrap();
        let view = MapView::default();
        let plan = planner.initial_plan(&view);
        let results = ColdStartResults {
            fetched: plan
                .verify
                .iter()
                .map(|(address, slot)| {
                    super::super::SlotOutcome::new(*address, *slot, SlotFetch::Zero)
                })
                .collect(),
            ..ColdStartResults::default()
        };
        assert!(matches!(
            planner.on_results(&results, &view),
            ColdStartStep::Done
        ));
        let outcome = planner.finish(&mut registration, &ColdStartRunReport::default());
        assert!(matches!(outcome, ColdStartOutcome::NeedsRepair(..)));
        assert_eq!(registration.status, PoolStatus::Degraded);
    }
}
