//! Curve plain-pool adapter (StableSwap, StableSwap-NG, CryptoSwap v2, Tricrypto-NG).
//!
//! See [`docs/curve-adapter.md`] for the full guide. The closest analog is
//! [`BalancerV2Adapter`](super::balancer_v2::BalancerV2Adapter): a discover→verify
//! cold-start (Curve has no predictable balance-slot layout, so the planner
//! captures the SLOAD set of a `get_dy` call rather than naming slots up front)
//! and a resync-on-event reactive path (Curve events carry deltas, not absolute
//! balances, so re-verify the discovered slots instead of lossy delta math). Swap
//! simulation calls the pool's own `get_dy` — no reimplemented Curve math.
//!
//! ## Dialects ([`CurveVariant`])
//!
//! All four supported dialects are **plain pools** (self-contained `get_dy`); a
//! per-pool [`CurveVariant`] selects the `get_dy` index ABI and the event set.
//! The variant axes are independent:
//!
//! | Variant | `get_dy` indices | `TokenExchange` | Liquidity events |
//! | --- | --- | --- | --- |
//! | `StableSwap` (classic **and** NG) | `int128` | `int128` ids | fixed `uint256[N]` arrays; both 2-arg (classic) and 3-arg (NG) `RemoveLiquidityOne` |
//! | `CryptoSwap` (Curve v2, e.g. tricrypto2) | `uint256` | `uint256` ids (5-arg) | single-fee `AddLiquidity`, 3-arg `RemoveLiquidityOne` (no imbalance) |
//! | `CryptoSwapNG` (Tricrypto-NG) | `uint256` | extended 7-arg | extended 5-arg `AddLiquidity`, 6-arg `RemoveLiquidityOne`, `ClaimAdminFee` |
//!
//! StableSwap and StableSwap-NG share the `int128` quote path (they differ only
//! in the 3-arg `RemoveLiquidityOne`, routed by both). CryptoSwap v2 and
//! Tricrypto-NG share the `uint256` quote path (they differ only in events). All
//! event signatures were verified on-chain before routing.
//!
//! ## Out of scope
//!
//! Metapools and lending pools, whose `get_dy` makes external calls — the
//! `restrict_to=[pool]` discover capture would miss the base pool's slots.
//!
//! [`docs/curve-adapter.md`]: https://github.com/KaiCode2/evm-amm-state/blob/main/docs/curve-adapter.md

use super::bytecode::{AdapterCodeSeed, BytecodeTemplateError};
use super::cold_start::{
    AdapterColdStartPlanner, ColdStartCall, ColdStartCallResult, ColdStartPlan, ColdStartResults,
    ColdStartRunReport, ColdStartStep, SlotFetch,
};
use super::curve_discovery::CurvePoolFactory;
use super::factory::{FactoryConfig, PoolFactory};
use super::sim::{SimConfig, SimError, SwapQuote, get_dyCall, quote_via_call_from};
use super::{
    AdapterCache, AdapterEvent, AdapterEventContext, AdapterEventError, AdapterEventKind,
    AdapterEventResult, AdapterRegistry, AmmAdapter, ColdStartOutcome, ColdStartPolicy,
    ColdStartReport, CurveMetadata, CurveVariant, EventSource, PoolKey, PoolRegistration,
    PoolStateDependencies, PoolStatus, ProtocolId, ProtocolMetadata, RepairAction, SlotChange,
    StateSlot, StateView, UnsupportedReason, UpdateQuality,
};
use std::sync::{Arc, Mutex, OnceLock};

mod v3_oracle;

use alloy_primitives::{Address, B256, Bytes, Log, U256, keccak256};
use alloy_sol_types::{SolCall, SolEvent};

/// `sol!`-generated event bindings for topic routing (crate-internal, not
/// public API).
mod abi {
    use alloy_sol_types::sol;

    sol! {
        // Classic Curve StableSwap plain-pool events. Only the signature hashes are
        // used for topic routing; the liquidity-event payloads are not decoded (the
        // reactive path resyncs the discovered slots rather than applying deltas).
        event TokenExchange(address indexed buyer, int128 sold_id, uint256 tokens_sold, int128 bought_id, uint256 tokens_bought);
        event AddLiquidity(address indexed provider, uint256[3] token_amounts, uint256[3] fees, uint256 invariant, uint256 token_supply);
        event RemoveLiquidity(address indexed provider, uint256[3] token_amounts, uint256[3] fees, uint256 token_supply);
        event RemoveLiquidityOne(address indexed provider, uint256 token_amount, uint256 coin_amount);
        event RemoveLiquidityImbalance(address indexed provider, uint256[3] token_amounts, uint256[3] fees, uint256 invariant, uint256 token_supply);
    }

    sol! {
        // CryptoSwap (Curve v2, e.g. tricrypto2) events. Namespaced under an interface
        // so the generated types don't collide with the StableSwap ones above. All
        // signatures verified on-chain against tricrypto2 (eth_getLogs topic0 histogram).
        // Only `TokenExchange` is decode-validated before emitting a Swap; the
        // liquidity events route on topic only (the reactive path resyncs discovered
        // slots, not deltas). Arities are derived from n_coins at routing time; these
        // N=3 decls are the `#[cfg(test)]` reference for the derived hashes.
        //
        // `RemoveLiquidityOne` here is the **3-arg** form (token_amount, coin_index,
        // coin_amount) — emitted by BOTH CryptoSwap v2 AND StableSwap-NG (classic
        // StableSwap uses the 2-arg form above), so the StableSwap routing reuses this
        // hash. CryptoSwap v2 has no RemoveLiquidityImbalance.
        interface CurveCryptoSwapEvents {
            event TokenExchange(address indexed buyer, uint256 sold_id, uint256 tokens_sold, uint256 bought_id, uint256 tokens_bought);
            event AddLiquidity(address indexed provider, uint256[3] token_amounts, uint256 fee, uint256 token_supply);
            event RemoveLiquidity(address indexed provider, uint256[3] token_amounts, uint256 token_supply);
            event RemoveLiquidityOne(address indexed provider, uint256 token_amount, uint256 coin_index, uint256 coin_amount);
        }
    }

    sol! {
        // Tricrypto-NG (Curve's newest crypto pools) events — EXTENDED forms with
        // extra `fee`/`packed_price_scale` fields, so their signature hashes differ
        // from CryptoSwap v2's. All verified on-chain against tricryptoUSDC + USDT
        // (eth_getLogs topic0 histogram). `RemoveLiquidity` is identical to v2 (so it
        // reuses `CurveCryptoSwapEvents::RemoveLiquidity`). `ClaimAdminFee` is routed
        // because `claim_admin_fees` can update D/price_scale (the crypto read-set).
        // Arities are derived from n_coins at routing time; these N=3 decls are the
        // `#[cfg(test)]` reference + the TokenExchange decode-validation type.
        interface CurveTricryptoNgEvents {
            event TokenExchange(address indexed buyer, uint256 sold_id, uint256 tokens_sold, uint256 bought_id, uint256 tokens_bought, uint256 fee, uint256 packed_price_scale);
            event AddLiquidity(address indexed provider, uint256[3] token_amounts, uint256 fee, uint256 token_supply, uint256 packed_price_scale);
            event RemoveLiquidityOne(address indexed provider, uint256 token_amount, uint256 coin_index, uint256 coin_amount, uint256 approx_fee, uint256 packed_price_scale);
            event ClaimAdminFee(address indexed admin, uint256 tokens);
        }
    }
}
use abi::{CurveCryptoSwapEvents, CurveTricryptoNgEvents, RemoveLiquidityOne, TokenExchange};

mod balance_abi {
    alloy_sol_types::sol! {
        function balances(uint256 i) external view returns (uint256);
    }
}

/// Getters of the amplification ramp. `get_dy` reads the `initial_*` values only while a
/// ramp runs, so a read-set traced outside a ramp misses them; reading them directly
/// captures their slots for every dialect (a getter a pool lacks reverts and is skipped).
const RAMP_GETTERS: [&str; 8] = [
    "initial_A()",
    "future_A()",
    "initial_A_time()",
    "future_A_time()",
    "initial_A_gamma()",
    "future_A_gamma()",
    "initial_A_gamma_time()",
    "future_A_gamma_time()",
];

/// Ramp start and stop events of StableSwap (`RampA`, 2-arg `StopRampA`) and CryptoSwap
/// (`RampAgamma`, 3-arg `StopRampA`); each rewrites the ramp slots.
fn ramp_topics() -> [B256; 4] {
    [
        keccak256("RampA(uint256,uint256,uint256,uint256)"),
        keccak256("StopRampA(uint256,uint256)"),
        keccak256("RampAgamma(uint256,uint256,uint256,uint256,uint256,uint256)"),
        keccak256("StopRampA(uint256,uint256,uint256)"),
    ]
}

/// The `dx` amounts every cold-start discover pair is probed with.
///
/// `get_dy` SLOADs the full balance set + amplification + fee unconditionally,
/// so any non-reverting `dx` captures the same read-set; the read-sets of all
/// successful probes are unioned. Nonzero amounts avoid the `dx == 0` path some
/// StableSwap builds short-circuit. One amount is not enough: CryptoSwap pools
/// revert below a pool-specific minimum (a Tricrypto-NG pool of 18-decimal
/// coins reverts on 1e6 wei for every pair), while a large `dx` can exceed a
/// thin pool or an 8-decimal coin.
const DISCOVER_DXS: [U256; 3] = [
    U256::from_limbs([1_000_000, 0, 0, 0]),
    U256::from_limbs([1_000_000_000_000, 0, 0, 0]),
    U256::from_limbs([1_000_000_000_000_000_000, 0, 0, 0]),
];

/// Adapter for Curve StableSwap plain pools (slice 1).
#[derive(Clone, Debug, Default)]
pub struct CurveAdapter {
    _private: (),
}

/// The coin count for a registration, or 0 if not Curve metadata / unconfigured.
fn pool_n_coins(pool: &PoolRegistration) -> usize {
    match &pool.metadata {
        ProtocolMetadata::Curve(metadata) => metadata.coins.len(),
        _ => 0,
    }
}

/// The Curve dialect for a registration, defaulting to `StableSwap` when the
/// metadata is not Curve (e.g. `Unknown`) — the slice-1 / NG behavior.
fn pool_variant(pool: &PoolRegistration) -> CurveVariant {
    match &pool.metadata {
        ProtocolMetadata::Curve(metadata) => metadata.variant,
        _ => CurveVariant::StableSwap,
    }
}

/// The StableSwap `AddLiquidity` topic hash for an `n_coins`-coin pool:
/// `uint256[N]` token_amounts + `uint256[N]` fees + invariant + supply. The
/// `uint256[N]` arity IS part of the canonical signature, so the hash is
/// pool-specific; derived from `n_coins`. A `#[cfg(test)]` check asserts the N=3
/// derivation equals the `sol!`-macro `SIGNATURE_HASH`.
fn add_liquidity_topic(n_coins: usize) -> B256 {
    keccak256(
        format!("AddLiquidity(address,uint256[{n_coins}],uint256[{n_coins}],uint256,uint256)")
            .as_bytes(),
    )
}

/// The CryptoSwap (v2) `AddLiquidity` topic hash for an `n_coins`-coin pool:
/// `uint256[N]` token_amounts + a SINGLE `uint256 fee` + supply (no fees array) —
/// distinct from the StableSwap shape above.
fn crypto_add_liquidity_topic(n_coins: usize) -> B256 {
    keccak256(format!("AddLiquidity(address,uint256[{n_coins}],uint256,uint256)").as_bytes())
}

/// The Tricrypto-NG `AddLiquidity` topic hash for an `n_coins`-coin pool:
/// `uint256[N]` token_amounts + fee + token_supply + packed_price_scale (3
/// trailing scalars) — distinct from CryptoSwap v2's single-fee form.
fn crypto_ng_add_liquidity_topic(n_coins: usize) -> B256 {
    keccak256(
        format!("AddLiquidity(address,uint256[{n_coins}],uint256,uint256,uint256)").as_bytes(),
    )
}

/// Topic hashes this adapter routes for an `n_coins`-coin pool of `variant`. All
/// signatures verified on-chain (docs/curve-slice3-liquidity-events-spec.md).
///
/// **StableSwap** (classic + NG): `TokenExchange(int128…)` + the fixed-`uint256[N]`
/// liquidity events (AddLiquidity / RemoveLiquidity / RemoveLiquidityImbalance,
/// arity-derived) + `RemoveLiquidityOne` in BOTH the 2-arg (classic) and 3-arg
/// (NG) forms. A pool emits only one RemoveLiquidityOne form, so routing both is
/// harmless. `n_coins == 0` routes only the arity-independent topics.
///
/// **CryptoSwap** (Curve v2): `TokenExchange(uint256…)` + the CryptoSwap liquidity
/// events — single-fee `AddLiquidity` and fees-array-less `RemoveLiquidity` (both
/// fixed-`uint256[N]`) + the 3-arg `RemoveLiquidityOne`. (No RemoveLiquidityImbalance.)
///
/// **CryptoSwapNG** (Tricrypto-NG): the EXTENDED events — 7-arg `TokenExchange`,
/// 5-arg `AddLiquidity` (extra `packed_price_scale`), 6-arg `RemoveLiquidityOne`,
/// the shared fees-array-less `RemoveLiquidity`, and `ClaimAdminFee` (routed
/// because `claim_admin_fees` can move D/price_scale).
fn curve_event_topics(n_coins: usize, variant: CurveVariant) -> Vec<B256> {
    let mut topics = variant_event_topics(n_coins, variant);
    topics.extend(ramp_topics());
    topics
}

fn variant_event_topics(n_coins: usize, variant: CurveVariant) -> Vec<B256> {
    // 3-arg RemoveLiquidityOne (token_amount, coin_index, coin_amount): shared by
    // CryptoSwap v2 and StableSwap-NG.
    let remove_one_3arg = CurveCryptoSwapEvents::RemoveLiquidityOne::SIGNATURE_HASH;
    // RemoveLiquidity (uint256[N] token_amounts, supply) is identical for CryptoSwap
    // v2 and Tricrypto-NG.
    let crypto_remove_liquidity =
        |n: usize| keccak256(format!("RemoveLiquidity(address,uint256[{n}],uint256)").as_bytes());
    match variant {
        CurveVariant::CryptoSwap => {
            let mut topics = vec![
                CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH,
                remove_one_3arg,
            ];
            if n_coins >= 1 {
                topics.push(crypto_add_liquidity_topic(n_coins));
                topics.push(crypto_remove_liquidity(n_coins));
            }
            topics
        }
        CurveVariant::CryptoSwapNG => {
            let mut topics = vec![
                CurveTricryptoNgEvents::TokenExchange::SIGNATURE_HASH, // 7-arg
                CurveTricryptoNgEvents::RemoveLiquidityOne::SIGNATURE_HASH, // 6-arg
                CurveTricryptoNgEvents::ClaimAdminFee::SIGNATURE_HASH,
            ];
            if n_coins >= 1 {
                topics.push(crypto_ng_add_liquidity_topic(n_coins)); // 5-arg
                topics.push(crypto_remove_liquidity(n_coins)); // shared with v2
            }
            topics
        }
        CurveVariant::StableSwap => {
            let mut topics = vec![
                TokenExchange::SIGNATURE_HASH,
                RemoveLiquidityOne::SIGNATURE_HASH, // 2-arg (classic)
                remove_one_3arg,                    // 3-arg (NG)
            ];
            if n_coins >= 1 {
                topics.push(add_liquidity_topic(n_coins));
                topics.push(keccak256(
                    format!(
                        "RemoveLiquidity(address,uint256[{n_coins}],uint256[{n_coins}],uint256)"
                    )
                    .as_bytes(),
                ));
                topics.push(keccak256(
                    format!(
                        "RemoveLiquidityImbalance(address,uint256[{n_coins}],uint256[{n_coins}],uint256,uint256)"
                    )
                    .as_bytes(),
                ));
            }
            topics
        }
    }
}

/// [`curve_event_topics`], memoized for the decode hot path.
///
/// The signature hashes are pure keccaks over `format!`-built strings, and the
/// routing gate in `decode_event` needs the whole set for **every** log routed
/// to a Curve pool — deriving it each time costs several keccaks plus string
/// allocations per event. The key space is tiny (real pools have 2–4 coins
/// across four dialects), so a first-use cache with a linear scan under an
/// uncontended mutex makes the steady-state cost one small lookup.
fn curve_event_topics_cached(n_coins: usize, variant: CurveVariant) -> Arc<[B256]> {
    type TopicCache = Vec<((usize, CurveVariant), Arc<[B256]>)>;
    static CACHE: OnceLock<Mutex<TopicCache>> = OnceLock::new();
    let mut cache = CACHE
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((_, topics)) = cache.iter().find(|(key, _)| *key == (n_coins, variant)) {
        return topics.clone();
    }
    let topics: Arc<[B256]> = curve_event_topics(n_coins, variant).into();
    cache.push(((n_coins, variant), topics.clone()));
    topics
}

impl AmmAdapter for CurveAdapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::Curve
    }

    fn pool_factories(&self, config: &FactoryConfig) -> Vec<Box<dyn PoolFactory>> {
        config
            .curve
            .iter()
            .filter(|cfg| !cfg.is_empty())
            .cloned()
            .map(|cfg| Box::new(CurvePoolFactory::new(cfg)) as Box<dyn PoolFactory>)
            .collect()
    }

    fn event_sources(&self, pool: &PoolRegistration) -> Vec<EventSource> {
        let n_coins = pool_n_coins(pool);
        let variant = pool_variant(pool);
        pool.key
            .address()
            .map(|address| EventSource::direct(address, curve_event_topics(n_coins, variant)))
            .into_iter()
            .chain(v3_oracle::event_sources(pool))
            .collect()
    }

    fn route_log(&self, log: &Log, registry: &AdapterRegistry) -> Option<PoolKey> {
        registry
            .route_log_generic(log)
            .map(|pool| pool.key.clone())
            .or_else(|| v3_oracle::route(log, registry))
    }

    fn state_dependencies(&self, pool: &PoolRegistration) -> PoolStateDependencies {
        let mut associated: Vec<_> = pool.key.address().into_iter().collect();
        associated.extend(pool.state_addresses.iter().copied());
        let slots = match (&pool.metadata, pool.key.address()) {
            (ProtocolMetadata::Curve(metadata), Some(address)) => metadata
                .discovered_slots
                .iter()
                .copied()
                .map(|slot| StateSlot::new(address, slot))
                .chain(
                    metadata
                        .external_slots
                        .iter()
                        .copied()
                        .map(|(ext_addr, slot)| StateSlot::new(ext_addr, slot)),
                )
                .collect(),
            _ => Vec::new(),
        };
        PoolStateDependencies::default()
            .with_associated_addresses(associated)
            .with_slots(slots)
            .with_balances(native_account(pool))
    }

    fn cold_start_planner(
        &self,
        pool: &PoolRegistration,
        policy: ColdStartPolicy,
    ) -> Result<Box<dyn AdapterColdStartPlanner>, UnsupportedReason> {
        // The pool is its own state + event source; without an address there is
        // nothing to discover on. `coins` may be empty here — it is config-
        // supplied static identity, only required at simulate time — so this is
        // the only precondition (no MissingMetadata layout path, unlike Solidly:
        // discovery handles the layout).
        let Some(address) = pool.key.address() else {
            return Err(UnsupportedReason::Custom(
                "Curve pool key is not address-keyed".into(),
            ));
        };

        // Preserve the config-supplied coins + variant + code_seed across
        // cold-start so `finish` can re-emit them alongside the discovered slots.
        // The variant also drives the discover call's `get_dy` ABI (a CryptoSwap
        // pool reverts the int128 discover, a spurious DiscoverFailed). A
        // non-empty `discovered_slots` means the read-set is already known (a
        // prior discovery / trace / registry), so the planner runs a verify-only
        // fast path instead of rediscovering — see [`CurveColdStartPlanner`].
        let metadata = match &pool.metadata {
            ProtocolMetadata::Curve(metadata) => metadata.clone(),
            _ => CurveMetadata::default(),
        };
        let known_accounts: Vec<Address> = pool
            .state_addresses
            .iter()
            .copied()
            .filter(|addr| !addr.is_zero() && *addr != address)
            .collect();

        Ok(Box::new(CurveColdStartPlanner::new(
            address,
            metadata,
            known_accounts,
            policy,
        )))
    }

    /// Return the caller-supplied runtime bytecode seed, if any.
    ///
    /// Curve pools are per-pool Vyper builds with no shared or renderable
    /// template, so unlike Uniswap V2/V3 the crate embeds no canonical seed. A
    /// caller that already knows a pool's runtime can attach it via
    /// [`CurveMetadata::code_seed`], and cold-start verifies it once against the
    /// on-chain `EXTCODEHASH` (mismatch → purged → lazy real code, never a
    /// correctness risk). Missing metadata / an address-less key / no seed all
    /// return `Ok(vec![])` — simply not seedable, not an error.
    fn code_seeds(
        &self,
        pool: &PoolRegistration,
    ) -> Result<Vec<AdapterCodeSeed>, BytecodeTemplateError> {
        let ProtocolMetadata::Curve(metadata) = &pool.metadata else {
            return Ok(Vec::new());
        };
        match (&metadata.code_seed, pool.key.address()) {
            (Some(code), Some(address)) if !code.is_empty() => {
                Ok(vec![AdapterCodeSeed::new(address, code.clone())])
            }
            _ => Ok(Vec::new()),
        }
    }

    fn verified_code_targets(&self, pool: &PoolRegistration) -> Vec<Address> {
        let Some(pool_address) = pool.key.address() else {
            return Vec::new();
        };
        let mut targets: Vec<Address> = pool
            .state_addresses
            .iter()
            .copied()
            .filter(|addr| !addr.is_zero() && *addr != pool_address)
            .collect();
        // A cold start overwrites the balance of these accounts only; a code seed already does.
        let seeded = matches!(&pool.metadata, ProtocolMetadata::Curve(m) if m.code_seed.is_some());
        targets.extend(native_account(pool).filter(|_| !seeded));
        targets.sort_unstable();
        targets.dedup();
        targets
    }

    fn verified_storage_targets(&self, pool: &PoolRegistration) -> Vec<(Address, U256)> {
        let ProtocolMetadata::Curve(metadata) = &pool.metadata else {
            return Vec::new();
        };
        let mut targets: Vec<(Address, U256)> = metadata
            .external_slots
            .iter()
            .copied()
            .filter(|(addr, _)| !addr.is_zero())
            .collect();
        targets.sort_unstable();
        targets.dedup();
        targets
    }

    fn decode_event_with_context(
        &self,
        pool: &PoolRegistration,
        log: &Log,
        view: &dyn StateView,
        context: &AdapterEventContext,
    ) -> AdapterEventResult {
        v3_oracle::decode(pool, log, view, Some(context))
            .unwrap_or_else(|| self.decode_event(pool, log, view))
    }

    fn decode_event(
        &self,
        pool: &PoolRegistration,
        log: &Log,
        view: &dyn StateView,
    ) -> AdapterEventResult {
        if let Some(oracle_event) = v3_oracle::decode(pool, log, view, None) {
            return oracle_event;
        }
        let Some(topic0) = log.topics().first().copied() else {
            return AdapterEventResult::ignored();
        };
        // Route against the pool's VARIANT- and ARITY-specific topic set: the
        // liquidity-event hashes depend on n_coins (the `uint256[N]` arity is part
        // of the signature) AND the StableSwap vs CryptoSwap shapes differ, so a
        // fixed/wrong set would silently drop a pool's liquidity events.
        let n_coins = pool_n_coins(pool);
        let variant = pool_variant(pool);
        if !curve_event_topics_cached(n_coins, variant).contains(&topic0) {
            return AdapterEventResult::ignored();
        }

        // `TokenExchange` is the swap event; validate it decodes against the
        // variant's ABI (a malformed log is a hard decode error, matching
        // Balancer). Liquidity events route on topic only — their payloads are
        // never decoded, since the reactive path resyncs the discovered slots
        // rather than applying their deltas. Added-vs-Removed is keyed off the
        // variant-specific AddLiquidity topic.
        let kind = match variant {
            _ if ramp_topics().contains(&topic0) => AdapterEventKind::Unknown,
            CurveVariant::CryptoSwap => {
                if topic0 == CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH {
                    if CurveCryptoSwapEvents::TokenExchange::decode_log_data_validate(&log.data)
                        .is_err()
                    {
                        return AdapterEventResult::error(AdapterEventError::MalformedLog(
                            "malformed Curve CryptoSwap TokenExchange log",
                        ));
                    }
                    AdapterEventKind::Swap
                } else if topic0 == crypto_add_liquidity_topic(n_coins) {
                    AdapterEventKind::LiquidityAdded
                } else {
                    // CryptoSwap RemoveLiquidity / RemoveLiquidityOne (3-arg).
                    AdapterEventKind::LiquidityRemoved
                }
            }
            CurveVariant::CryptoSwapNG => {
                if topic0 == CurveTricryptoNgEvents::TokenExchange::SIGNATURE_HASH {
                    if CurveTricryptoNgEvents::TokenExchange::decode_log_data_validate(&log.data)
                        .is_err()
                    {
                        return AdapterEventResult::error(AdapterEventError::MalformedLog(
                            "malformed Curve Tricrypto-NG TokenExchange log",
                        ));
                    }
                    AdapterEventKind::Swap
                } else if topic0 == crypto_ng_add_liquidity_topic(n_coins) {
                    AdapterEventKind::LiquidityAdded
                } else if topic0 == CurveTricryptoNgEvents::ClaimAdminFee::SIGNATURE_HASH {
                    // Admin-fee claim: a protocol-internal state update (can move
                    // D / price_scale), routed conservatively -> resync. Not a
                    // user swap or liquidity op, so the kind is Unknown.
                    AdapterEventKind::Unknown
                } else {
                    // Tricrypto-NG RemoveLiquidity / RemoveLiquidityOne (6-arg).
                    AdapterEventKind::LiquidityRemoved
                }
            }
            CurveVariant::StableSwap => {
                if topic0 == TokenExchange::SIGNATURE_HASH {
                    if TokenExchange::decode_log_data_validate(&log.data).is_err() {
                        return AdapterEventResult::error(AdapterEventError::MalformedLog(
                            "malformed Curve TokenExchange log",
                        ));
                    }
                    AdapterEventKind::Swap
                } else if topic0 == add_liquidity_topic(n_coins) {
                    AdapterEventKind::LiquidityAdded
                } else {
                    // RemoveLiquidity / RemoveLiquidityOne / RemoveLiquidityImbalance.
                    AdapterEventKind::LiquidityRemoved
                }
            }
        };

        // Vyper layouts make event deltas unpredictable, so re-read everything `get_dy` reads.
        // An empty read-set stays a no-op: an error here would fail the whole `ingest_batch`.
        let repair = match &pool.metadata {
            ProtocolMetadata::Curve(metadata) if !metadata.discovered_slots.is_empty() => {
                pool.key.address().map_or(RepairAction::None, |address| {
                    RepairAction::VerifySlots(event_slots(address, metadata))
                })
            }
            _ => RepairAction::None,
        };

        AdapterEventResult::event(AdapterEvent {
            pool: pool.key.clone(),
            emitter: log.address,
            topic0,
            kind,
            updates: Vec::new(),
            quality: UpdateQuality::ConservativeInvalidation,
            repair,
        })
    }

    /// Quote via the pool's own `get_dy(i, j, dx)` (chain code, no reimplemented
    /// StableSwap math). `i`/`j` are the coin indices in `CurveMetadata.coins`;
    /// the deployed contract reads the warmed balances + amplification + fee and
    /// returns the `j`-coin output for `amount_in` of coin `i`.
    fn simulate_swap(
        &self,
        pool: &PoolRegistration,
        cache: &mut dyn AdapterCache,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        config: &SimConfig,
    ) -> Result<SwapQuote, SimError> {
        let pool_address = pool
            .key
            .address()
            .ok_or(SimError::MissingMetadata("Curve pool address"))?;

        let coins = match &pool.metadata {
            ProtocolMetadata::Curve(metadata) if !metadata.coins.is_empty() => &metadata.coins,
            // Empty/missing coins: cold-start never configured the static coin
            // ordering, so the token→index mapping cannot be built.
            _ => return Err(SimError::MissingMetadata("Curve coins")),
        };

        // Map token_in→i, token_out→j by their position in `coins`. A token that
        // is not in the pool has no index, so the call must NOT be built/run —
        // this is a clean error, never a (wrong-index) quote. Both must resolve.
        let i = coins
            .iter()
            .position(|coin| *coin == token_in)
            .ok_or(SimError::MissingMetadata("Curve token not in pool"))?;
        let j = coins
            .iter()
            .position(|coin| *coin == token_out)
            .ok_or(SimError::MissingMetadata("Curve token not in pool"))?;

        // A self-swap (same coin in and out) has no meaningful quote; reject it
        // cleanly rather than building a get_dy(i, i) call the pool would revert.
        // (The token->index mapping and these guards are variant-INDEPENDENT.)
        if i == j {
            return Err(SimError::Custom("Curve token_in == token_out".into()));
        }

        // The index ABI is the only quote-axis: classic StableSwap (and
        // StableSwap-NG) `get_dy` takes `int128` indices (the `sol!` macro maps
        // `int128` to native `i128`); CryptoSwap v2 AND Tricrypto-NG both take
        // `uint256` indices (they differ only in events, not the quote ABI). Both
        // run the pool's own `get_dy` against the warmed state and decode a bare
        // `uint256` output (no reimplemented AMM math).
        let dy = match pool_variant(pool) {
            CurveVariant::StableSwap => {
                let calldata = Bytes::from(
                    get_dyCall {
                        i: i as i128,
                        j: j as i128,
                        dx: amount_in,
                    }
                    .abi_encode(),
                );
                let output = quote_via_call_from(cache, config.from, pool_address, calldata)?;
                get_dyCall::abi_decode_returns_validate(&output)
                    .map_err(|_| SimError::MalformedOutput("get_dy return"))?
            }
            CurveVariant::CryptoSwap | CurveVariant::CryptoSwapNG => {
                let calldata = Bytes::from(
                    super::sim::CurveCryptoSwap::get_dyCall {
                        i: U256::from(i),
                        j: U256::from(j),
                        dx: amount_in,
                    }
                    .abi_encode(),
                );
                let output = quote_via_call_from(cache, config.from, pool_address, calldata)?;
                super::sim::CurveCryptoSwap::get_dyCall::abi_decode_returns_validate(&output)
                    .map_err(|_| SimError::MalformedOutput("CryptoSwap get_dy return"))?
            }
        };
        Ok(SwapQuote::new(dy))
    }
}

/// The pool's slots and the foreign ones `get_dy` reads; V3 oracle cells follow their own logs.
fn event_slots(pool: Address, metadata: &CurveMetadata) -> Vec<(Address, U256)> {
    let foreign = metadata
        .external_slots
        .iter()
        .copied()
        .filter(|(address, _)| !address.is_zero() && !metadata.v3_oracles.contains(address));

    metadata
        .discovered_slots
        .iter()
        .map(|slot| (pool, *slot))
        .chain(foreign)
        .collect()
}

/// The pool account, when its quotes read its native balance.
fn native_account(pool: &PoolRegistration) -> Option<Address> {
    match &pool.metadata {
        ProtocolMetadata::Curve(metadata) if metadata.holds_native_currency() => pool.key.address(),
        _ => None,
    }
}

/// The phase a [`CurveColdStartPlanner`] is in between rounds.
enum CurvePhase {
    /// Round 1 ran the `get_dy` discover call; classify its result next.
    Discover,
    /// Round 2 verified the discovered slots; the next `on_results` sizes the
    /// V3 oracle rings, if any, or is done.
    Verify,
    /// Round 3 verified the V3 oracle rings; the next `on_results` is done.
    Ring,
}

/// Why a Curve cold start could not reach `Ready`.
enum CurveRepair {
    /// Every discover `get_dy` call reverted, halted, or returned no output.
    DiscoverFailed,
    /// Every `get_dy` probe failed and the pool holds none of some coin: an
    /// empty or drained pool, not a broken one. Carries the pool slots its
    /// zero `balances(i)` reads touched.
    Empty(Vec<U256>),
    /// The discover call succeeded but touched no slots under `restrict_to`.
    NoSlotsDiscovered,
    /// A discovered slot could not be fetched in the verify round (an archive
    /// miss), so the warmed read-set is not authoritative.
    BalancesUnfetched,
}

/// Cold-start planner for a Curve plain pool, in one of two modes:
///
/// - **Discover → verify** (the read-set is unknown). A real Curve pool's
///   `get_dy` read-set (balances + amplification + fee) lives behind a
///   non-predictable Vyper storage layout, so the planner cannot name the slots
///   up front. Round 1 runs `get_dy` calls at each of [`DISCOVER_DXS`] on the pool
///   (`restrict_to = [pool]`) and captures the `(pool, slot)` pairs it SLOADs;
///   round 2 authoritatively verifies exactly those discovered slots so the live
///   read-set is warmed for a subsequent `simulate_swap`. Round 1 also reads
///   `balances(i)` of every coin, so a pool whose probes all fail is reported
///   as empty when it holds none of some coin, and as a discover failure
///   otherwise.
/// - **Verify-only** (the read-set is already known — `CurveMetadata`
///   [`discovered_slots`](super::CurveMetadata::discovered_slots) was
///   pre-populated from a prior discovery, a block trace, or a registry). The
///   planner skips discovery entirely — no pool-account/bytecode fetch, no local
///   `get_dy` faulting over a cold cache — and runs a single verify round over
///   the known slots. This is what makes a known-read-set `cold_start` as cheap
///   as the bundled [`cold_start_many`](super::AdapterRegistry::cold_start_many)
///   storage-program path.
///
/// The flow runs for every policy (the pool state is the hot set). The planner
/// stays policy-aware in shape (the policy is threaded into the report) so later
/// slices can refine `HotSlotsOnly`/`Lazy`.
struct CurveColdStartPlanner {
    pool: Address,
    /// Config-supplied coins, preserved across the run and re-emitted on `Ready`.
    coins: Vec<Address>,
    /// Config-supplied Curve dialect; drives the discover `get_dy` ABI and is
    /// re-emitted on `Ready` so reactive + later sims keep it.
    variant: CurveVariant,
    /// Config-supplied optional runtime bytecode seed, preserved across the run
    /// and re-emitted on `Ready` (seeding itself is handled by the registry
    /// before the driver runs; the planner only carries it through `finish`).
    code_seed: Option<Bytes>,
    holds_native: bool,
    policy: ColdStartPolicy,
    phase: CurvePhase,
    /// External helper accounts touched by `get_dy` (e.g. StableSwap-NG and
    /// Tricrypto-NG `MATH` / views contracts), persisted into
    /// `pool.state_addresses` so background cold-start commits declare them.
    discovered_accounts: Vec<Address>,
    /// The pool slots being warmed: discovered in round 1 (discover→verify) or
    /// pre-populated from the known read-set (verify-only), then verified.
    verified_slots: Vec<(Address, U256)>,
    /// Slots injected across the run (the refreshed read-set).
    changed_slots: Vec<SlotChange>,
    /// Set when the run cannot reach `Ready` (discover failure / empty pool /
    /// empty capture / archive miss).
    repair: Option<CurveRepair>,
    /// How many of round 1's discover calls are `get_dy` probes; the
    /// `balances(i)` reads follow them.
    probe_count: usize,
    /// Uniswap V3 pools whose oracle the pool reads, warmed as a whole surface.
    v3_oracles: Vec<Address>,
    /// The slots the current verify round fetches.
    round: Vec<(Address, U256)>,
}

impl CurveColdStartPlanner {
    fn new(
        pool: Address,
        metadata: CurveMetadata,
        known_accounts: Vec<Address>,
        policy: ColdStartPolicy,
    ) -> Self {
        // A pre-populated read-set selects the verify-only fast path: start in
        // `Verify` with the known pool + external slots as the read-set (and any
        // external helper accounts such as StableSwap-NG `MATH`/oracle contracts),
        // so `initial_plan` emits a single verify round (no discover call) and
        // `finish` persists them. An empty read-set keeps the discover→verify default.
        let known: Vec<(Address, U256)> = metadata
            .discovered_slots
            .iter()
            .map(|slot| (pool, *slot))
            .chain(
                metadata
                    .external_slots
                    .iter()
                    .copied()
                    .filter(|(addr, _)| !addr.is_zero()),
            )
            .collect();
        let verified_slots = if known.is_empty() {
            known
        } else {
            v3_oracle::surface_heads(known, &metadata.v3_oracles)
        };

        let (phase, discovered_accounts) = if verified_slots.is_empty() {
            (CurvePhase::Discover, Vec::new())
        } else {
            let mut accounts: Vec<Address> = known_accounts
                .into_iter()
                .chain(
                    verified_slots
                        .iter()
                        .map(|(addr, _)| *addr)
                        .filter(|addr| *addr != pool),
                )
                .filter(|addr| !addr.is_zero())
                .collect();
            accounts.sort_unstable();
            accounts.dedup();
            (CurvePhase::Verify, accounts)
        };
        Self {
            pool,
            holds_native: metadata.holds_native_currency(),
            coins: metadata.coins,
            variant: metadata.variant,
            code_seed: metadata.code_seed,
            policy,
            phase,
            discovered_accounts,
            round: verified_slots.clone(),
            verified_slots,
            changed_slots: Vec::new(),
            repair: None,
            probe_count: 0,
            v3_oracles: metadata.v3_oracles,
        }
    }

    fn get_dy_calldata(&self, i: usize, j: usize, dx: U256) -> Bytes {
        match self.variant {
            CurveVariant::StableSwap => Bytes::from(
                get_dyCall {
                    i: i as i128,
                    j: j as i128,
                    dx,
                }
                .abi_encode(),
            ),
            // CryptoSwap v2 and Tricrypto-NG share the uint256 get_dy ABI.
            CurveVariant::CryptoSwap | CurveVariant::CryptoSwapNG => Bytes::from(
                super::sim::CurveCryptoSwap::get_dyCall {
                    i: U256::from(i),
                    j: U256::from(j),
                    dx,
                }
                .abi_encode(),
            ),
        }
    }

    /// The pool slots the zero `balances(i)` reads touched, or `None` when no
    /// read proved a coin's balance zero (a revert proves nothing: very old
    /// pools take an `int128` index).
    fn empty_balance_slots(&self, balance_reads: &[ColdStartCallResult]) -> Option<Vec<U256>> {
        let empty: Vec<&ColdStartCallResult> = balance_reads
            .iter()
            .filter(|call| {
                call.result.is_success()
                    && call
                        .result
                        .output()
                        .and_then(|output| {
                            balance_abi::balancesCall::abi_decode_returns(output).ok()
                        })
                        .is_some_and(|balance| balance.is_zero())
            })
            .collect();
        if empty.is_empty() {
            return None;
        }
        let mut slots: Vec<U256> = empty
            .iter()
            .flat_map(|call| call.access.slots.iter())
            .filter(|(address, _)| *address == self.pool)
            .map(|(_, slot)| *slot)
            .collect();
        slots.sort_unstable();
        slots.dedup();
        Some(slots)
    }
}

impl AdapterColdStartPlanner for CurveColdStartPlanner {
    fn initial_plan(&mut self, _state: &dyn StateView) -> ColdStartPlan {
        // Verify-only fast path: the read-set is already known (pre-populated in
        // `new`), so skip discovery and warm the known pool + external slots in
        // a single verify round. External helper accounts are declared via
        // `CurveAdapter::verified_code_targets` (and the pool's own bytecode via
        // `code_seeds`), so no `Accounts` phase is needed here.
        if matches!(self.phase, CurvePhase::Verify) {
            return ColdStartPlan {
                verify: self.verified_slots.clone(),
                // A balance resync into a cold account would create it without code.
                accounts: self.holds_native.then_some(self.pool).into_iter().collect(),
                ..Default::default()
            };
        }

        // Round 1: ensure the pool's code, then probe `get_dy` across every directed
        // coin pair `(i, j)` with `i != j` so multi-coin pools capture all coin-specific
        // balances, price_scale, and external contract slots in one round.
        let n_coins = self.coins.len().max(2);
        let pairs = (0..n_coins).flat_map(|i| (0..n_coins).filter(move |&j| j != i).map(move |j| (i, j)));
        let probes: Vec<Bytes> = pairs
            .flat_map(|(i, j)| DISCOVER_DXS.map(|dx| self.get_dy_calldata(i, j, dx)))
            .collect();
        self.probe_count = probes.len();
        let balance_reads = (0..n_coins)
            .map(|i| Bytes::from(balance_abi::balancesCall { i: U256::from(i) }.abi_encode()));
        let ramp_reads = RAMP_GETTERS
            .iter()
            .map(|getter| Bytes::copy_from_slice(&keccak256(getter)[..4]));
        let discover = probes
            .into_iter()
            .chain(balance_reads)
            .chain(ramp_reads)
            .map(|calldata| ColdStartCall {
                from: Address::ZERO,
                to: self.pool,
                calldata,
                restrict_to: None,
            })
            .collect();
        ColdStartPlan {
            accounts: vec![self.pool],
            discover,
            ..Default::default()
        }
    }

    fn on_results(&mut self, results: &ColdStartResults, _state: &dyn StateView) -> ColdStartStep {
        // Record any slots injected this round (round 2's refreshed read-set).
        self.changed_slots.extend(results.verified.iter().cloned());

        match self.phase {
            CurvePhase::Discover => {
                // Collect results from all successful discover probes (e.g. `(0, 1)`,
                // `(0, 2)`, `(1, 0)`). A pool fails discovery only if none succeeded.
                let (probes, reads) = results
                    .discovered
                    .split_at(self.probe_count.min(results.discovered.len()));
                let (balance_reads, ramp_reads) =
                    reads.split_at(self.coins.len().max(2).min(reads.len()));
                let successful: Vec<_> = probes
                    .iter()
                    .filter(|call| call.result.is_success() && call.result.output().is_some())
                    .collect();
                if successful.is_empty() {
                    self.repair = Some(match self.empty_balance_slots(balance_reads) {
                        Some(slots) => CurveRepair::Empty(slots),
                        None => CurveRepair::DiscoverFailed,
                    });
                    return ColdStartStep::Done;
                }

                // Capture external helper contracts touched by any `get_dy` probe (such
                // as StableSwap-NG / Tricrypto-NG `MATH` contracts) so `finish`
                // declares them in `pool.state_addresses` for background
                // cold-start ownership checks and offline quoting.
                let mut accounts: Vec<Address> = successful
                    .iter()
                    .flat_map(|call| call.access.accounts.iter().copied())
                    .filter(|address| !address.is_zero())
                    .collect();
                accounts.sort_unstable();
                accounts.dedup();
                self.discovered_accounts = accounts.clone();

                // Collect every slot touched by any `get_dy` probe (the pool's own
                // read-set plus any external helper/oracle slots) in deterministic
                // sorted order for reproducible verify batches.
                let mut discovered: Vec<(Address, U256)> = successful
                    .iter()
                    .copied()
                    .chain(ramp_reads.iter().filter(|call| call.result.is_success()))
                    .flat_map(|call| call.access.slots.iter().copied())
                    .collect();
                discovered.sort_unstable();
                discovered.dedup();

                // Empty capture is a distinguishable signal: a verify round over
                // zero slots would be a no-op, so record a repair and finish
                // rather than continue.
                if discovered.is_empty() {
                    self.repair = Some(CurveRepair::NoSlotsDiscovered);
                    return ColdStartStep::Done;
                }

                self.v3_oracles = v3_oracle::oracles_in(
                    &discovered
                        .iter()
                        .copied()
                        .filter(|(address, _)| *address != self.pool)
                        .collect::<Vec<_>>(),
                );
                let discovered = v3_oracle::surface_heads(discovered, &self.v3_oracles);
                self.verified_slots = discovered.clone();
                self.round = discovered.clone();
                self.phase = CurvePhase::Verify;
                ColdStartStep::Continue(ColdStartPlan {
                    accounts,
                    verify: discovered,
                    ..Default::default()
                })
            }
            CurvePhase::Verify | CurvePhase::Ring => {
                // The discovered slots are the hot read-set. Source their verdict
                // from the per-slot `SlotFetch` classification (like the Balancer
                // / V2 / V3 planners) so an archive miss is not silently accepted
                // as a warmed `Ready`. A genuine `Zero` is legitimate (a fresh /
                // empty pool can hold a zero balance), so only an unfetchable /
                // never-attempted slot forces a repair.
                let any_unfetched = self.round.iter().any(|(address, slot)| {
                    matches!(
                        results
                            .fetched
                            .iter()
                            .find(|o| o.address == *address && o.slot == *slot)
                            .map(|o| &o.fetch),
                        Some(SlotFetch::FetchFailed { .. }) | Some(SlotFetch::NotAttempted) | None
                    )
                });
                if any_unfetched {
                    self.repair = Some(CurveRepair::BalancesUnfetched);
                    return ColdStartStep::Done;
                }
                if !matches!(self.phase, CurvePhase::Verify) || self.v3_oracles.is_empty() {
                    return ColdStartStep::Done;
                }

                let rings = v3_oracle::rings(&self.v3_oracles, &results.fetched);
                self.verified_slots.extend(rings.iter().copied());
                self.round = rings.clone();
                self.phase = CurvePhase::Ring;
                ColdStartStep::Continue(ColdStartPlan {
                    verify: rings,
                    ..Default::default()
                })
            }
        }
    }

    fn finish(
        &mut self,
        pool: &mut PoolRegistration,
        _report: &ColdStartRunReport,
    ) -> ColdStartOutcome {
        let mut report = ColdStartReport::new(pool.key.clone(), self.policy);
        report.verified_slots = self.verified_slots.clone();
        report.changed_slots = self.changed_slots.clone();

        match &self.repair {
            Some(CurveRepair::Empty(slots)) => {
                report.status = PoolStatus::Degraded;
                // Like a V2 pair with zero reserves: a degenerate pool, so purge
                // its balance slots rather than rediscover a read-set that would
                // fail the same way until liquidity returns.
                ColdStartOutcome::NeedsRepair(
                    report,
                    RepairAction::PurgeSlots {
                        address: self.pool,
                        slots: slots.clone(),
                    },
                )
            }
            Some(CurveRepair::DiscoverFailed) => {
                report.status = PoolStatus::Degraded;
                // Re-running discovery from scratch is the repair for a failed or
                // empty `get_dy` discover call. A Curve plain pool is a standalone
                // contract, but re-running discovery is the consistent, safe
                // repair (it captures the read-set afresh).
                ColdStartOutcome::NeedsRepair(
                    report,
                    RepairAction::ColdStart {
                        pool: pool.key.clone(),
                        policy: self.policy,
                    },
                )
            }
            Some(CurveRepair::NoSlotsDiscovered) => {
                report.status = PoolStatus::Degraded;
                // Nothing pool-specific was discovered to scope a purge to, so
                // re-run discovery (as DiscoverFailed does) rather than purge.
                ColdStartOutcome::NeedsRepair(
                    report,
                    RepairAction::ColdStart {
                        pool: pool.key.clone(),
                        policy: self.policy,
                    },
                )
            }
            Some(CurveRepair::BalancesUnfetched) => {
                report.status = PoolStatus::Degraded;
                // Archive-miss repair: re-verify exactly the discovered slots
                // (mirrors the Balancer / V2 / V3 archive-miss repair).
                ColdStartOutcome::NeedsRepair(
                    report,
                    RepairAction::VerifySlots(self.verified_slots.clone()),
                )
            }
            None => {
                // Persist the discovered read-set (slot-only; all on the pool) so
                // the reactive `TokenExchange`/liquidity path can re-verify
                // exactly them. The discovered set is order-unspecified; sort for
                // a stable, deduped record. The config-supplied `coins` are
                // preserved (static pool identity, required at simulate time).
                let mut discovered_slots: Vec<U256> = self
                    .verified_slots
                    .iter()
                    .filter(|(address, _)| *address == self.pool)
                    .map(|(_, slot)| *slot)
                    .collect();
                discovered_slots.sort_unstable();
                discovered_slots.dedup();
                let mut external_slots: Vec<(Address, U256)> = self
                    .verified_slots
                    .iter()
                    .filter(|(address, _)| *address != self.pool)
                    .copied()
                    .collect();
                external_slots.sort_unstable();
                external_slots.dedup();
                for account in &self.discovered_accounts {
                    if !pool.state_addresses.contains(account) {
                        pool.state_addresses.push(*account);
                    }
                }
                pool.metadata = ProtocolMetadata::Curve(CurveMetadata {
                    coins: self.coins.clone(),
                    discovered_slots,
                    external_slots,
                    // Persist the config-supplied variant so the reactive path
                    // and later sims keep the correct `get_dy` / event ABI.
                    variant: self.variant,
                    // Preserve any caller-supplied bytecode seed across the run.
                    code_seed: self.code_seed.clone(),
                    v3_oracles: self.v3_oracles.clone(),
                    holds_native: self.holds_native,
                });
                pool.status = PoolStatus::Ready;
                report.status = PoolStatus::Ready;
                ColdStartOutcome::Ready(report)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::abi::{AddLiquidity, RemoveLiquidity, RemoveLiquidityImbalance};
    use alloy_primitives::address;
    use super::*;

    // The arity-3 topics derived from `n_coins` must equal the `sol!`-macro
    // SIGNATURE_HASHes — this proves the hand-written signature format strings in
    // `curve_event_topics`/`add_liquidity_topic` are byte-for-byte correct
    // (keccak is unforgiving), anchoring the dynamic derivation to the macro.
    #[test]
    fn derived_arity_3_topics_match_sol_macro_hashes() {
        let t3 = curve_event_topics(3, CurveVariant::StableSwap);
        for expected in [
            TokenExchange::SIGNATURE_HASH,
            RemoveLiquidityOne::SIGNATURE_HASH,
            AddLiquidity::SIGNATURE_HASH,
            RemoveLiquidity::SIGNATURE_HASH,
            RemoveLiquidityImbalance::SIGNATURE_HASH,
        ] {
            assert!(
                t3.contains(&expected),
                "derived 3-coin topic set must contain the sol! hash {expected:?}"
            );
        }
        assert_eq!(add_liquidity_topic(3), AddLiquidity::SIGNATURE_HASH);
    }

    // The `uint256[N]` arity is part of the event signature, so the liquidity
    // topic hashes MUST differ per coin count — the bug the audit caught was
    // routing only the N=3 hashes, silently dropping 2-/4-coin pools' events.
    #[test]
    fn a_ramp_resyncs_the_discovered_slots_in_every_dialect() {
        struct EmptyView;
        impl StateView for EmptyView {
            fn storage(&self, _: Address, _: U256) -> Option<U256> {
                None
            }
        }

        let pool = Address::repeat_byte(0xf5);
        let ramp = Log::new_unchecked(pool, vec![ramp_topics()[2]], Bytes::new());
        let resyncs = [CurveVariant::StableSwap, CurveVariant::CryptoSwapNG].map(|variant| {
            let reg = PoolRegistration::new(crate::adapters::PoolKey::Curve(pool)).with_metadata(
                ProtocolMetadata::Curve(CurveMetadata {
                    coins: vec![Address::repeat_byte(1), Address::repeat_byte(2)],
                    discovered_slots: vec![U256::from(7)],
                    variant,
                    ..Default::default()
                }),
            );
            CurveAdapter::default()
                .decode_event(&reg, &ramp, &EmptyView)
                .event
                .map(|event| event.repair)
        });

        assert_eq!(
            resyncs,
            [CurveVariant::StableSwap, CurveVariant::CryptoSwapNG]
                .map(|_| Some(RepairAction::VerifySlots(vec![(pool, U256::from(7))])))
        );
    }

    #[test]
    fn an_event_rereads_foreign_slots_but_leaves_oracle_cells_to_their_logs() {
        let [pool, token, oracle] = [1, 2, 3].map(Address::repeat_byte);
        let slot = U256::from(7);
        let metadata = CurveMetadata::default()
            .with_discovered_slots([slot])
            .with_external_slots([(token, slot), (oracle, slot), (Address::ZERO, slot)])
            .with_v3_oracles([oracle]);

        assert_eq!(event_slots(pool, &metadata), [(pool, slot), (token, slot)]);
    }

    #[test]
    fn native_pools_declare_their_balance_and_refresh_their_account() {
        let pool = Address::repeat_byte(0xaa);
        let adapter = CurveAdapter::default();
        let coins = [Address::repeat_byte(1), Address::repeat_byte(2)];
        let listed = CurveMetadata::default().with_coins([
            address!("EeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE"),
            coins[0],
        ]);
        let wrapped = CurveMetadata::default()
            .with_coins(coins)
            .with_native_currency();
        let token_only = CurveMetadata::default().with_coins(coins);
        let seeded = wrapped.clone().with_code_seed([0x00]);

        let declared = [listed, wrapped, token_only, seeded].map(|metadata| {
            let reg = PoolRegistration::new(crate::adapters::PoolKey::Curve(pool))
                .with_metadata(ProtocolMetadata::Curve(metadata));

            (
                adapter.state_dependencies(&reg).balances().to_vec(),
                adapter.verified_code_targets(&reg),
            )
        });

        assert_eq!(
            declared,
            [
                (vec![pool], vec![pool]),
                (vec![pool], vec![pool]),
                (vec![], vec![]),
                (vec![pool], vec![]),
            ]
        );
    }

    #[test]
    fn liquidity_topics_differ_per_arity() {
        let (t2, t3, t4) = (
            curve_event_topics(2, CurveVariant::StableSwap),
            curve_event_topics(3, CurveVariant::StableSwap),
            curve_event_topics(4, CurveVariant::StableSwap),
        );
        assert_ne!(t2, t3, "2-coin and 3-coin topic sets must differ");
        assert_ne!(t3, t4, "3-coin and 4-coin topic sets must differ");
        assert_ne!(
            add_liquidity_topic(2),
            add_liquidity_topic(3),
            "AddLiquidity hash must depend on arity"
        );
        // The arity-independent swap topic is present at every arity.
        for n in [0, 2, 3, 4] {
            assert!(
                curve_event_topics(n, CurveVariant::StableSwap)
                    .contains(&TokenExchange::SIGNATURE_HASH)
            );
        }
        // Unconfigured (n=0) routes only the arity-independent topics:
        // TokenExchange + RemoveLiquidityOne in both the 2-arg (classic) and
        // 3-arg (NG) forms.
        assert_eq!(
            curve_event_topics(0, CurveVariant::StableSwap).len(),
            3 + ramp_topics().len()
        );
    }

    // The CryptoSwap (uint256-id) TokenExchange signature hash MUST differ from
    // the classic StableSwap (int128-id) one — they are distinct ABIs, and a
    // collision would route the wrong decode/validation. keccak is unforgiving.
    #[test]
    fn cryptoswap_token_exchange_topic_differs_from_stableswap() {
        assert_ne!(
            CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH,
            TokenExchange::SIGNATURE_HASH,
            "CryptoSwap (uint256 ids) and StableSwap (int128 ids) TokenExchange \
             hashes must differ"
        );
    }

    // The CryptoSwap liquidity topics derived from n_coins must equal the `sol!`
    // macro hashes — proving the hand-written format strings (single-fee
    // AddLiquidity, fees-array-less RemoveLiquidity, 3-arg RemoveLiquidityOne) are
    // byte-for-byte correct, anchored to the macro. All verified on-chain too.
    #[test]
    fn cryptoswap_derived_liquidity_topics_match_sol_macro() {
        assert_eq!(
            crypto_add_liquidity_topic(3),
            CurveCryptoSwapEvents::AddLiquidity::SIGNATURE_HASH,
            "derived CryptoSwap AddLiquidity hash must match the macro"
        );
        assert_eq!(
            keccak256("RemoveLiquidity(address,uint256[3],uint256)".as_bytes()),
            CurveCryptoSwapEvents::RemoveLiquidity::SIGNATURE_HASH,
            "derived CryptoSwap RemoveLiquidity hash must match the macro"
        );
        // CryptoSwap vs StableSwap AddLiquidity are distinct shapes.
        assert_ne!(crypto_add_liquidity_topic(3), add_liquidity_topic(3));
        // 3-arg (NG/crypto) RemoveLiquidityOne differs from 2-arg (classic).
        assert_ne!(
            CurveCryptoSwapEvents::RemoveLiquidityOne::SIGNATURE_HASH,
            RemoveLiquidityOne::SIGNATURE_HASH,
        );
    }

    // Each variant routes its FULL liquidity set, swap topics never cross-route,
    // and the 3-arg RemoveLiquidityOne is routed by BOTH variants (NG + crypto).
    #[test]
    fn variant_topic_sets_are_correct() {
        let crypto = curve_event_topics(3, CurveVariant::CryptoSwap);
        let stable = curve_event_topics(3, CurveVariant::StableSwap);
        let remove_one_3arg = CurveCryptoSwapEvents::RemoveLiquidityOne::SIGNATURE_HASH;

        for expected in [
            CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH,
            crypto_add_liquidity_topic(3),
            keccak256("RemoveLiquidity(address,uint256[3],uint256)".as_bytes()),
            remove_one_3arg,
        ] {
            assert!(
                crypto.contains(&expected),
                "CryptoSwap set missing {expected:?}"
            );
        }
        // CryptoSwap v2 has no RemoveLiquidityImbalance.
        assert!(!crypto.contains(&keccak256(
            "RemoveLiquidityImbalance(address,uint256[3],uint256[3],uint256,uint256)".as_bytes()
        )));
        // Swap topics never cross-route.
        assert!(!crypto.contains(&TokenExchange::SIGNATURE_HASH));
        assert!(!stable.contains(&CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH));
        // StableSwap routes BOTH RemoveLiquidityOne forms (classic 2-arg + NG 3-arg).
        assert!(stable.contains(&RemoveLiquidityOne::SIGNATURE_HASH));
        assert!(stable.contains(&remove_one_3arg));
    }

    // Tricrypto-NG derived liquidity topics must equal the sol! macro hashes
    // (extended 5-arg AddLiquidity), and its EXTENDED event signatures must be
    // distinct from both CryptoSwap v2 and StableSwap. All verified on-chain.
    #[test]
    fn cryptoswap_ng_derived_topics_match_sol_macro() {
        assert_eq!(
            crypto_ng_add_liquidity_topic(3),
            CurveTricryptoNgEvents::AddLiquidity::SIGNATURE_HASH,
            "derived Tricrypto-NG AddLiquidity hash must match the macro"
        );
        // NG TokenExchange (7-arg) differs from v2 (5-arg) and StableSwap (int128).
        assert_ne!(
            CurveTricryptoNgEvents::TokenExchange::SIGNATURE_HASH,
            CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH,
        );
        assert_ne!(
            CurveTricryptoNgEvents::TokenExchange::SIGNATURE_HASH,
            TokenExchange::SIGNATURE_HASH,
        );
        // NG RemoveLiquidityOne (6-arg) differs from v2 (3-arg) and classic (2-arg).
        assert_ne!(
            CurveTricryptoNgEvents::RemoveLiquidityOne::SIGNATURE_HASH,
            CurveCryptoSwapEvents::RemoveLiquidityOne::SIGNATURE_HASH,
        );
        // NG AddLiquidity (5-arg) differs from v2 (4-arg single-fee).
        assert_ne!(
            crypto_ng_add_liquidity_topic(3),
            crypto_add_liquidity_topic(3)
        );
    }

    // The Tricrypto-NG topic set routes its extended events + the shared
    // RemoveLiquidity + ClaimAdminFee, and never the v2/StableSwap swap topics.
    #[test]
    fn cryptoswap_ng_topic_set_correct() {
        let ng = curve_event_topics(3, CurveVariant::CryptoSwapNG);
        for expected in [
            CurveTricryptoNgEvents::TokenExchange::SIGNATURE_HASH,
            crypto_ng_add_liquidity_topic(3),
            keccak256("RemoveLiquidity(address,uint256[3],uint256)".as_bytes()), // shared w/ v2
            CurveTricryptoNgEvents::RemoveLiquidityOne::SIGNATURE_HASH,
            CurveTricryptoNgEvents::ClaimAdminFee::SIGNATURE_HASH,
        ] {
            assert!(
                ng.contains(&expected),
                "Tricrypto-NG set missing {expected:?}"
            );
        }
        // No swap-topic cross-routing with v2 or StableSwap.
        assert!(!ng.contains(&CurveCryptoSwapEvents::TokenExchange::SIGNATURE_HASH));
        assert!(!ng.contains(&TokenExchange::SIGNATURE_HASH));
        // NG uses its own AddLiquidity shape, not v2's.
        assert!(!ng.contains(&crypto_add_liquidity_topic(3)));
    }

    // `code_seeds` surfaces the caller-supplied runtime bytecode as a single
    // verifiable seed when `CurveMetadata.code_seed` is set, and is a clean
    // no-op (never an error) otherwise. Curve has no embedded/renderable
    // template, so this hook is the only Curve seed source.
    #[test]
    fn code_seeds_returns_caller_supplied_bytecode_or_empty() {
        use crate::adapters::PoolKey;

        let pool = Address::repeat_byte(0xcc);
        // A tiny valid runtime (PUSH1 0, PUSH1 0, RETURN) stands in for a pool's
        // real Vyper code — `code_seeds` does not execute it, only wraps it.
        let runtime = Bytes::from_static(&[0x60, 0x00, 0x60, 0x00, 0xf3]);
        let adapter = CurveAdapter::default();

        // With a code_seed: exactly one seed, addressed at the pool, hash over
        // the seeded bytes (== AdapterCodeSeed::new).
        let seeded = PoolRegistration::new(PoolKey::Curve(pool))
            .with_state_address(pool)
            .with_metadata(ProtocolMetadata::Curve(
                CurveMetadata::default()
                    .with_coins([Address::repeat_byte(0x01), Address::repeat_byte(0x02)])
                    .with_code_seed(runtime.clone()),
            ));
        let seeds = adapter
            .code_seeds(&seeded)
            .expect("code_seeds never errors");
        assert_eq!(seeds, vec![AdapterCodeSeed::new(pool, runtime)]);

        // No code_seed (the default): no seeds, not an error.
        let unseeded = PoolRegistration::new(PoolKey::Curve(pool))
            .with_state_address(pool)
            .with_metadata(ProtocolMetadata::Curve(CurveMetadata::default()));
        assert!(
            adapter
                .code_seeds(&unseeded)
                .expect("never errors")
                .is_empty(),
            "no code_seed => no seeds"
        );

        // An empty code_seed is treated as absent (nothing to verify).
        let empty = PoolRegistration::new(PoolKey::Curve(pool)).with_metadata(
            ProtocolMetadata::Curve(CurveMetadata::default().with_code_seed(Bytes::new())),
        );
        assert!(
            adapter.code_seeds(&empty).expect("never errors").is_empty(),
            "empty code_seed => no seeds"
        );
    }

    #[test]
    fn verify_only_fast_path_includes_external_slots_and_helper_accounts() {
        struct EmptyView;
        impl StateView for EmptyView {
            fn storage(&self, _: Address, _: U256) -> Option<U256> {
                None
            }
        }

        let pool = Address::repeat_byte(0xaa);
        let math = Address::repeat_byte(0xbb);
        let oracle = Address::repeat_byte(0xcc);
        let adapter = CurveAdapter::default();

        let mut meta = CurveMetadata::default()
            .with_coins([Address::repeat_byte(0x01), Address::repeat_byte(0x02)])
            .with_discovered_slots([U256::from(2), U256::from(1)]);
        meta.external_slots = vec![(oracle, U256::from(5))];
        let reg = PoolRegistration::new(crate::adapters::PoolKey::Curve(pool))
            .with_state_addresses([pool, math, oracle])
            .with_metadata(ProtocolMetadata::Curve(meta));

        let mut planner = adapter
            .cold_start_planner(&reg, ColdStartPolicy::Eager)
            .expect("planner created");
        let plan = planner.initial_plan(&EmptyView);

        assert!(plan.discover.is_empty(), "verify-only skips discover");
        let native = reg.clone().with_metadata(ProtocolMetadata::Curve(
            CurveMetadata::default()
                .with_discovered_slots([U256::from(1)])
                .with_native_currency(),
        ));
        let preload = adapter
            .cold_start_planner(&native, ColdStartPolicy::Eager)
            .expect("planner created")
            .initial_plan(&EmptyView)
            .accounts;
        assert_eq!(preload, [pool]);
        assert!(
            plan.accounts.is_empty(),
            "helper code is declared via verified_code_targets, not Accounts phase"
        );
        assert_eq!(adapter.verified_code_targets(&reg), vec![math, oracle]);
        assert_eq!(
            adapter.verified_storage_targets(&reg),
            vec![(oracle, U256::from(5))]
        );
        assert_eq!(
            plan.verify,
            vec![
                (pool, U256::from(1)),
                (pool, U256::from(2)),
                (oracle, U256::from(5)),
            ]
        );
    }

    #[test]
    fn discover_probes_all_coin_pairs_and_unions_slots() {
        use crate::adapters::CallOutcome;
        use crate::adapters::cold_start::{
            ColdStartCallResult, ColdStartResults, ColdStartStep, StorageAccessList,
        };

        struct EmptyView;
        impl StateView for EmptyView {
            fn storage(&self, _: Address, _: U256) -> Option<U256> {
                None
            }
        }

        let pool = Address::repeat_byte(0xf5);
        let helper = Address::repeat_byte(0xee);
        let adapter = CurveAdapter::default();

        let meta = CurveMetadata::default()
            .with_coins([
                Address::repeat_byte(0x01),
                Address::repeat_byte(0x02),
                Address::repeat_byte(0x03),
            ])
            .with_variant(CurveVariant::CryptoSwapNG);
        let reg = PoolRegistration::new(crate::adapters::PoolKey::Curve(pool))
            .with_metadata(ProtocolMetadata::Curve(meta));

        let mut planner = adapter
            .cold_start_planner(&reg, ColdStartPolicy::Eager)
            .expect("planner created");
        let plan = planner.initial_plan(&EmptyView);

        // A 3-coin pool must probe all 6 directed `(i, j)` pairs (`i != j`) in round 1 so slots
        // belonging to every coin direction (e.g. Tricrypto slots 0x7 / 0x8) are captured during
        // discovery; each pair at every discover amount, then one `balances(i)` read per coin.
        assert_eq!(
            plan.discover.len(),
            6 * DISCOVER_DXS.len() + 3 + RAMP_GETTERS.len()
        );

        let results = ColdStartResults {
            discovered: vec![
                ColdStartCallResult::new(
                    CallOutcome::Success {
                        output: Bytes::from(vec![0u8; 32]),
                        gas_used: 0,
                    },
                    StorageAccessList {
                        accounts: vec![pool],
                        slots: vec![(pool, U256::from(1)), (pool, U256::from(2))],
                        ..Default::default()
                    },
                ),
                ColdStartCallResult::new(
                    CallOutcome::Success {
                        output: Bytes::from(vec![0u8; 32]),
                        gas_used: 0,
                    },
                    StorageAccessList {
                        accounts: vec![pool, helper],
                        slots: vec![(pool, U256::from(7)), (pool, U256::from(8))],
                        ..Default::default()
                    },
                ),
                ColdStartCallResult::new(
                    CallOutcome::Success {
                        output: Bytes::from(vec![0u8; 32]),
                        gas_used: 0,
                    },
                    StorageAccessList {
                        accounts: vec![pool],
                        slots: vec![(pool, U256::from(1)), (pool, U256::from(9))],
                        ..Default::default()
                    },
                ),
            ],
            ..Default::default()
        };

        let ColdStartStep::Continue(next) = planner.on_results(&results, &EmptyView) else {
            panic!("expected Verify step");
        };
        assert_eq!(
            next.verify,
            vec![
                (pool, U256::from(1)),
                (pool, U256::from(2)),
                (pool, U256::from(7)),
                (pool, U256::from(8)),
                (pool, U256::from(9)),
            ]
        );
        assert_eq!(next.accounts, vec![helper, pool]);
    }

    mod discover_outcomes {
        use super::*;
        use crate::adapters::CallOutcome;
        use crate::adapters::cold_start::{
            ColdStartCallResult, ColdStartResults, ColdStartRunReport, ColdStartStep,
            StorageAccessList,
        };

        struct EmptyView;
        impl StateView for EmptyView {
            fn storage(&self, _: Address, _: U256) -> Option<U256> {
                None
            }
        }

        const POOL: Address = Address::repeat_byte(0xf5);

        fn registration() -> PoolRegistration {
            let meta = CurveMetadata::default()
                .with_coins([Address::repeat_byte(0x01), Address::repeat_byte(0x02)])
                .with_variant(CurveVariant::CryptoSwapNG);
            PoolRegistration::new(crate::adapters::PoolKey::Curve(POOL))
                .with_metadata(ProtocolMetadata::Curve(meta))
        }

        fn reverted() -> ColdStartCallResult {
            ColdStartCallResult::new(
                CallOutcome::Revert {
                    output: Bytes::new(),
                    gas_used: 0,
                },
                StorageAccessList::default(),
            )
        }

        fn returned(value: U256, slot: u64) -> ColdStartCallResult {
            ColdStartCallResult::new(
                CallOutcome::Success {
                    output: Bytes::from(value.to_be_bytes::<32>().to_vec()),
                    gas_used: 0,
                },
                StorageAccessList {
                    accounts: vec![POOL],
                    slots: vec![(POOL, U256::from(slot))],
                    ..Default::default()
                },
            )
        }

        /// Runs discovery on a 2-coin pool whose `get_dy` probes answer with `probes` (filled up
        /// with reverts) and whose `balances(i)` reads answer with `balances`; no ramp getter exists.
        fn discover(
            probes: impl Fn(usize) -> ColdStartCallResult,
            balances: Vec<ColdStartCallResult>,
        ) -> (usize, ColdStartStep, ColdStartOutcome) {
            discover_with_ramp(probes, balances, |_| reverted())
        }

        fn discover_with_ramp(
            probes: impl Fn(usize) -> ColdStartCallResult,
            balances: Vec<ColdStartCallResult>,
            ramp: impl Fn(usize) -> ColdStartCallResult,
        ) -> (usize, ColdStartStep, ColdStartOutcome) {
            let mut reg = registration();
            let mut planner = CurveAdapter::default()
                .cold_start_planner(&reg, ColdStartPolicy::Eager)
                .expect("planner created");
            let plan = planner.initial_plan(&EmptyView);
            let probe_count = plan.discover.len() - balances.len() - RAMP_GETTERS.len();
            let results = ColdStartResults {
                discovered: (0..probe_count)
                    .map(probes)
                    .chain(balances)
                    .chain((0..RAMP_GETTERS.len()).map(ramp))
                    .collect(),
                ..Default::default()
            };
            let step = planner.on_results(&results, &EmptyView);
            let outcome = planner.finish(&mut reg, &ColdStartRunReport::default());
            (plan.discover.len(), step, outcome)
        }

        #[test]
        fn a_crypto_pool_that_reverts_on_a_tiny_dx_is_discovered_at_a_larger_one() {
            let tiny_ones = DISCOVER_DXS.len() - 1;
            let (calls, step, _) = discover(
                |call| {
                    if call % DISCOVER_DXS.len() < tiny_ones {
                        reverted()
                    } else {
                        returned(U256::from(7), 3)
                    }
                },
                vec![returned(U256::from(1), 3), returned(U256::from(1), 4)],
            );

            assert_eq!(calls, 2 * DISCOVER_DXS.len() + 2 + RAMP_GETTERS.len());
            let ColdStartStep::Continue(next) = step else {
                panic!("expected the verify round");
            };
            assert_eq!(next.verify, vec![(POOL, U256::from(3))]);
        }

        #[test]
        fn the_ramp_slots_join_the_read_set_though_get_dy_skips_them_outside_a_ramp() {
            let (_, step, _) = discover_with_ramp(
                |_| returned(U256::from(7), 3),
                vec![returned(U256::from(1), 3), returned(U256::from(1), 4)],
                |getter| match getter {
                    4 => returned(U256::from(1), 7),
                    6 => returned(U256::from(1), 8),
                    _ => reverted(),
                },
            );

            let ColdStartStep::Continue(next) = step else {
                panic!("expected the verify round");
            };
            assert_eq!(
                next.verify,
                vec![
                    (POOL, U256::from(3)),
                    (POOL, U256::from(7)),
                    (POOL, U256::from(8))
                ]
            );
        }

        #[test]
        fn an_empty_pool_purges_its_balance_slots_instead_of_rediscovering() {
            let (_, step, outcome) = discover(
                |_| reverted(),
                vec![returned(U256::ZERO, 3), returned(U256::ZERO, 4)],
            );

            assert!(matches!(step, ColdStartStep::Done));
            let ColdStartOutcome::NeedsRepair(report, repair) = outcome else {
                panic!("expected a repair, got {outcome:?}");
            };
            assert_eq!(report.status, PoolStatus::Degraded);
            assert_eq!(
                repair,
                RepairAction::PurgeSlots {
                    address: POOL,
                    slots: vec![U256::from(3), U256::from(4)],
                }
            );
        }

        #[test]
        fn a_revert_while_the_pool_holds_balances_is_a_discover_failure() {
            let (_, _, outcome) = discover(
                |_| reverted(),
                vec![returned(U256::from(5), 3), returned(U256::from(6), 4)],
            );

            assert!(
                matches!(
                    outcome,
                    ColdStartOutcome::NeedsRepair(_, RepairAction::ColdStart { .. })
                ),
                "{outcome:?}"
            );
        }
    }
}
