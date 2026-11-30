//! Uniswap V3 pools a Curve pool's rate oracle reads through `observe()` (e.g. a StableSwap-NG
//! oracle quoting a TWAP). Which observations the binary search reads depends on the query time
//! and the pool's `observationIndex`, so no traced read-set stays valid: cold start warms the
//! whole oracle surface (`slot0`, `liquidity`, the ring up to `observationCardinalityNext`) and
//! the Curve pool keeps it exact from the V3 pool's logs, unless that V3 pool is registered
//! itself and its own exact transitions already write the same cells.

use alloy_primitives::{Address, Log, U256};

use crate::adapters::cold_start::{SlotFetch, SlotOutcome};
use crate::adapters::uniswap_v3::{derive_v3_oracle_log, v3_oracle_topics};
use crate::adapters::v3_transition::uniswap_v3_oracle_slots;
use crate::adapters::{
    AdapterEvent, AdapterEventContext, AdapterEventKind, AdapterEventResult, AdapterRegistry,
    EventSource, PoolKey, PoolRegistration, ProtocolMetadata, RepairAction, StateView,
    UpdateQuality,
};

const SLOT0: U256 = U256::ZERO;
const LIQUIDITY: U256 = U256::from_limbs([4, 0, 0, 0]);
const RING_START: u64 = 8;
const RING_END: u64 = RING_START + u16::MAX as u64 + 1;

fn is_ring(slot: &U256) -> bool {
    *slot >= U256::from(RING_START) && *slot < U256::from(RING_END)
}

/// The external accounts whose traced reads look like `observe()` on a canonical Uniswap V3
/// pool: `slot0`, ring cells and at most `liquidity`.
pub(super) fn oracles_in(external: &[(Address, U256)]) -> Vec<Address> {
    let mut accounts: Vec<Address> = external.iter().map(|(account, _)| *account).collect();
    accounts.sort_unstable();
    accounts.dedup();
    accounts
        .into_iter()
        .filter(|account| {
            let slots: Vec<U256> = external
                .iter()
                .filter(|(address, _)| address == account)
                .map(|(_, slot)| *slot)
                .collect();
            slots.contains(&SLOT0)
                && slots.iter().any(is_ring)
                && slots
                    .iter()
                    .all(|slot| *slot == SLOT0 || *slot == LIQUIDITY || is_ring(slot))
        })
        .collect()
}

/// `slots` without the oracles' ring cells, plus their `slot0` and `liquidity`: the ring follows
/// from `slot0` in the next round.
pub(super) fn surface_heads(
    slots: Vec<(Address, U256)>,
    oracles: &[Address],
) -> Vec<(Address, U256)> {
    let mut heads: Vec<(Address, U256)> = slots
        .into_iter()
        .filter(|(address, slot)| !(oracles.contains(address) && is_ring(slot)))
        .chain(
            oracles
                .iter()
                .flat_map(|oracle| [(*oracle, SLOT0), (*oracle, LIQUIDITY)]),
        )
        .collect();
    heads.sort_unstable();
    heads.dedup();
    heads
}

/// The ring cells of every oracle, sized by the `slot0` this round fetched.
pub(super) fn rings(oracles: &[Address], fetched: &[SlotOutcome]) -> Vec<(Address, U256)> {
    oracles
        .iter()
        .filter_map(|oracle| {
            let slot0 = fetched
                .iter()
                .find(|outcome| outcome.address == *oracle && outcome.slot == SLOT0)?;
            let raw = match &slot0.fetch {
                SlotFetch::Value(value) => *value,
                _ => U256::ZERO,
            };
            Some((*oracle, raw))
        })
        .flat_map(|(oracle, raw)| {
            uniswap_v3_oracle_slots(raw)
                .into_iter()
                .filter(is_ring)
                .map(move |slot| (oracle, slot))
        })
        .collect()
}

pub(super) fn oracles_of(pool: &PoolRegistration) -> &[Address] {
    match &pool.metadata {
        ProtocolMetadata::Curve(metadata) => &metadata.v3_oracles,
        _ => &[],
    }
}

pub(super) fn event_sources(pool: &PoolRegistration) -> Vec<EventSource> {
    oracles_of(pool)
        .iter()
        .map(|oracle| EventSource::adapter_defined(*oracle, v3_oracle_topics()))
        .collect()
}

/// The Curve pool that keeps an oracle log's cells, unless the V3 pool is registered itself.
pub(super) fn route(log: &Log, registry: &AdapterRegistry) -> Option<PoolKey> {
    let topic0 = log.topics().first()?;
    if !v3_oracle_topics().contains(topic0)
        || registry.pool(&PoolKey::UniswapV3(log.address)).is_some()
    {
        return None;
    }
    registry
        .pools()
        .find(|pool| oracles_of(pool).contains(&log.address))
        .map(|pool| pool.key.clone())
}

/// The event of an oracle log routed to `pool`; `None` for a log of the pool itself. Without a
/// block context (no timestamp for `Oracle.write`) the surface is re-read instead.
pub(super) fn decode(
    pool: &PoolRegistration,
    log: &Log,
    view: &dyn StateView,
    context: Option<&AdapterEventContext>,
) -> Option<AdapterEventResult> {
    if !oracles_of(pool).contains(&log.address) {
        return None;
    }
    let topic0 = log.topics().first().copied().unwrap_or_default();
    let event = |updates, quality, repair| AdapterEvent {
        pool: pool.key.clone(),
        emitter: log.address,
        topic0,
        kind: kind(log),
        updates,
        quality,
        repair,
    };
    let reread = || {
        let surface = view
            .storage(log.address, SLOT0)
            .map(uniswap_v3_oracle_slots)
            .unwrap_or_else(|| vec![SLOT0, LIQUIDITY]);
        RepairAction::VerifySlots(
            surface
                .into_iter()
                .map(|slot| (log.address, slot))
                .collect(),
        )
    };

    let Some(context) = context else {
        return Some(AdapterEventResult::event(event(
            Vec::new(),
            UpdateQuality::ConservativeInvalidation,
            reread(),
        )));
    };
    Some(
        match derive_v3_oracle_log(log.address, log, view, context) {
            Ok(updates) => {
                AdapterEventResult::event(event(updates, UpdateQuality::Exact, RepairAction::None))
            }
            Err(error) => AdapterEventResult::event_with_error(
                event(
                    Vec::new(),
                    UpdateQuality::ConservativeInvalidation,
                    reread(),
                ),
                error,
            ),
        },
    )
}

fn kind(log: &Log) -> AdapterEventKind {
    match v3_oracle_topics()
        .iter()
        .position(|topic| log.topics().first() == Some(topic))
    {
        Some(0) => AdapterEventKind::Swap,
        Some(1) => AdapterEventKind::LiquidityAdded,
        Some(2) => AdapterEventKind::LiquidityRemoved,
        _ => AdapterEventKind::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORACLE: Address = Address::repeat_byte(0xe0);
    const HELPER: Address = Address::repeat_byte(0x0c);

    #[test]
    fn observe_reads_mark_a_v3_oracle_and_other_helpers_stay_plain() {
        let external = [
            (ORACLE, SLOT0),
            (ORACLE, U256::from(9)),
            (ORACLE, U256::from(0x49)),
            (HELPER, SLOT0),
            (HELPER, U256::from(5)),
        ];

        assert_eq!(oracles_in(&external), [ORACLE]);
    }

    #[test]
    fn a_known_oracle_is_verified_from_its_slot0_and_liquidity_and_its_ring_resized() {
        let heads = surface_heads(
            vec![(ORACLE, U256::from(0x49)), (HELPER, U256::from(5))],
            &[ORACLE],
        );
        let slot0 = SlotOutcome {
            address: ORACLE,
            slot: SLOT0,
            fetch: SlotFetch::Value(U256::from(2) << 216_usize),
        };

        assert_eq!(
            heads,
            [
                (HELPER, U256::from(5)),
                (ORACLE, SLOT0),
                (ORACLE, LIQUIDITY)
            ]
        );
        assert_eq!(
            rings(&[ORACLE], &[slot0]),
            [(ORACLE, U256::from(8)), (ORACLE, U256::from(9))]
        );
    }
}
