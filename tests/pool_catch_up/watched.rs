//! A protocol whose logs announce changes without carrying them, loaded in two rounds.
#![allow(dead_code)]

use alloy_primitives::{Address, B256, Log, LogData, U256};
use evm_amm_state::adapters::{
    AdapterColdStartPlanner, AdapterEvent, AdapterEventKind, AdapterEventResult, AmmAdapter,
    ColdStartOutcome, ColdStartPlan, ColdStartPolicy, ColdStartReport, ColdStartResults,
    ColdStartRunReport, ColdStartStep, CustomPoolKey, EventSource, PoolKey, PoolRegistration,
    PoolStateDependencies, PoolStatus, ProtocolId, RepairAction, StateSlot, StateView,
    UnsupportedReason, UpdateQuality,
};
use evm_amm_state::revm::state::AccountInfo;

use crate::chain::{Chain, Tx};

const CHANGED: B256 = B256::repeat_byte(0xc4);

/// The two slots of a watched pool, both holding its latest value.
pub const SLOTS: [U256; 2] = [U256::ZERO, U256::from_limbs([1, 0, 0, 0])];

/// Asks for a full reload after every log instead of its two slots.
pub const RELOADED: &str = "reloaded";
pub const WATCHED: &str = "watched";

pub struct WatchedAdapter(pub &'static str);

pub fn pool(chain: &Chain, protocol: &'static str, id: u8) -> PoolRegistration {
    let address = Address::repeat_byte(id);
    let value = U256::from(id);
    chain.install(
        address,
        AccountInfo::default(),
        &SLOTS.map(|slot| (slot, value)),
    );
    PoolRegistration::new(PoolKey::Custom(CustomPoolKey::Address {
        protocol,
        address,
    }))
}

/// Set both slots of the pool at `address` and announce it.
pub fn change(address: Address, value: u64) -> Tx {
    Tx::Raw {
        writes: SLOTS
            .map(|slot| (address, slot, U256::from(value)))
            .to_vec(),
        logs: vec![Log {
            address,
            data: LogData::new_unchecked(vec![CHANGED], Default::default()),
        }],
    }
}

impl AmmAdapter for WatchedAdapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::Custom(self.0)
    }

    fn event_sources(&self, pool: &PoolRegistration) -> Vec<EventSource> {
        let address = pool.key.address().expect("address keyed");
        vec![EventSource::direct(address, vec![CHANGED])]
    }

    fn state_dependencies(&self, pool: &PoolRegistration) -> PoolStateDependencies {
        let address = pool.key.address().expect("address keyed");
        PoolStateDependencies::default()
            .with_associated_addresses([address])
            .with_slots(SLOTS.map(|slot| StateSlot::new(address, slot)))
    }

    fn cold_start_planner(
        &self,
        pool: &PoolRegistration,
        policy: ColdStartPolicy,
    ) -> Result<Box<dyn AdapterColdStartPlanner>, UnsupportedReason> {
        Ok(Box::new(Planner {
            address: pool.key.address().expect("address keyed"),
            policy,
            round: 0,
        }))
    }

    fn decode_event(
        &self,
        pool: &PoolRegistration,
        log: &Log,
        _view: &dyn StateView,
    ) -> AdapterEventResult {
        let repair = if self.0 == RELOADED {
            RepairAction::ColdStart {
                pool: pool.key.clone(),
                policy: ColdStartPolicy::Eager,
            }
        } else {
            RepairAction::VerifySlots(SLOTS.map(|slot| (log.address, slot)).to_vec())
        };
        AdapterEventResult::event(
            AdapterEvent::new(
                pool.key.clone(),
                log.address,
                CHANGED,
                AdapterEventKind::Unknown,
                UpdateQuality::RequiresRepair,
            )
            .with_repair(repair),
        )
    }
}

struct Planner {
    address: Address,
    policy: ColdStartPolicy,
    round: usize,
}

impl Planner {
    fn plan(&self) -> ColdStartPlan {
        let mut plan = ColdStartPlan::default();
        plan.verify.push((self.address, SLOTS[self.round]));
        plan
    }
}

impl AdapterColdStartPlanner for Planner {
    fn initial_plan(&mut self, _state: &dyn StateView) -> ColdStartPlan {
        self.plan()
    }

    fn on_results(&mut self, _results: &ColdStartResults, _state: &dyn StateView) -> ColdStartStep {
        self.round += 1;
        if self.round == SLOTS.len() {
            return ColdStartStep::Done;
        }
        ColdStartStep::Continue(self.plan())
    }

    fn finish(
        &mut self,
        pool: &mut PoolRegistration,
        run: &ColdStartRunReport,
    ) -> ColdStartOutcome {
        pool.status = PoolStatus::Ready;
        let mut report = ColdStartReport::new(pool.key.clone(), self.policy);
        report.status = PoolStatus::Ready;
        report.verified_slots = SLOTS.map(|slot| (self.address, slot)).to_vec();
        if run.failed_slots > 0 {
            let slots = report.verified_slots.clone();
            return ColdStartOutcome::NeedsRepair(report, RepairAction::VerifySlots(slots));
        }
        ColdStartOutcome::Ready(report)
    }
}
