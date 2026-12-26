//! A protocol whose logs announce changes without carrying them, loaded in two rounds.

use alloy_primitives::{Address, B256, Log, LogData, U256};
use evm_amm_state::adapters::{
    AdapterColdStartPlanner, AdapterEvent, AdapterEventKind, AdapterEventResult, AmmAdapter,
    ColdStartOutcome, ColdStartPlan, ColdStartPolicy, ColdStartReport, ColdStartResults,
    ColdStartRunReport, ColdStartStep, CustomPoolKey, EventSource, PoolKey, PoolRegistration,
    PoolStateDependencies, PoolStatus, ProtocolId, RepairAction, StateSlot, StateUpdate, StateView,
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
/// Its logs carry the new value, and its second slot lies in the vault all pools of this kind share.
pub const SHARED: &str = "shared";
/// Shares the same vault slot, but asks for its slots after every log.
pub const SHARED_WATCHED: &str = "shared-watched";
/// Every pool of this kind claims the vault slot for its own id after a log of the vault.
pub const CONFLICTING: &str = "conflicting";
pub const VAULT: Address = Address::repeat_byte(0xfa);

fn slots(protocol: &str, address: Address) -> [(Address, U256); 2] {
    let shared = matches!(protocol, SHARED | SHARED_WATCHED);
    let second = if shared { VAULT } else { address };
    [(address, SLOTS[0]), (second, SLOTS[1])]
}

pub struct WatchedAdapter(pub &'static str);

pub fn pool(chain: &Chain, protocol: &'static str, id: u8) -> PoolRegistration {
    let address = Address::repeat_byte(id);
    let value = U256::from(id);
    for (holder, slot) in slots(protocol, address) {
        chain.install(holder, AccountInfo::default(), &[(slot, value)]);
    }
    PoolRegistration::new(PoolKey::Custom(CustomPoolKey::Address {
        protocol,
        address,
    }))
}

/// Set both slots of the pool at `address` and announce it.
pub fn change(address: Address, value: u64) -> Tx {
    change_of(WATCHED, address, value)
}

pub fn change_of(protocol: &str, address: Address, value: u64) -> Tx {
    let value = U256::from(value);
    Tx::Raw {
        writes: slots(protocol, address)
            .map(|(holder, slot)| (holder, slot, value))
            .to_vec(),
        logs: vec![Log {
            address,
            data: LogData::new_unchecked(vec![CHANGED], value.to_be_bytes_vec().into()),
        }],
    }
}

impl AmmAdapter for WatchedAdapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::Custom(self.0)
    }

    fn event_sources(&self, pool: &PoolRegistration) -> Vec<EventSource> {
        let address = match self.0 {
            CONFLICTING => VAULT,
            _ => pool.key.address().expect("address keyed"),
        };
        vec![EventSource::direct(address, vec![CHANGED])]
    }

    fn state_dependencies(&self, pool: &PoolRegistration) -> PoolStateDependencies {
        let address = pool.key.address().expect("address keyed");
        PoolStateDependencies::default()
            .with_associated_addresses([address])
            .with_slots(slots(self.0, address).map(|(holder, slot)| StateSlot::new(holder, slot)))
    }

    fn cold_start_planner(
        &self,
        pool: &PoolRegistration,
        policy: ColdStartPolicy,
    ) -> Result<Box<dyn AdapterColdStartPlanner>, UnsupportedReason> {
        Ok(Box::new(Planner {
            slots: slots(self.0, pool.key.address().expect("address keyed")),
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
        let event = |quality| {
            AdapterEvent::new(
                pool.key.clone(),
                log.address,
                CHANGED,
                AdapterEventKind::Unknown,
                quality,
            )
        };
        if self.0 == SHARED {
            let value = U256::from_be_slice(&log.data.data);
            let updates = slots(self.0, log.address)
                .map(|(holder, slot)| StateUpdate::slot(holder, slot, value));
            return AdapterEventResult::event(event(UpdateQuality::Exact).with_updates(updates));
        }
        if self.0 == CONFLICTING {
            let id = pool.key.address().expect("address keyed")[0];
            let update = StateUpdate::slot(VAULT, SLOTS[1], U256::from(id));
            return AdapterEventResult::event(event(UpdateQuality::Exact).with_updates([update]));
        }
        let repair = if self.0 == RELOADED {
            RepairAction::ColdStart {
                pool: pool.key.clone(),
                policy: ColdStartPolicy::Eager,
            }
        } else {
            RepairAction::VerifySlots(slots(self.0, log.address).to_vec())
        };
        AdapterEventResult::event(event(UpdateQuality::RequiresRepair).with_repair(repair))
    }
}

struct Planner {
    slots: [(Address, U256); 2],
    policy: ColdStartPolicy,
    round: usize,
}

impl Planner {
    fn plan(&self) -> ColdStartPlan {
        let mut plan = ColdStartPlan::default();
        plan.verify.push(self.slots[self.round]);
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
        report.verified_slots = self.slots.to_vec();
        if run.failed_slots > 0 {
            let slots = report.verified_slots.clone();
            return ColdStartOutcome::NeedsRepair(report, RepairAction::VerifySlots(slots));
        }
        ColdStartOutcome::Ready(report)
    }
}
