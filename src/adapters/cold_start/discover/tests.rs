use std::collections::HashMap;

use alloy_primitives::keccak256;

use super::super::{
    AdapterColdStartPlanner, ColdStartPlan, ColdStartResults, ColdStartRunReport, ColdStartStep,
};
use super::*;
use crate::adapters::{
    AdapterRegistry, AmmAdapter, AmmColdStartOptions, AmmColdStartWorkerConfig, AmmRuntime,
    AmmRuntimeBaseline, AmmRuntimeConfig, CallOutcome, ColdStartOutcome, ColdStartPolicy,
    ColdStartReport, CustomPoolKey, EventSource, PoolRegistration, PoolStateDependencies,
    PoolStatus, ProtocolId, StateSlot, StateView, UnsupportedReason,
};
use chain::{Chain, header};

mod chain;

const PROTOCOL: &str = "discover-test";
/// The contract every pool's discover call runs.
const VAULT: Address = Address::repeat_byte(0x42);
/// The contract every pool needs verified code of.
const MANAGER: Address = Address::repeat_byte(0x43);
const MISSING: Address = Address::repeat_byte(0x44);
/// Returns `TIMESTAMP + SLOAD(0)`.
const VAULT_CODE: Bytes =
    Bytes::from_static(&[0x42, 0x5f, 0x54, 0x01, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
const MANAGER_CODE: Bytes = Bytes::from_static(&[0x5f, 0x5f, 0xf3]);

#[derive(Default)]
struct Memory {
    pools: Mutex<HashMap<PoolKey, ColdStartPoolHints>>,
    codes: Mutex<HashMap<B256, Bytes>>,
}

impl ColdStartMemory for Memory {
    fn recall(&self, pool: &PoolKey) -> Option<ColdStartPoolHints> {
        self.pools.lock().unwrap().get(pool).cloned()
    }

    fn remember(&self, pool: &PoolKey, hints: ColdStartPoolHints) {
        self.pools.lock().unwrap().insert(pool.clone(), hints);
    }

    fn code(&self, hash: B256) -> Option<Bytes> {
        self.codes.lock().unwrap().get(&hash).cloned()
    }

    fn remember_code(&self, codes: &[Bytes]) {
        let codes = codes.iter().map(|code| (keccak256(code), code.clone()));
        self.codes.lock().unwrap().extend(codes);
    }
}

fn pool(byte: u8) -> PoolKey {
    PoolKey::Custom(CustomPoolKey::Address {
        protocol: PROTOCOL,
        address: Address::repeat_byte(byte),
    })
}

/// A chain with blocks 500 and 501, where every slot holds 7 and 8.
fn chain() -> Chain {
    let blocks = [(500, 7), (501, 8)].map(|(number, value)| {
        let header = header(number);
        (header.hash, (header, U256::from(value)))
    });
    let accounts = [
        (VAULT, (U256::from(55), VAULT_CODE)),
        (MANAGER, (U256::from(66), MANAGER_CODE)),
    ];
    Chain::new(blocks.into(), accounts.into())
}

fn point(number: u64) -> AmmStatePoint {
    AmmStatePoint::post_block(1, number, header(number).hash)
}

fn fetcher(
    chain: &Chain,
    block: &Arc<DiscoverBlock>,
    pool: PoolKey,
    memory: Option<Arc<Memory>>,
) -> DiscoverRoundFetcher {
    let memory = memory.map(|memory| memory as Arc<dyn ColdStartMemory>);
    let provider = Arc::new(chain.provider());
    DiscoverRoundFetcher::from_provider(provider, Arc::clone(block), pool, memory, false)
}

/// Like [`fetcher`], with access lists enabled.
fn listing_fetcher(chain: &Chain, memory: Option<Arc<Memory>>) -> DiscoverRoundFetcher {
    let block = DiscoverBlocks::default().at(point(500));
    let provider = Arc::new(chain.provider());
    let memory = memory.map(|memory| memory as Arc<dyn ColdStartMemory>);
    DiscoverRoundFetcher::from_provider(provider, block, pool(1), memory, true)
}

fn access_list() -> serde_json::Value {
    serde_json::json!([
        {"address": VAULT, "storageKeys": [B256::ZERO]},
        {"address": MANAGER, "storageKeys": []},
    ])
}

fn round(fetcher: &DiscoverRoundFetcher, number: u64) -> DiscoverRoundOutput {
    let call = ColdStartCall::new(Address::ZERO, VAULT, Bytes::new());
    fetcher
        .fetch(point(number), &[VAULT], &[call])
        .unwrap_or_else(|error| panic!("round succeeds: {error}"))
}

fn returned(output: &DiscoverRoundOutput) -> U256 {
    match &output.discovered[0].result {
        CallOutcome::Success { output, .. } => U256::from_be_slice(output),
        other => panic!("call succeeds: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rounds_share_one_fork_per_block_and_no_state_between_blocks() {
    let (chain, blocks) = (chain(), DiscoverBlocks::default());
    let first = blocks.at(point(500));

    // Two pools at once, then a second round of one of them
    let rounds = [1, 2].map(|byte| {
        let fetcher = fetcher(&chain, &first, pool(byte), None);
        tokio::spawn(async move { returned(&round(&fetcher, 500)) })
    });
    for value in futures::future::join_all(rounds).await {
        assert_eq!(value.unwrap(), U256::from(1_700_000_500 + 7));
    }
    round(&fetcher(&chain, &first, pool(1), None), 500);
    assert_eq!(chain.count("eth_getBlockByHash"), 1);
    assert_eq!(chain.count("eth_chainId"), 0);
    assert_eq!(chain.count_for("eth_getBalance", VAULT), 1);
    assert_eq!(chain.count_for("eth_getStorageAt", VAULT), 1);

    // The next block starts empty; the old one lives as long as a job holds it
    let second = blocks.at(point(501));
    let value = returned(&round(&fetcher(&chain, &second, pool(1), None), 501));
    assert_eq!(value, U256::from(1_700_000_501 + 8));
    assert_eq!(chain.count("eth_getBlockByHash"), 2);
    assert!(Arc::ptr_eq(&first, &blocks.at(point(500))));

    let old = Arc::downgrade(&first);
    drop(first);
    assert!(old.upgrade().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn recalled_keys_load_in_bulk_with_fresh_values() {
    let (chain, memory) = (chain(), Arc::new(Memory::default()));
    memory.remember_code(&[VAULT_CODE]);
    memory.remember(
        &pool(1),
        ColdStartPoolHints {
            accounts: vec![VAULT, VAULT, MISSING],
            slots: vec![(VAULT, U256::ZERO)],
            code_hashes: HashMap::new(),
        },
    );
    let block = DiscoverBlocks::default().at(point(500));

    let output = round(&fetcher(&chain, &block, pool(1), Some(memory)), 500);

    assert_eq!(returned(&output), U256::from(1_700_000_500 + 7));
    assert_eq!(output.accounts[0].proof().balance, U256::from(55));
    assert_eq!(output.reads.slots, [(VAULT, U256::ZERO)]);
    assert!(output.reads.accounts.contains(&VAULT));
    assert_eq!(output.reads.code_hashes[&VAULT], keccak256(VAULT_CODE));
    assert_eq!(chain.count("eth_call"), 2);
    assert_eq!(chain.count("eth_getStorageAt"), 0);
    assert_eq!(chain.count_for("eth_getBalance", VAULT), 0);
    assert_eq!(chain.count_for("eth_getCode", VAULT), 0);

    let loaded = block.fork.get().unwrap().db.accounts().read().clone();
    assert!(
        !loaded.contains_key(&MISSING),
        "nothing proves this account"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_code_hint_never_reaches_the_fork() {
    let (chain, memory) = (chain(), Arc::new(Memory::default()));
    let hash = keccak256(VAULT_CODE);
    memory.codes.lock().unwrap().insert(hash, MANAGER_CODE);
    memory.remember(
        &pool(1),
        ColdStartPoolHints {
            accounts: vec![VAULT],
            ..ColdStartPoolHints::default()
        },
    );
    let block = DiscoverBlocks::default().at(point(500));

    let output = round(
        &fetcher(&chain, &block, pool(1), Some(Arc::clone(&memory))),
        500,
    );

    assert_eq!(output.accounts[0].code(), &VAULT_CODE);
    assert_eq!(chain.count_for("eth_getCode", VAULT), 1);
    assert_eq!(chain.count_for("eth_getBalance", VAULT), 0);
    assert_eq!(memory.code(hash), Some(VAULT_CODE));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_pool_preloads_its_access_list_once() {
    let chain = chain().with_access_list(access_list());
    let fetcher = listing_fetcher(&chain, None);

    let output = round(&fetcher, 500);
    round(&fetcher, 500);

    assert_eq!(returned(&output), U256::from(1_700_000_500 + 7));
    assert_eq!(chain.count("eth_createAccessList"), 1);
    assert_eq!(chain.count("eth_getStorageAt"), 0);
    for address in [VAULT, MANAGER] {
        assert_eq!(chain.count_for("eth_getBalance", address), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recalled_pool_asks_for_no_access_list() {
    let chain = chain().with_access_list(access_list());
    let memory = Arc::new(Memory::default());
    memory.remember(&pool(1), ColdStartPoolHints::default());

    round(&listing_fetcher(&chain, Some(memory)), 500);

    assert_eq!(chain.count("eth_createAccessList"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn without_an_access_list_the_round_reads_by_itself() {
    let chain = chain();

    let output = round(&listing_fetcher(&chain, None), 500);

    assert_eq!(returned(&output), U256::from(1_700_000_500 + 7));
    assert_eq!(chain.count("eth_createAccessList"), 1);
    assert_eq!(chain.count_for("eth_getStorageAt", VAULT), 1);
}

/// Discovers what [`VAULT`] reads, then verifies those slots.
struct TestAdapter;

impl AmmAdapter for TestAdapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::Custom(PROTOCOL)
    }

    fn event_sources(&self, _pool: &PoolRegistration) -> Vec<EventSource> {
        Vec::new()
    }

    fn state_dependencies(&self, _pool: &PoolRegistration) -> PoolStateDependencies {
        PoolStateDependencies::default()
            .with_associated_addresses([VAULT, MANAGER])
            .with_slots([StateSlot::new(VAULT, U256::ZERO)])
    }

    fn verified_code_targets(&self, _pool: &PoolRegistration) -> Vec<Address> {
        vec![MANAGER]
    }

    fn cold_start_planner(
        &self,
        _pool: &PoolRegistration,
        _policy: ColdStartPolicy,
    ) -> Result<Box<dyn AdapterColdStartPlanner>, UnsupportedReason> {
        Ok(Box::new(TestPlanner))
    }
}

struct TestPlanner;

impl AdapterColdStartPlanner for TestPlanner {
    fn initial_plan(&mut self, _state: &dyn StateView) -> ColdStartPlan {
        ColdStartPlan {
            accounts: vec![VAULT],
            discover: vec![ColdStartCall::new(Address::ZERO, VAULT, Bytes::new())],
            ..ColdStartPlan::default()
        }
    }

    fn on_results(&mut self, results: &ColdStartResults, _state: &dyn StateView) -> ColdStartStep {
        match results.discovered.first() {
            Some(call) => ColdStartStep::Continue(ColdStartPlan {
                verify: call.access.slots.clone(),
                ..ColdStartPlan::default()
            }),
            None => ColdStartStep::Done,
        }
    }

    fn finish(
        &mut self,
        pool: &mut PoolRegistration,
        _report: &ColdStartRunReport,
    ) -> ColdStartOutcome {
        pool.status = PoolStatus::Ready;
        let mut report = ColdStartReport::new(pool.key.clone(), ColdStartPolicy::Eager);
        report.status = PoolStatus::Ready;
        ColdStartOutcome::Ready(report)
    }
}

/// Cold-starts two pools one after the other through a fresh runtime and worker.
async fn start_two_pools(chain: &Chain, memory: Arc<Memory>, list: bool) {
    let provider = chain.provider();
    let mut cache = EvmCache::new(Arc::new(provider.clone())).await;
    cache.advance_block(&header(500)).unwrap();
    let mut registry = AdapterRegistry::new();
    registry.register_adapter(Arc::new(TestAdapter)).unwrap();
    let runtime = AmmRuntime::spawn(
        cache,
        registry,
        AmmRuntimeBaseline::from_verified_header(1, header(500)).unwrap(),
        AmmRuntimeConfig::default(),
    )
    .unwrap();
    let config = AmmColdStartWorkerConfig::default()
        .with_max_concurrency(1)
        .with_use_create_access_list(list);
    let _worker = runtime
        .attach_cold_start_worker_with_memory(provider, config, Some(memory))
        .await
        .unwrap();
    chain.clear_log();

    let pools = [1, 2].map(|byte| PoolRegistration::new(pool(byte)));
    runtime
        .queue_cold_start(pools.into(), AmmColdStartOptions::default())
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while runtime.latest_snapshot().registry().pool_count() < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("both pools become ready: {:?}", runtime.latest_status()));
    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_learns_in_one_start_and_saves_reads_in_the_next() {
    let (chain, memory) = (chain(), Arc::new(Memory::default()));
    tokio::task::LocalSet::new()
        .run_until(async {
            // Without knowledge: shared fork, and one code load for both pools
            let stale = ColdStartPoolHints {
                accounts: vec![MISSING],
                ..ColdStartPoolHints::default()
            };
            memory.remember(&pool(1), stale);
            start_two_pools(&chain, Arc::clone(&memory), false).await;
            assert_eq!(chain.count("eth_getBlockByHash"), 1);
            assert_eq!(chain.count("eth_chainId"), 0);
            assert_eq!(chain.count_for("eth_getCode", MANAGER), 1);
            // One discover read for both pools, and one verify read of each pool
            assert_eq!(chain.count_for("eth_getStorageAt", VAULT), 1 + 2);

            // Each pool reported what it read, replacing the stale entry
            for hints in [1, 2].map(|byte| memory.recall(&pool(byte)).unwrap()) {
                assert_eq!(hints.slots, [(VAULT, U256::ZERO)]);
                assert!(hints.accounts.contains(&VAULT));
                assert!(!hints.accounts.contains(&MISSING));
                assert_eq!(hints.code_hashes[&VAULT], keccak256(VAULT_CODE));
            }

            // With knowledge: discovery reads no code and no single slot
            start_two_pools(&chain, Arc::clone(&memory), false).await;
            assert_eq!(chain.count_for("eth_getCode", MANAGER), 0);
            assert_eq!(chain.count_for("eth_getCode", VAULT), 0);
            assert_eq!(chain.count_for("eth_getBalance", VAULT), 0);
            assert_eq!(chain.count("eth_getStorageAt"), 2, "verify reads only");
            assert_eq!(chain.count("eth_createAccessList"), 0);

            // Switched on, the worker asks for unknown pools only
            chain.clear_log();
            start_two_pools(&chain, Arc::default(), true).await;
            assert_eq!(chain.count("eth_createAccessList"), 2);
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_codeless_account_is_reported_outside_restrict_to() {
    const PRECOMPILE: Address =
        alloy_primitives::address!("0000000000000000000000000000000000000808");
    const PROBE: Address = Address::repeat_byte(0x45);
    const REVERTING: Address = Address::repeat_byte(0x46);
    // STATICCALL(0x808), then RETURN resp. REVERT
    let probe = |last: u8| {
        Bytes::from(vec![
            0x5f, 0x5f, 0x5f, 0x5f, 0x61, 0x08, 0x08, 0x5a, 0xfa, 0x5f, 0x5f, last,
        ])
    };
    let header = header(500);
    let accounts = [
        (PROBE, (U256::ZERO, probe(0xf3))),
        (REVERTING, (U256::ZERO, probe(0xfd))),
    ];
    let chain = Chain::new(
        [(header.hash, (header, U256::ZERO))].into(),
        accounts.into(),
    );
    let block = DiscoverBlocks::default().at(point(500));
    let calls = [PROBE, REVERTING].map(|to| {
        let mut call = ColdStartCall::new(Address::ZERO, to, Bytes::new());
        call.restrict_to = Some(vec![to]);
        call
    });

    let output = fetcher(&chain, &block, pool(1), None)
        .fetch(point(500), &[], &calls)
        .unwrap_or_else(|error| panic!("round succeeds: {error}"));

    assert!(matches!(
        output.discovered[0].result,
        CallOutcome::Success { .. }
    ));
    assert!(matches!(
        output.discovered[1].result,
        CallOutcome::Revert { .. }
    ));
    for call in &output.discovered {
        assert!(call.codeless_accounts.contains(&PRECOMPILE));
        assert!(call.codeless_accounts.is_sorted());
        assert!(!call.access.accounts.contains(&PRECOMPILE));
    }
}
