//! Discover rounds of all pools of a worker over one fork backend per base block.

use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use alloy_primitives::{Address, B256, Bytes, KECCAK256_EMPTY, U256};
use evm_fork_cache::bulk_storage::{AccountFieldsSample, BulkCallConfig, fetch_slots_bulk};
use evm_fork_cache::cache::{AccountProof, EvmCache};
use evm_fork_cache::cold_start::PreparedAccountValue;
use evm_fork_cache::foundry_fork_db::{BlockchainDb, SharedBackend, cache::BlockchainDbMeta};
use evm_fork_cache::multicall::MULTICALL3_ADDRESS;
use evm_fork_cache::revm::primitives::hardfork::SpecId;
use evm_fork_cache::revm::state::{AccountInfo, Bytecode};
use tokio::sync::OnceCell;

use super::memory::{ColdStartMemory, ColdStartPoolHints, known_code};
use super::{
    AmmStatePoint, COLD_START_RPC_RETRY_DELAYS_MS, ColdStartCall, ColdStartCallResult,
    PreparedColdStartError, fetch_account_fields_bulk_with_retry, fetch_verified_code,
    is_transient_rpc_message,
};
use crate::adapters::PoolKey;
use crate::alloy_eips::BlockId;
use crate::alloy_network::{AnyNetwork, AnyRpcHeader};
use crate::alloy_provider::Provider;
use crate::alloy_rpc_types_eth::TransactionRequest;

/// Output of one background `accounts` + `discover` round.
pub(crate) struct DiscoverRoundOutput {
    pub(crate) discovered: Vec<ColdStartCallResult>,
    pub(crate) accounts: Vec<PreparedAccountValue>,
    /// Everything the round read, also outside `restrict_to`.
    pub(crate) reads: ColdStartPoolHints,
}

type DiscoverFetchFn = dyn Fn(
        AmmStatePoint,
        &[Address],
        &[ColdStartCall],
    ) -> Result<DiscoverRoundOutput, PreparedColdStartError>
    + Send
    + Sync;

/// One pool's handle that executes `plan.accounts` and `plan.discover` on a temporary
/// hash-pinned [`EvmCache`], returning call traces and captured bytecode.
#[derive(Clone)]
pub(crate) struct DiscoverRoundFetcher {
    fetch: Arc<DiscoverFetchFn>,
}

impl DiscoverRoundFetcher {
    pub(crate) fn new<F>(fetch: F) -> Self
    where
        F: Fn(
                AmmStatePoint,
                &[Address],
                &[ColdStartCall],
            ) -> Result<DiscoverRoundOutput, PreparedColdStartError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            fetch: Arc::new(fetch),
        }
    }

    /// Discovers `pool` on `block`, preloading recalled keys, or else listed ones if enabled.
    pub(crate) fn from_provider<P>(
        provider: Arc<P>,
        block: Arc<DiscoverBlock>,
        pool: PoolKey,
        memory: Option<Arc<dyn ColdStartMemory>>,
        use_create_access_list: bool,
    ) -> Self
    where
        P: Provider<AnyNetwork> + Send + Sync + 'static,
    {
        let preloaded = AtomicBool::new(false);
        Self::new(move |baseline, accounts, calls| {
            debug_assert_eq!(baseline, block.baseline);
            let memory = memory.as_deref();
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    let fork = block.fork(&provider).await?;
                    // Warm the fork once, at the first round that has something to go by
                    if !preloaded.load(Ordering::Relaxed) {
                        let mut hints = memory.and_then(|memory| memory.recall(&pool));
                        if hints.is_none() && use_create_access_list && !calls.is_empty() {
                            let provider = provider.as_ref();
                            hints = Some(listed_keys(provider, baseline, accounts, calls).await);
                        }
                        if let Some(hints) = hints {
                            preloaded.store(true, Ordering::Relaxed);
                            preload(provider.as_ref(), baseline, &fork.db, hints, memory).await;
                        }
                    }

                    execute_discover_round(fork, baseline, accounts, calls, memory).await
                })
            })
        })
    }

    pub(super) fn fetch(
        &self,
        baseline: AmmStatePoint,
        accounts: &[Address],
        calls: &[ColdStartCall],
    ) -> Result<DiscoverRoundOutput, PreparedColdStartError> {
        (self.fetch)(baseline, accounts, calls)
    }
}

/// The base blocks a worker discovers on: the latest one, and older ones while a job uses them.
#[derive(Default)]
pub(crate) struct DiscoverBlocks {
    held: Mutex<HeldBlocks>,
}

#[derive(Default)]
struct HeldBlocks {
    latest: Option<Arc<DiscoverBlock>>,
    in_use: Vec<Weak<DiscoverBlock>>,
}

impl DiscoverBlocks {
    /// The shared state of `baseline`; a new block replaces the latest one.
    pub(crate) fn at(&self, baseline: AmmStatePoint) -> Arc<DiscoverBlock> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let shared = held
            .in_use
            .iter()
            .filter_map(Weak::upgrade)
            .find(|block| block.baseline == baseline);
        if let Some(shared) = shared {
            return shared;
        }

        let block = Arc::new(DiscoverBlock {
            baseline,
            fork: OnceCell::new(),
        });
        held.latest = Some(Arc::clone(&block));
        held.in_use.retain(|block| block.strong_count() > 0);
        held.in_use.push(Arc::downgrade(&block));
        block
    }
}

/// Fork state at exactly one block hash, loaded by the first round that needs it.
pub(crate) struct DiscoverBlock {
    baseline: AmmStatePoint,
    fork: OnceCell<BlockFork>,
}

struct BlockFork {
    backend: SharedBackend,
    db: BlockchainDb,
    header: AnyRpcHeader,
}

impl DiscoverBlock {
    /// The fork; concurrent callers wait for one header request, a failed one is repeated.
    async fn fork<P>(&self, provider: &Arc<P>) -> Result<&BlockFork, PreparedColdStartError>
    where
        P: Provider<AnyNetwork> + Send + Sync + 'static,
    {
        self.fork
            .get_or_try_init(|| async {
                let header =
                    fetch_header_with_retry(provider.as_ref(), self.baseline.block_hash()).await?;
                let db = BlockchainDb::new(BlockchainDbMeta::default(), None);
                let backend = SharedBackend::spawn_backend(
                    Arc::clone(provider),
                    db.clone(),
                    Some(block_id(self.baseline)),
                )
                .await;

                Ok(BlockFork {
                    backend,
                    db,
                    header,
                })
            })
            .await
    }
}

fn block_id(baseline: AmmStatePoint) -> BlockId {
    BlockId::from((baseline.block_hash(), Some(true)))
}

async fn fetch_header_with_retry<P>(
    provider: &P,
    hash: B256,
) -> Result<AnyRpcHeader, PreparedColdStartError>
where
    P: Provider<AnyNetwork>,
{
    let mut delays = COLD_START_RPC_RETRY_DELAYS_MS.into_iter();
    loop {
        let reason = match provider.get_block_by_hash(hash).await {
            Ok(Some(block)) if block.header.hash == hash => return Ok(block.header.clone()),
            Ok(Some(block)) => format!("asked for block {hash}, got {}", block.header.hash),
            Ok(None) => format!("block not found: {hash}"),
            Err(error) => error.to_string(),
        };
        match delays.next() {
            Some(delay) if is_transient_rpc_message(&reason) => {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }
            _ => return Err(PreparedColdStartError::DiscoverFetch(reason)),
        }
    }
}

/// The keys the provider says `calls` read; a failed list only leaves its keys out.
async fn listed_keys<P>(
    provider: &P,
    baseline: AmmStatePoint,
    accounts: &[Address],
    calls: &[ColdStartCall],
) -> ColdStartPoolHints
where
    P: Provider<AnyNetwork>,
{
    let lists = futures::future::join_all(calls.iter().map(|call| async move {
        let request = TransactionRequest::default()
            .from(call.from)
            .to(call.to)
            .input(call.calldata.clone().into());
        let listed = provider
            .create_access_list(&request.into())
            .block_id(block_id(baseline))
            .await;

        listed.ok()
    }))
    .await;

    // A reverted call still names what it read up to the revert
    let items: Vec<_> = lists
        .into_iter()
        .flatten()
        .flat_map(|list| list.access_list.0)
        .collect();
    let targets = calls.iter().map(|call| call.to);
    let listed = items.iter().map(|item| item.address);
    let slots = items.iter().flat_map(|item| {
        let keys = item.storage_keys.iter();
        keys.map(|key| (item.address, U256::from_be_bytes(key.0)))
    });

    ColdStartPoolHints {
        accounts: accounts
            .iter()
            .copied()
            .chain(targets)
            .chain(listed)
            .collect(),
        slots: slots.collect(),
        ..ColdStartPoolHints::default()
    }
}

/// Reads the hinted keys missing in `db` in bulk; a failed read is left to the round itself.
async fn preload<P>(
    provider: &P,
    baseline: AmmStatePoint,
    db: &BlockchainDb,
    hints: ColdStartPoolHints,
    memory: Option<&dyn ColdStartMemory>,
) where
    P: Provider<AnyNetwork>,
{
    let block = block_id(baseline);
    tokio::join!(
        preload_accounts(provider, block, db, hints.accounts, memory),
        preload_slots(provider, block, db, hints.slots),
    );
}

async fn preload_accounts<P>(
    provider: &P,
    block: BlockId,
    db: &BlockchainDb,
    accounts: Vec<Address>,
    memory: Option<&dyn ColdStartMemory>,
) where
    P: Provider<AnyNetwork>,
{
    // The bulk program runs at the Multicall3 address and cannot see its real code.
    let missing: Vec<Address> = {
        let loaded = db.accounts().read();
        BTreeSet::from_iter(accounts)
            .into_iter()
            .filter(|address| *address != MULTICALL3_ADDRESS && !loaded.contains_key(address))
            .collect()
    };
    let Ok(samples) = fetch_account_fields_bulk_with_retry(provider, &missing, block).await else {
        return;
    };

    let verified =
        futures::future::join_all(samples.into_iter().map(|(address, sample)| async move {
            let info = verified_account(provider, block, address, sample, memory).await?;
            Some((address, info))
        }))
        .await;

    let mut loaded = db.accounts().write();
    for (address, info) in verified.into_iter().flatten() {
        loaded.entry(address).or_insert(info);
    }
}

/// The account behind `sample`, or `None` if the bulk read does not prove all of it.
async fn verified_account<P>(
    provider: &P,
    block: BlockId,
    address: Address,
    sample: AccountFieldsSample,
    memory: Option<&dyn ColdStartMemory>,
) -> Option<AccountInfo>
where
    P: Provider<AnyNetwork>,
{
    let code = match sample.code_hash {
        B256::ZERO => return None,
        // Without balance and code only the nonce, which the sample lacks, makes it exist.
        KECCAK256_EMPTY if sample.balance.is_zero() => return None,
        KECCAK256_EMPTY => Bytes::new(),
        hash => fetch_verified_code(provider, address, hash, block, memory)
            .await
            .ok()?,
    };
    let code = Bytecode::new_raw_checked(code).ok()?;

    // `EXTCODEHASH` calls carry no nonce; quotes neither check nor observe it.
    Some(AccountInfo::new(sample.balance, 0, sample.code_hash, code))
}

async fn preload_slots<P>(
    provider: &P,
    block: BlockId,
    db: &BlockchainDb,
    slots: Vec<(Address, U256)>,
) where
    P: Provider<AnyNetwork>,
{
    let missing: Vec<(Address, U256)> = {
        let loaded = db.storage().read();
        BTreeSet::from_iter(slots)
            .into_iter()
            .filter(|(address, slot)| {
                !loaded
                    .get(address)
                    .is_some_and(|slots| slots.contains_key(slot))
            })
            .collect()
    };
    let fetched = fetch_slots_bulk(provider, missing, block, BulkCallConfig::default()).await;

    let mut loaded = db.storage().write();
    for (address, slot, value) in fetched {
        if let Ok(value) = value {
            loaded.entry(address).or_default().insert(slot, value);
        }
    }
}

async fn execute_discover_round(
    fork: &BlockFork,
    baseline: AmmStatePoint,
    accounts: &[Address],
    calls: &[ColdStartCall],
    memory: Option<&dyn ColdStartMemory>,
) -> Result<DiscoverRoundOutput, PreparedColdStartError> {
    let mut cache = EvmCache::from_backend_with_header(
        fork.backend.clone(),
        fork.db.clone(),
        block_id(baseline),
        baseline.chain_id(),
        &fork.header,
        SpecId::CANCUN,
    );
    cache.set_block_gas_limit(None);

    let mut touched: BTreeSet<Address> = accounts.iter().copied().collect();
    for &address in accounts {
        cache
            .ensure_account(address)
            .await
            .map_err(|error| PreparedColdStartError::DiscoverFetch(error.to_string()))?;
    }

    let mut discovered = Vec::with_capacity(calls.len());
    for call in calls {
        touched.insert(call.to);
        let (result, mut access) = cache
            .call_raw_with_access_list(call.from, call.to, call.calldata.clone())
            .map_err(|error| PreparedColdStartError::DiscoverFetch(error.to_string()))?;
        touched.extend(access.accounts.iter().copied());
        touched.extend(access.slots.iter().map(|(address, _)| *address));
        // Narrowed to the codeless ones once the round's code is known
        let codeless_accounts = access.accounts.iter().copied().collect::<Vec<_>>();
        if let Some(list) = &call.restrict_to {
            let keep: HashSet<Address> = list.iter().copied().collect();
            access.slots.retain(|(address, _)| keep.contains(address));
            access.accounts.retain(|address| keep.contains(address));
        }
        discovered.push(ColdStartCallResult {
            result: result.into(),
            access: access.into(),
            codeless_accounts,
        });
    }

    let captured_accounts = capture_code(&fork.db, touched);
    let captured_set: HashSet<Address> = captured_accounts.iter().map(|a| a.address()).collect();
    for call in &mut discovered {
        call.access
            .accounts
            .retain(|address| captured_set.contains(address));
        call.codeless_accounts
            .retain(|address| !captured_set.contains(address));
        call.codeless_accounts.sort_unstable();
        call.codeless_accounts.dedup();
    }
    if let Some(memory) = memory {
        remember_new_code(memory, &captured_accounts);
    }

    Ok(DiscoverRoundOutput {
        discovered,
        reads: round_reads(&mut cache, &captured_accounts),
        accounts: captured_accounts,
    })
}

/// The touched accounts that have runtime code.
fn capture_code(db: &BlockchainDb, touched: BTreeSet<Address>) -> Vec<PreparedAccountValue> {
    let loaded = db.accounts().read();
    touched
        .into_iter()
        .filter_map(|address| {
            let info = loaded.get(&address)?;
            let code = info.code.as_ref()?.original_bytes();
            if code.is_empty() {
                return None;
            }

            let proof = AccountProof {
                storage_hash: B256::ZERO,
                balance: info.balance,
                nonce: info.nonce,
                code_hash: info.code_hash,
                slots: Vec::new(),
            };
            Some(PreparedAccountValue::new(address, proof, code))
        })
        .collect()
}

fn remember_new_code(memory: &dyn ColdStartMemory, accounts: &[PreparedAccountValue]) {
    let new: Vec<Bytes> = accounts
        .iter()
        .filter(|account| known_code(Some(memory), account.proof().code_hash).is_none())
        .map(|account| account.code().clone())
        .collect();
    if !new.is_empty() {
        memory.remember_code(&new);
    }
}

/// Every key the round pulled from the shared backend into its own fresh cache layer.
fn round_reads(cache: &mut EvmCache, captured: &[PreparedAccountValue]) -> ColdStartPoolHints {
    let read = &cache.db_mut().cache.accounts;
    ColdStartPoolHints {
        accounts: read.keys().copied().collect(),
        slots: read
            .iter()
            .flat_map(|(address, account)| account.storage.keys().map(|slot| (*address, *slot)))
            .collect(),
        code_hashes: captured
            .iter()
            .map(|account| (account.address(), account.proof().code_hash))
            .collect(),
    }
}

#[cfg(test)]
mod tests;
