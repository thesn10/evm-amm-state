//! What earlier cold starts can hint to later ones, kept by the embedding application.

use std::collections::HashMap;

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};

use crate::adapters::PoolKey;

/// What one pool's discover rounds read: keys and code hashes, never chain values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColdStartPoolHints {
    /// Accounts whose balance or code was read.
    pub accounts: Vec<Address>,
    /// Storage slots that were read.
    pub slots: Vec<(Address, U256)>,
    /// Hash of the runtime code seen at each account that has any.
    pub code_hashes: HashMap<Address, B256>,
}

impl ColdStartPoolHints {
    /// Unions `other` into these hints, sorted and without duplicates.
    pub(super) fn merge(&mut self, other: Self) {
        self.accounts.extend(other.accounts);
        self.accounts.sort_unstable();
        self.accounts.dedup();

        self.slots.extend(other.slots);
        self.slots.sort_unstable();
        self.slots.dedup();

        self.code_hashes.extend(other.code_hashes);
    }
}

/// Memory shared by the cold starts of one worker and, if persisted, of later runs.
///
/// Answers are hints: every account and slot is read again at the pool's base block, and
/// code is used only if it hashes to the `EXTCODEHASH` read there. A stale or wrong
/// answer costs a read, never correctness. Calls are synchronous on worker threads.
pub trait ColdStartMemory: Send + Sync {
    /// What the last successful discovery of `pool` read.
    fn recall(&self, pool: &PoolKey) -> Option<ColdStartPoolHints>;

    /// Replaces what is known about `pool`.
    fn remember(&self, pool: &PoolKey, hints: ColdStartPoolHints);

    /// Runtime code that should hash to `hash`.
    fn code(&self, hash: B256) -> Option<Bytes>;

    /// Keeps runtime codes read from the chain; other pools should see them at once.
    fn remember_code(&self, codes: &[Bytes]);
}

/// Code from `memory` that really hashes to `hash`.
pub(super) fn known_code(memory: Option<&dyn ColdStartMemory>, hash: B256) -> Option<Bytes> {
    memory?
        .code(hash)
        .filter(|code| !code.is_empty() && keccak256(code) == hash)
}
