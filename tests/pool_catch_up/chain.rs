//! An in-process pubsub node: canonical blocks with real EVM state, served over Alloy's transport boundary.
// Every test target that includes this file uses another part of it.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, Log as PrimitiveLog, LogData, TxKind, U256};
#[cfg(feature = "alloy1")]
use alloy_transport::{TransportErrorKind, TransportResult};
#[cfg(feature = "alloy2")]
use alloy2_transport::{TransportErrorKind, TransportResult};
use evm_amm_state::alloy_consensus::Header as ConsensusHeader;
use evm_amm_state::alloy_network::Network;
use evm_amm_state::alloy_provider::RootProvider;
use evm_amm_state::alloy_pubsub::{ConnectionHandle, PubSubConnect};
use evm_amm_state::alloy_rpc_client::RpcClient;
use evm_amm_state::alloy_rpc_types_eth::{
    Block as RpcBlock, Filter, Header as RpcHeader, Log as RpcLog,
};
use evm_amm_state::revm::context::TxEnv;
use evm_amm_state::revm::context::result::ExecutionResult;
use evm_amm_state::revm::database::InMemoryDB;
use evm_amm_state::revm::state::{AccountInfo, Bytecode, EvmState};
use evm_amm_state::revm::{Context, DatabaseCommit, ExecuteEvm, MainBuilder, MainContext};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

pub const GENESIS: u64 = 500;
const CALLER: Address = Address::repeat_byte(0xca);

/// One transaction of a mined block.
#[derive(Clone)]
pub enum Tx {
    /// Execute `data` against `to` and keep its logs and writes.
    Call { to: Address, data: Bytes },
    /// Apply given writes and logs without executing code.
    Raw {
        writes: Vec<(Address, U256, U256)>,
        logs: Vec<PrimitiveLog>,
    },
}

#[derive(Clone)]
struct Block {
    header: RpcHeader,
    logs: Vec<RpcLog>,
    state: InMemoryDB,
}

impl Block {
    fn storage(&self, address: Address, slot: U256) -> U256 {
        self.state
            .cache
            .accounts
            .get(&address)
            .and_then(|account| account.storage.get(&slot).copied())
            .unwrap_or_default()
    }
}

/// One answered read request and every storage slot it touched.
#[derive(Clone, Debug)]
pub struct Read {
    pub block: u64,
    pub slots: BTreeSet<(Address, U256)>,
}

struct Subscription {
    id: String,
    filter: Option<Filter>,
    connection: mpsc::UnboundedSender<Value>,
}

type Hook = Arc<dyn Fn(&Chain, &str) -> Result<(), String> + Send + Sync>;

struct State {
    blocks: BTreeMap<u64, Block>,
    subscriptions: Vec<Subscription>,
    connections: Vec<mpsc::UnboundedSender<Value>>,
    requests: Vec<(String, Value)>,
    reads: Vec<Read>,
    hook: Option<Hook>,
    error_code: i64,
    delay: Duration,
    muted: bool,
    salt: u64,
    next_subscription: u64,
}

#[derive(Clone)]
pub struct Chain {
    state: Arc<Mutex<State>>,
    held: watch::Sender<HashSet<String>>,
}

impl Chain {
    pub fn new() -> Self {
        let genesis = Block {
            header: header(GENESIS, B256::ZERO, 0, &[]),
            logs: Vec::new(),
            state: InMemoryDB::default(),
        };
        Self {
            state: Arc::new(Mutex::new(State {
                blocks: BTreeMap::from([(GENESIS, genesis)]),
                subscriptions: Vec::new(),
                connections: Vec::new(),
                requests: Vec::new(),
                reads: Vec::new(),
                hook: None,
                error_code: -32000,
                delay: Duration::ZERO,
                muted: false,
                salt: 0,
                next_subscription: 1,
            })),
            held: watch::channel(HashSet::new()).0,
        }
    }

    pub async fn provider<N: Network>(&self) -> TransportResult<RootProvider<N>> {
        Ok(RootProvider::new(
            RpcClient::connect_pubsub(self.clone()).await?,
        ))
    }

    /// Place a contract into the head state.
    pub fn install(&self, address: Address, account: AccountInfo, slots: &[(U256, U256)]) {
        let mut state = self.state.lock().unwrap();
        let head = state.blocks.last_entry().unwrap().into_mut();
        head.state.insert_account_info(address, account);
        for (slot, value) in slots {
            head.state
                .insert_account_storage(address, *slot, *value)
                .unwrap();
        }
    }

    pub fn head(&self) -> RpcHeader {
        let state = self.state.lock().unwrap();
        state.blocks.last_key_value().unwrap().1.header.clone()
    }

    pub fn header(&self, number: u64) -> RpcHeader {
        self.state.lock().unwrap().blocks[&number].header.clone()
    }

    pub fn storage(&self, number: u64, address: Address, slot: U256) -> U256 {
        self.state.lock().unwrap().blocks[&number].storage(address, slot)
    }

    /// Append one block and announce it: the header first, then its logs.
    pub fn mine(&self, transactions: &[Tx]) -> RpcHeader {
        let mut state = self.state.lock().unwrap();
        let parent = state.blocks.last_key_value().unwrap().1.clone();
        let number = parent.header.inner.number + 1;
        let timestamp = parent.header.inner.timestamp + 1;
        let mut database = parent.state;
        let logs = transactions
            .iter()
            .enumerate()
            .flat_map(|(index, transaction)| {
                apply(&mut database, number, timestamp, transaction)
                    .into_iter()
                    .map(move |log| (index as u64, log))
            })
            .collect::<Vec<_>>();
        let header = header(number, parent.header.hash, state.salt, &logs);
        let logs = logs
            .into_iter()
            .enumerate()
            .map(|(log_index, (transaction_index, inner))| RpcLog {
                inner,
                block_hash: Some(header.hash),
                block_number: Some(number),
                block_timestamp: None,
                transaction_hash: Some(B256::from(U256::from(
                    number * 1_000 + state.salt * 1_000_000 + transaction_index + 1,
                ))),
                transaction_index: Some(transaction_index),
                log_index: Some(log_index as u64),
                removed: false,
            })
            .collect::<Vec<_>>();
        state.blocks.insert(
            number,
            Block {
                header: header.clone(),
                logs: logs.clone(),
                state: database,
            },
        );
        if !state.muted {
            state.announce(&header, &logs);
        }
        header
    }

    /// Drop every block from `number` on; blocks mined next carry other hashes.
    pub fn reorg(&self, number: u64) {
        let mut state = self.state.lock().unwrap();
        let dropped = state.blocks.split_off(&number);
        state.salt += 1;
        for mut log in dropped.into_values().rev().flat_map(|block| block.logs) {
            log.removed = true;
            state.announce_log(&log);
        }
    }

    /// While muted, blocks are mined without announcing them; requests are still answered.
    pub fn mute(&self, muted: bool) {
        self.state.lock().unwrap().muted = muted;
    }

    pub fn announce_head(&self) {
        let state = self.state.lock().unwrap();
        let head = state.blocks.last_key_value().unwrap().1;
        state.announce(&head.header, &head.logs);
    }

    pub fn disconnect(&self) {
        let mut state = self.state.lock().unwrap();
        state.subscriptions.clear();
        for connection in state.connections.drain(..) {
            let _ = connection.send(Value::Null);
        }
    }

    /// Leave every request for `method` unanswered until [`Self::release`].
    pub fn hold(&self, method: &str) {
        self.held.send_modify(|held| {
            held.insert(method.to_owned());
        });
    }

    pub fn release(&self, method: &str) {
        self.held.send_modify(|held| {
            held.remove(method);
        });
    }

    pub fn set_delay(&self, delay: Duration) {
        self.state.lock().unwrap().delay = delay;
    }

    /// Answer the hook's errors with this JSON-RPC code.
    pub fn refuse_with(&self, code: i64) {
        self.state.lock().unwrap().error_code = code;
    }

    /// Run `hook` with the method of every request just before it is answered; its error is the answer.
    pub fn on_request(
        &self,
        hook: impl Fn(&Chain, &str) -> Result<(), String> + Send + Sync + 'static,
    ) {
        self.state.lock().unwrap().hook = Some(Arc::new(hook));
    }

    pub fn reads(&self) -> Vec<Read> {
        self.state.lock().unwrap().reads.clone()
    }

    pub fn requests(&self, method: &str) -> Vec<Value> {
        let state = self.state.lock().unwrap();
        state
            .requests
            .iter()
            .filter(|(requested, _)| requested == method)
            .map(|(_, params)| params.clone())
            .collect()
    }

    pub async fn wait_for_requests(&self, method: &str, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.requests(method).len() < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{method} was not requested {count} times"));
    }

    /// Wait until new heads are announced to someone.
    pub async fn wait_for_subscriber(&self) {
        while self.state.lock().unwrap().subscriptions.is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn answer(&self, request: Value, connection: mpsc::UnboundedSender<Value>) {
        let method = request["method"].as_str().unwrap().to_owned();
        let params = request["params"].clone();
        let (delay, hook) = {
            let mut state = self.state.lock().unwrap();
            state.requests.push((method.clone(), params.clone()));
            (state.delay, state.hook.clone())
        };
        let _ = self
            .held
            .subscribe()
            .wait_for(|held| !held.contains(&method))
            .await;
        tokio::time::sleep(delay).await;
        let answer = hook
            .map_or(Ok(()), |hook| hook(self, &method))
            .and_then(|()| {
                self.state
                    .lock()
                    .unwrap()
                    .answer(&method, &params, &connection)
            });
        let body = match answer {
            Ok(result) => json!({"jsonrpc":"2.0","id":request["id"],"result":result}),
            Err(message) => {
                json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":self.state.lock().unwrap().error_code,"message":message}})
            }
        };
        let _ = connection.send(body);
    }
}

impl State {
    fn announce(&self, header: &RpcHeader, logs: &[RpcLog]) {
        for subscription in self.subscriptions.iter().filter(|sub| sub.filter.is_none()) {
            subscription.notify(serde_json::to_value(header).unwrap());
        }
        for log in logs {
            self.announce_log(log);
        }
    }

    fn announce_log(&self, log: &RpcLog) {
        for subscription in &self.subscriptions {
            if subscription
                .filter
                .as_ref()
                .is_some_and(|filter| matches(filter, log))
            {
                subscription.notify(serde_json::to_value(log).unwrap());
            }
        }
    }

    fn answer(
        &mut self,
        method: &str,
        params: &Value,
        connection: &mpsc::UnboundedSender<Value>,
    ) -> Result<Value, String> {
        match method {
            "eth_chainId" => Ok(json!("0x1")),
            "eth_blockNumber" => Ok(json!(format!(
                "{:#x}",
                self.blocks.last_key_value().unwrap().0
            ))),
            "eth_subscribe" => {
                let id = format!("{:#x}", self.next_subscription);
                self.next_subscription += 1;
                let filter = (params[0] == "logs")
                    .then(|| serde_json::from_value(params[1].clone()).unwrap());
                self.subscriptions.push(Subscription {
                    id: id.clone(),
                    filter,
                    connection: connection.clone(),
                });
                Ok(json!(id))
            }
            "eth_unsubscribe" => {
                self.subscriptions
                    .retain(|subscription| json!(subscription.id) != params[0]);
                Ok(json!(true))
            }
            "eth_getLogs" => self.logs(params),
            "eth_getBlockByNumber" | "eth_getBlockByHash" => Ok(self
                .find(&params[0])
                .map(|block| {
                    let block: RpcBlock = RpcBlock::empty(block.header.clone());
                    serde_json::to_value(block).unwrap()
                })
                .unwrap_or(Value::Null)),
            "eth_call" => self.call(params),
            "eth_getStorageAt" => {
                let address: Address = serde_json::from_value(params[0].clone()).unwrap();
                let slot: U256 = serde_json::from_value(params[1].clone()).unwrap();
                let block = self.find(&params[2]).ok_or("header not found")?;
                let value = block.storage(address, slot);
                self.reads.push(Read {
                    block: block.header.inner.number,
                    slots: BTreeSet::from([(address, slot)]),
                });
                Ok(json!(B256::from(value)))
            }
            other => Err(format!("unsupported request {other}")),
        }
    }

    fn find(&self, id: &Value) -> Option<&Block> {
        let id = id.get("blockHash").or(id.get("blockNumber")).unwrap_or(id);
        let id = id.as_str()?;
        if id.len() == 66 {
            return self
                .blocks
                .values()
                .find(|block| format!("{:#x}", block.header.hash) == id);
        }
        match id {
            "latest" => self.blocks.values().next_back(),
            number => u64::from_str_radix(number.trim_start_matches("0x"), 16)
                .ok()
                .and_then(|number| self.blocks.get(&number)),
        }
    }

    fn logs(&self, params: &Value) -> Result<Value, String> {
        let filter: Filter = serde_json::from_value(params[0].clone()).unwrap();
        let head = *self.blocks.last_key_value().unwrap().0;
        let blocks: Vec<_> = match filter.get_block_hash() {
            Some(hash) => vec![
                self.blocks
                    .values()
                    .find(|block| block.header.hash == hash)
                    .ok_or("unknown block")?,
            ],
            None => self
                .blocks
                .range(
                    filter.get_from_block().unwrap_or(head)..=filter.get_to_block().unwrap_or(head),
                )
                .map(|(_, block)| block)
                .collect(),
        };
        let logs = blocks
            .iter()
            .flat_map(|block| &block.logs)
            .filter(|log| matches(&filter, log))
            .collect::<Vec<_>>();
        Ok(serde_json::to_value(logs).unwrap())
    }

    fn call(&mut self, params: &Value) -> Result<Value, String> {
        let block = self.find(&params[1]).ok_or("header not found")?;
        let number = block.header.inner.number;
        let timestamp = block.header.inner.timestamp;
        let mut database = block.state.clone();
        for (address, account) in params[2].as_object().into_iter().flatten() {
            let address = address.parse().unwrap();
            let code: Bytes = serde_json::from_value(account["code"].clone()).unwrap();
            let code = Bytecode::new_raw(code);
            let mut info = database
                .cache
                .accounts
                .get(&address)
                .map(|account| account.info.clone())
                .unwrap_or_default();
            info.code_hash = code.hash_slow();
            info.code = Some(code);
            database.insert_account_info(address, info);
        }
        let to = params[0]["to"].as_str().unwrap().parse().unwrap();
        let input = params[0].get("input").or(params[0].get("data")).cloned();
        let input = input.map_or(Bytes::new(), |input| serde_json::from_value(input).unwrap());
        let (result, touched) = execute(&mut database, number, timestamp, to, input);
        self.reads.push(Read {
            block: number,
            slots: touched
                .iter()
                .flat_map(|(address, account)| account.storage.keys().map(|slot| (*address, *slot)))
                .collect(),
        });
        match result {
            ExecutionResult::Success { output, .. } => Ok(json!(output.into_data())),
            other => Err(format!("execution failed: {other:?}")),
        }
    }
}

impl Subscription {
    fn notify(&self, result: Value) {
        let _ = self.connection.send(
            json!({"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":self.id,"result":result}}),
        );
    }
}

fn matches(filter: &Filter, log: &RpcLog) -> bool {
    filter.matches_address(log.inner.address) && filter.matches_topics(log.inner.data.topics())
}

fn header(number: u64, parent_hash: B256, salt: u64, logs: &[(u64, PrimitiveLog)]) -> RpcHeader {
    RpcHeader::new(ConsensusHeader {
        parent_hash,
        number,
        timestamp: 1_700_000_000 + number,
        base_fee_per_gas: Some(100),
        beneficiary: Address::repeat_byte(0xcb),
        gas_limit: 30_000_000,
        mix_hash: B256::repeat_byte(0xab),
        logs_bloom: logs.iter().map(|(_, log)| log).collect(),
        extra_data: Bytes::from(salt.to_be_bytes().to_vec()),
        ..ConsensusHeader::default()
    })
}

fn apply(
    database: &mut InMemoryDB,
    number: u64,
    timestamp: u64,
    transaction: &Tx,
) -> Vec<PrimitiveLog<LogData>> {
    match transaction {
        Tx::Call { to, data } => {
            let (result, touched) = execute(database, number, timestamp, *to, data.clone());
            let ExecutionResult::Success { logs, .. } = result else {
                panic!("mined transaction failed: {result:?}");
            };
            database.commit(touched);
            logs
        }
        Tx::Raw { writes, logs } => {
            for (address, slot, value) in writes {
                database
                    .insert_account_storage(*address, *slot, *value)
                    .unwrap();
            }
            logs.clone()
        }
    }
}

fn execute(
    database: &mut InMemoryDB,
    number: u64,
    timestamp: u64,
    to: Address,
    data: Bytes,
) -> (ExecutionResult, EvmState) {
    let mut evm = Context::mainnet()
        .with_db(database)
        .modify_cfg_chained(|config| {
            config.disable_nonce_check = true;
            config.disable_balance_check = true;
            config.disable_base_fee = true;
            config.tx_gas_limit_cap = Some(u64::MAX);
        })
        .modify_block_chained(|block| {
            block.number = U256::from(number);
            block.timestamp = U256::from(timestamp);
        })
        .build_mainnet();
    let transaction = TxEnv::builder()
        .caller(CALLER)
        .kind(TxKind::Call(to))
        .data(data)
        .gas_limit(500_000_000)
        .build()
        .unwrap();
    let executed = evm.transact(transaction).unwrap();
    (executed.result, executed.state)
}

impl PubSubConnect for Chain {
    fn is_local(&self) -> bool {
        true
    }

    async fn connect(&self) -> TransportResult<ConnectionHandle> {
        let (handle, mut interface) = ConnectionHandle::new();
        let (outgoing, mut frames) = mpsc::unbounded_channel::<Value>();
        self.state
            .lock()
            .map_err(|_| TransportErrorKind::backend_gone())?
            .connections
            .push(outgoing.clone());
        let chain = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    frame = frames.recv() => {
                        let Some(frame) = frame.filter(|frame| !frame.is_null()) else { break };
                        let frame = serde_json::from_str(&frame.to_string()).unwrap();
                        if interface.send_to_frontend(frame).is_err() { break }
                    }
                    request = interface.recv_from_frontend() => {
                        let Some(request) = request else { break };
                        let connection = outgoing.clone();
                        let request = serde_json::from_str(request.get()).unwrap();
                        let chain = chain.clone();
                        tokio::spawn(async move { chain.answer(request, connection).await });
                    }
                }
            }
            interface.close_with_error();
        });
        Ok(handle.with_retry_interval(Duration::from_millis(10)))
    }
}
