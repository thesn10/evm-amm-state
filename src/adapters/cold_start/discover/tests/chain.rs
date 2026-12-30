//! A scripted chain behind a recording JSON-RPC transport.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

#[cfg(feature = "alloy1")]
use alloy_json_rpc::{RequestPacket, ResponsePacket};
use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
#[cfg(feature = "alloy1")]
use alloy_transport::{TransportError, TransportFut};
#[cfg(feature = "alloy2")]
use alloy2_json_rpc::{RequestPacket, ResponsePacket};
#[cfg(feature = "alloy2")]
use alloy2_transport::{TransportError, TransportFut};
use evm_fork_cache::bulk_storage::ACCOUNT_FIELDS_EXTRACTOR_CODE;
use serde_json::{Value, json};
use tower::Service;

use crate::alloy_consensus::Header as ConsensusHeader;
use crate::alloy_network::AnyNetwork;
use crate::alloy_provider::RootProvider;
use crate::alloy_rpc_client::RpcClient;
use crate::alloy_rpc_types_eth::{Block, Header};

/// Accounts with their balance and code, and one storage value per block for every slot.
#[derive(Clone)]
pub(super) struct Chain {
    blocks: HashMap<B256, (Header, U256)>,
    accounts: HashMap<Address, (U256, Bytes)>,
    log: Arc<Mutex<Vec<(String, String)>>>,
    access_list: Option<Value>,
}

impl Chain {
    pub(super) fn new(
        blocks: HashMap<B256, (Header, U256)>,
        accounts: HashMap<Address, (U256, Bytes)>,
    ) -> Self {
        Self {
            blocks,
            accounts,
            log: Arc::default(),
            access_list: None,
        }
    }

    /// Answers `eth_createAccessList` with `items`; without it the method is unsupported.
    pub(super) fn with_access_list(mut self, items: Value) -> Self {
        self.access_list = Some(json!({"accessList": items, "gasUsed": "0x5208"}));
        self
    }

    pub(super) fn provider(&self) -> RootProvider<AnyNetwork> {
        RootProvider::new(RpcClient::new(self.clone(), true))
    }

    /// Requests of `method`, counted over all targets.
    pub(super) fn count(&self, method: &str) -> usize {
        let log = self.log.lock().unwrap();
        log.iter().filter(|(asked, _)| asked == method).count()
    }

    /// Requests of `method` for `address`.
    pub(super) fn count_for(&self, method: &str, address: Address) -> usize {
        let request = (method.to_owned(), format!("{address:?}"));
        let log = self.log.lock().unwrap();
        log.iter().filter(|asked| **asked == request).count()
    }

    pub(super) fn clear_log(&self) {
        self.log.lock().unwrap().clear();
    }

    fn account(&self, address: &Value) -> (U256, Bytes) {
        let address: Address = serde_json::from_value(address.clone()).unwrap();
        self.accounts.get(&address).cloned().unwrap_or_default()
    }

    fn value_at(&self, block: &Value) -> U256 {
        let hash: B256 = serde_json::from_value(block["blockHash"].clone()).unwrap();
        self.blocks[&hash].1
    }

    fn answer(&self, method: &str, params: &Value) -> Option<Value> {
        let target = params[0]["to"].as_str().or(params[0].as_str());
        let target = target.unwrap_or_default().to_lowercase();
        self.log.lock().unwrap().push((method.to_owned(), target));
        match method {
            "eth_getBlockByHash" => {
                let hash: B256 = serde_json::from_value(params[0].clone()).unwrap();
                let header = self.blocks.get(&hash)?.0.clone();
                let block: Block = Block::empty(header);
                serde_json::to_value(block).ok()
            }
            "eth_chainId" => Some(json!("0x1")),
            "eth_getBalance" => Some(json!(self.account(&params[0]).0)),
            "eth_getTransactionCount" => Some(json!("0x1")),
            "eth_getCode" => Some(json!(self.account(&params[0]).1)),
            "eth_getStorageAt" => Some(json!(B256::from(self.value_at(&params[2])))),
            "eth_call" => Some(json!(self.call(params))),
            "eth_createAccessList" => self.access_list.clone(),
            _ => None,
        }
    }

    /// Runs one of the two bulk programs, told apart by the overriding code.
    fn call(&self, params: &Value) -> Bytes {
        let input = params[0].get("input").or(params[0].get("data")).unwrap();
        let input: Bytes = serde_json::from_value(input.clone()).unwrap();
        let program = Bytes::from_static(ACCOUNT_FIELDS_EXTRACTOR_CODE).to_string();
        let is_accounts = params[2].to_string().contains(&program);
        input
            .chunks(32)
            .flat_map(|word| {
                if !is_accounts {
                    return self.value_at(&params[1]).to_be_bytes_vec();
                }

                let account = self.accounts.get(&Address::from_slice(&word[12..]));
                let hash = account.map_or(B256::ZERO, |(_, code)| keccak256(code));
                let balance = account.map_or(U256::ZERO, |(balance, _)| *balance);
                [balance.to_be_bytes_vec(), hash.to_vec()].concat()
            })
            .collect()
    }
}

impl Service<RequestPacket> for Chain {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        let chain = self.clone();
        Box::pin(async move {
            // Gives concurrent callers the chance to ask for the same thing.
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;

            let request: Value = serde_json::from_str(&serde_json::to_string(&request).unwrap())
                .expect("request is JSON");
            let answer = |request: &Value| {
                let method = request["method"].as_str().unwrap();
                match chain.answer(method, &request["params"]) {
                    Some(result) => json!({"jsonrpc":"2.0","id":request["id"],"result":result}),
                    None => json!({"jsonrpc":"2.0","id":request["id"],
                        "error":{"code":-32601,"message":"unsupported"}}),
                }
            };
            let response = match &request {
                Value::Array(batch) => batch.iter().map(answer).collect(),
                single => answer(single),
            };
            Ok(serde_json::from_str(&response.to_string()).expect("response packet"))
        })
    }
}

pub(super) fn header(number: u64) -> Header {
    Header::new(ConsensusHeader {
        number,
        timestamp: 1_700_000_000 + number,
        base_fee_per_gas: Some(100),
        gas_limit: 30_000_000,
        ..ConsensusHeader::default()
    })
}
