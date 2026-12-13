#![cfg(all(feature = "live-runtime", feature = "curve"))]

use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

#[cfg(feature = "alloy1")]
use alloy_json_rpc::{RequestPacket, Response, ResponsePacket, ResponsePayload, SerializedRequest};
use alloy_primitives::{Address, B256, Bytes, Log, U256, hex, keccak256};
#[cfg(feature = "alloy1")]
use alloy_transport::{TransportError, TransportFut, mock::Asserter};
#[cfg(feature = "alloy2")]
use alloy2_json_rpc::{
    RequestPacket, Response, ResponsePacket, ResponsePayload, SerializedRequest,
};
#[cfg(feature = "alloy2")]
use alloy2_transport::{TransportError, TransportFut, mock::Asserter};
use anyhow::Result;
use evm_amm_state::adapters::{
    AdapterRegistry, AmmCanonicalBatch, AmmColdStartWorkerConfig, AmmRuntime, AmmRuntimeBaseline,
    AmmRuntimeConfig, CurveAdapter, CurveMetadata, PoolKey, PoolRegistration, PoolStatus,
    ProtocolMetadata,
};
use evm_amm_state::alloy_consensus::Header as ConsensusHeader;
use evm_amm_state::alloy_provider::{RootProvider, network::AnyNetwork};
use evm_amm_state::alloy_rpc_client::RpcClient;
use evm_amm_state::alloy_rpc_types_eth::{Header as RpcHeader, Log as RpcLog};
use evm_amm_state::revm::Database;
use evm_fork_cache::bulk_storage::ACCOUNT_FIELDS_EXTRACTOR_CODE;
use evm_fork_cache::cache::{EvmCache, EvmOverlay};
use evm_fork_cache::reactive::{
    BlockRef, ChainStatus, InputSource, ReactiveContext, ReactiveInput, ReactiveInputBatch,
    ReactiveInputRecord,
};
use evm_fork_cache::{AccountPatch, StateUpdate};
use tower::Service;

const POOL: Address = Address::repeat_byte(0x21);
const STETH: Address = Address::repeat_byte(0xae);
const WETH: Address = Address::repeat_byte(0xc0);
const OWN_SLOT: U256 = U256::from_limbs([1, 0, 0, 0]);
const FOREIGN_SLOT: U256 = U256::from_limbs([10, 0, 0, 0]);

/// Answers every post-event read with `1000 + ` the value the cache was seeded with.
#[derive(Clone)]
struct PostEventState;

impl PostEventState {
    fn answer(single: &SerializedRequest) -> Response {
        let method = single.method().to_owned();
        let params = single
            .params()
            .map(|raw| raw.get().to_ascii_lowercase())
            .unwrap_or_default();
        let foreign = params.contains(&hex::encode(STETH));

        let value = match method.as_str() {
            "eth_getStorageAt" => {
                serde_json::json!(B256::from(U256::from(if foreign { 1_010 } else { 1_001 })))
            }
            "eth_call" if params.contains(&hex::encode(ACCOUNT_FIELDS_EXTRACTOR_CODE)) => {
                serde_json::json!(words([U256::from(1_005), U256::from(1)]))
            }
            "eth_call" if foreign => serde_json::json!(words([U256::from(1_010)])),
            "eth_call" => serde_json::json!(words([U256::from(1_001)])),
            other => panic!("unexpected method {other}"),
        };

        Response {
            id: single.id().clone(),
            payload: ResponsePayload::Success(
                serde_json::value::to_raw_value(&value).expect("valid json"),
            ),
        }
    }
}

impl Service<RequestPacket> for PostEventState {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        let response = match request {
            RequestPacket::Single(single) => ResponsePacket::Single(Self::answer(&single)),
            RequestPacket::Batch(batch) => {
                ResponsePacket::Batch(batch.iter().map(Self::answer).collect())
            }
        };
        Box::pin(async move { Ok(response) })
    }
}

fn words(values: impl IntoIterator<Item = U256>) -> Bytes {
    values
        .into_iter()
        .flat_map(|value| value.to_be_bytes::<32>())
        .collect::<Vec<_>>()
        .into()
}

fn header(number: u64, parent_hash: B256) -> RpcHeader {
    RpcHeader::new(ConsensusHeader {
        parent_hash,
        number,
        timestamp: 1_700_000_000 + number,
        base_fee_per_gas: Some(100),
        gas_limit: 30_000_000,
        ..ConsensusHeader::default()
    })
}

/// Block `number` holding one StableSwap `TokenExchange` of [`POOL`].
fn exchange_block(parent: &RpcHeader) -> AmmCanonicalBatch {
    let sealed = header(parent.inner.number + 1, parent.hash);
    let block = BlockRef {
        number: sealed.inner.number,
        hash: sealed.hash,
        parent_hash: Some(parent.hash),
        timestamp: Some(sealed.inner.timestamp),
    };
    let topics = vec![
        keccak256("TokenExchange(address,int128,uint256,int128,uint256)"),
        B256::ZERO,
    ];
    let record = ReactiveInputRecord::new(
        ReactiveInput::Log(RpcLog {
            inner: Log::new_unchecked(POOL, topics, words([U256::ZERO; 4])),
            block_hash: Some(block.hash),
            block_number: Some(block.number),
            transaction_hash: Some(B256::repeat_byte(0xe1)),
            transaction_index: Some(0),
            log_index: Some(0),
            ..RpcLog::default()
        }),
        ReactiveContext {
            chain_id: Some(1),
            source: InputSource::Synthetic,
            chain_status: ChainStatus::Included {
                block,
                confirmations: 0,
            },
            block: Some(block),
            transaction_index: Some(0),
            log_index: Some(0),
        },
    );

    AmmCanonicalBatch::from_verified_block(1, sealed, 0, ReactiveInputBatch::new(vec![record]))
        .expect("block coherent")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_native_pool_event_refreshes_foreign_slots_and_the_balance() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let baseline = header(500, B256::ZERO);
            let offline = RootProvider::<AnyNetwork>::new(RpcClient::mocked(Asserter::new()));
            let mut cache = EvmCache::new(Arc::new(offline)).await;
            cache.advance_block(&baseline)?;
            cache.apply_updates(&[
                StateUpdate::slot(POOL, OWN_SLOT, U256::from(1)),
                StateUpdate::slot(STETH, FOREIGN_SLOT, U256::from(10)),
                StateUpdate::account_upsert(POOL, AccountPatch::default().balance(U256::from(5))),
            ]);

            // The catalog lists the pool's ETH as WETH.
            let metadata = CurveMetadata::default()
                .with_coins([WETH, STETH])
                .with_discovered_slots([OWN_SLOT])
                .with_external_slots([(STETH, FOREIGN_SLOT)])
                .with_native_currency();
            let mut registration = PoolRegistration::new(PoolKey::Curve(POOL))
                .with_state_address(POOL)
                .with_metadata(ProtocolMetadata::Curve(metadata));
            registration.status = PoolStatus::Ready;

            let mut registry = AdapterRegistry::new();
            registry.register_adapter(Arc::new(CurveAdapter::default()))?;
            registry.register_pool(registration)?;

            let runtime = AmmRuntime::spawn(
                cache,
                registry,
                AmmRuntimeBaseline::from_verified_header(1, baseline.clone())?,
                AmmRuntimeConfig::default(),
            )?;
            let _worker = runtime
                .attach_cold_start_worker(
                    RootProvider::<AnyNetwork>::new(RpcClient::new(PostEventState, true)),
                    AmmColdStartWorkerConfig::default(),
                )
                .await?;
            let mut snapshots = runtime.subscribe_snapshots();

            runtime.ingest_batch(exchange_block(&baseline)).await?;

            let expected = [1_001, 1_010, 1_005].map(U256::from);
            let mut seen = [U256::ZERO; 3];
            let repaired = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let cache = snapshots.borrow_and_update().cache_snapshot();
                    let account = EvmOverlay::new(cache, None).basic(POOL);
                    let latest = runtime.latest_snapshot();
                    seen = [
                        latest
                            .cache()
                            .storage_value(POOL, OWN_SLOT)
                            .unwrap_or_default(),
                        latest
                            .cache()
                            .storage_value(STETH, FOREIGN_SLOT)
                            .unwrap_or_default(),
                        account
                            .ok()
                            .flatten()
                            .map(|info| info.balance)
                            .unwrap_or_default(),
                    ];
                    if seen == expected {
                        break;
                    }
                    snapshots.changed().await.expect("runtime remains alive");
                }
            })
            .await;
            assert!(
                repaired.is_ok(),
                "own slot, foreign slot, balance: {seen:?}"
            );

            runtime.shutdown().await?;
            Ok(())
        })
        .await
}
