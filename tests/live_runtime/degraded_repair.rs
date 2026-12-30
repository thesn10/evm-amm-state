//! A degraded pool is always repaired again or reported.

use super::*;
use evm_amm_state::adapters::{AmmRuntimeHandle, PoolRuntimeState};

/// Answers every `eth_call` of a cold start with one non-zero word per requested word.
#[derive(Clone)]
struct EchoWords {
    pool_code_hash: B256,
}

impl Service<RequestPacket> for EchoWords {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        let params = request
            .requests()
            .first()
            .and_then(|request| request.params())
            .map_or_else(String::new, |params| params.get().to_owned());
        let input = serde_json::from_str::<serde_json::Value>(&params)
            .ok()
            .and_then(|params| {
                let call = &params[0];
                let input = call.get("input").or_else(|| call.get("data"))?;
                Some(input.as_str()?.len().saturating_sub(2) / 64)
            })
            .unwrap_or(0);
        let fetches_code = request.requests()[0].method() == "eth_getCode";
        let reply = if fetches_code {
            Bytes::from_static(&[0])
        } else if is_account_fields_call(&params) {
            encoded_words(
                (0..input).flat_map(|_| [U256::ZERO, U256::from_be_bytes(self.pool_code_hash.0)]),
            )
        } else {
            encoded_words(std::iter::repeat_n(U256::from(1), input))
        };
        let asserter = Asserter::new();
        asserter.push_success(&reply);
        MockTransport::new(asserter).call(request)
    }
}

fn echo_provider() -> RootProvider<AnyNetwork> {
    let pool_code_hash = uniswap_v2_pair_runtime_code_hash();
    provider_with_code_hash(pool_code_hash)
}

fn provider_with_code_hash(pool_code_hash: B256) -> RootProvider<AnyNetwork> {
    RootProvider::new(RpcClient::new(EchoWords { pool_code_hash }, true))
}

/// Feeds empty blocks until the pool is ready again.
async fn blocks_until_ready(
    runtime: &AmmRuntimeHandle,
    instance: &PoolInstanceId,
    mut block: u64,
) -> Result<()> {
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let snapshot = runtime.latest_snapshot();
        if snapshot
            .registry()
            .pool(instance)
            .is_some_and(|pool| pool.status == PoolStatus::Ready)
        {
            return Ok(());
        }
        block += 1;
        runtime.ingest_batch(empty_canonical_batch(block)).await?;
    }
    anyhow::bail!(
        "pool stayed {:?}, failures: {:?}",
        runtime.latest_status().pool_state(instance),
        runtime.latest_status().failures().collect::<Vec<_>>()
    )
}

fn pancake_registration(pool: Address) -> PoolRegistration {
    let layout = V3StorageLayout::pancake(10);
    PoolRegistration::new(PoolKey::PancakeV3(pool))
        .with_metadata(ProtocolMetadata::PancakeV3(
            V3Metadata::default()
                .with_token0(Address::repeat_byte(0xa0))
                .with_token1(Address::repeat_byte(0xa1))
                .with_fee(500)
                .with_tick_spacing(10)
                .with_storage_layout(layout),
        ))
        .with_state_address(pool)
        .with_status(PoolStatus::Ready)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pancake_swap_purge_is_reloaded_until_the_pool_is_ready() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut cache = setup_cache().await;
            align_cache(&mut cache, 500);
            let pool = Address::repeat_byte(0x9c);
            let mut registry = AdapterRegistry::new();
            registry.register_adapter(Arc::new(ConcentratedLiquidityAdapter::default()))?;
            registry.register_pool(pancake_registration(pool))?;
            let runtime = AmmRuntime::spawn(
                cache,
                registry,
                runtime_baseline(500),
                AmmRuntimeConfig::default(),
            )?;
            let instance = runtime
                .latest_snapshot()
                .registry()
                .pool_instance(&PoolKey::PancakeV3(pool))
                .expect("pool active")
                .clone();
            let worker = runtime
                .attach_cold_start_worker(
                    provider_with_code_hash(keccak256([0])),
                    AmmColdStartWorkerConfig::default(),
                )
                .await?;

            let swap = keccak256(
                "Swap(address,address,int256,int256,uint160,uint128,int24,uint128,uint128)",
            );
            let log = PrimitiveLog::new_unchecked(
                pool,
                vec![swap, B256::ZERO, B256::ZERO],
                encoded_words(std::iter::repeat_n(U256::from(1), 7)),
            );
            let degraded = runtime
                .ingest_batch(canonical_primitive_log_batch(
                    501,
                    runtime.interest_revision(),
                    log,
                ))
                .await?;
            assert!(matches!(
                degraded.pool_changes(),
                [change] if change.kind() == AmmPoolChangeKind::Degraded
            ));

            blocks_until_ready(&runtime, &instance, 501).await?;

            worker.shutdown();
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_degraded_without_a_repair_action_is_reloaded() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut cache = setup_cache().await;
            align_cache(&mut cache, 500);
            let pool = Address::repeat_byte(0x9d);
            let mut registry = AdapterRegistry::new();
            registry.register_adapter(Arc::new(UniswapV2Adapter::default()))?;
            registry
                .register_pool(complete_v2_registration(pool).with_status(PoolStatus::Degraded))?;
            let runtime = AmmRuntime::spawn(
                cache,
                registry,
                runtime_baseline(500),
                AmmRuntimeConfig::default(),
            )?;
            let instance = runtime
                .latest_snapshot()
                .registry()
                .pool_instance(&PoolKey::UniswapV2(pool))
                .expect("pool active")
                .clone();
            let worker = runtime
                .attach_cold_start_worker(echo_provider(), AmmColdStartWorkerConfig::default())
                .await?;

            runtime.ingest_batch(empty_canonical_batch(501)).await?;
            blocks_until_ready(&runtime, &instance, 501).await?;

            worker.shutdown();
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_reload_is_reported_and_not_retried_every_block() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut cache = setup_cache().await;
            align_cache(&mut cache, 500);
            let protocol = "runtime-unloadable";
            let emitter = Address::repeat_byte(0x9e);
            let topic = B256::repeat_byte(0x9f);
            let mut registry = AdapterRegistry::new();
            registry.register_adapter(Arc::new(TestFailingAdapter {
                protocol,
                emitter,
                topic,
            }))?;
            registry.register_pool(custom_registration(protocol, emitter))?;
            let runtime = AmmRuntime::spawn(
                cache,
                registry,
                runtime_baseline(500),
                AmmRuntimeConfig::default(),
            )?;
            let worker = runtime
                .attach_cold_start_worker(echo_provider(), AmmColdStartWorkerConfig::default())
                .await?;
            let mut observer = runtime.subscribe_events();

            runtime
                .ingest_batch(canonical_log_batch(501, [(emitter, topic, 0)]))
                .await?;
            for block in 502..508 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                runtime.ingest_batch(empty_canonical_batch(block)).await?;
            }

            let mut failed = 0;
            while let Ok(Ok(event)) =
                tokio::time::timeout(Duration::from_millis(20), observer.next_event()).await
            {
                failed += usize::from(matches!(
                    event.kind(),
                    AmmRuntimeEventKind::WorkFailed { .. }
                ));
            }
            assert_eq!(failed, 1);
            assert_eq!(
                runtime
                    .latest_status()
                    .lifecycles()
                    .pools()
                    .filter(|(_, state)| *state == PoolRuntimeState::Degraded)
                    .count(),
                1
            );

            worker.shutdown();
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unschedulable_repair_is_reported_as_dropped() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut cache = setup_cache().await;
            align_cache(&mut cache, 500);
            let emitter = Address::repeat_byte(0xa4);
            let topic = B256::repeat_byte(0xa5);
            let mut registry = AdapterRegistry::new();
            registry.register_adapter(Arc::new(ForeignReloadAdapter { emitter, topic }))?;
            registry.register_pool(custom_registration("runtime-foreign-reload", emitter))?;
            let runtime = AmmRuntime::spawn(
                cache,
                registry,
                runtime_baseline(500),
                AmmRuntimeConfig::default(),
            )?;
            let worker = runtime
                .attach_cold_start_worker(echo_provider(), AmmColdStartWorkerConfig::default())
                .await?;
            let mut observer = runtime.subscribe_events();

            runtime
                .ingest_batch(canonical_log_batch(501, [(emitter, topic, 0)]))
                .await?;

            let reason = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let AmmRuntimeEventKind::RepairDropped { reason, .. } =
                        observer.next_event().await?.kind()
                    {
                        return anyhow::Ok(reason.clone());
                    }
                }
            })
            .await??;
            assert!(reason.contains("does not match"), "{reason}");

            worker.shutdown();
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

/// Asks for the reload of a pool that is not its own.
struct ForeignReloadAdapter {
    emitter: Address,
    topic: B256,
}

impl AmmAdapter for ForeignReloadAdapter {
    fn protocol(&self) -> ProtocolId {
        ProtocolId::Custom("runtime-foreign-reload")
    }

    fn event_sources(&self, _pool: &PoolRegistration) -> Vec<EventSource> {
        vec![EventSource::direct(self.emitter, vec![self.topic])]
    }

    fn decode_event(
        &self,
        pool: &PoolRegistration,
        log: &PrimitiveLog,
        _view: &dyn StateView,
    ) -> AdapterEventResult {
        AdapterEventResult::event(
            AdapterEvent::new(
                pool.key.clone(),
                log.address,
                self.topic,
                AdapterEventKind::Unknown,
                UpdateQuality::RequiresRepair,
            )
            .with_repair(RepairAction::ColdStart {
                pool: PoolKey::UniswapV2(Address::ZERO),
                policy: ColdStartPolicy::Eager,
            }),
        )
    }
}
