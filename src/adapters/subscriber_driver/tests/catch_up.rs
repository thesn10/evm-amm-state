#[path = "../../../../tests/pool_catch_up/chain.rs"]
mod chain;

use std::sync::atomic::{AtomicBool, Ordering};

use alloy_primitives::{Address, B256, LogData};
use chain::{Chain, GENESIS, Tx};
use evm_fork_cache::cache::EvmCache;

use super::*;
use crate::adapters::subscriber_driver::AmmLoadedOwner;
use crate::adapters::subscriber_driver::catch_up::AmmSubscriberCatchUp;
use crate::adapters::{AmmStatePoint, AmmSubscriberDriverHandle};

const TOPIC: B256 = B256::repeat_byte(0xc4);

fn emit(id: u8) -> Tx {
    Tx::Raw {
        writes: Vec::new(),
        logs: vec![PrimitiveLog {
            address: Address::repeat_byte(id),
            data: LogData::new_unchecked(vec![TOPIC], Bytes::new()),
        }],
    }
}

fn owner(id: u8, loaded: &RpcHeader) -> AmmLoadedOwner {
    let interest = ReactiveInterest::Logs(LogInterest {
        provider_filter: Filter::new()
            .address(Address::repeat_byte(id))
            .event_signature(TOPIC),
        local_matcher: None,
        route_key: None,
    });
    let point = AmmStatePoint::post_block(1, loaded.inner.number, loaded.hash);
    AmmLoadedOwner::new(
        AmmSubscriberOwnerPlan::new(owner_id(id), vec![interest]),
        point,
    )
}

fn owner_id(id: u8) -> evm_fork_cache::reactive::HandlerId {
    evm_fork_cache::reactive::HandlerId::new(format!("owner-{id}"))
}

/// Block and owners of every missed log.
fn missed(catch_up: &AmmSubscriberCatchUp) -> Vec<(u64, Vec<String>)> {
    catch_up
        .logs
        .records()
        .iter()
        .enumerate()
        .map(|(index, record)| {
            let evm_fork_cache::reactive::DeliveryAudience::Owners(owners) =
                catch_up.logs.record_audience(index).unwrap()
            else {
                panic!("a missed log reaches only its owners");
            };
            (
                record.context.block.unwrap().number,
                owners.iter().map(ToString::to_string).collect(),
            )
        })
        .collect()
}

async fn attach(
    chain: &Chain,
    source: CanonicalLogSource,
) -> Result<(AmmRuntimeHandle, AmmSubscriberDriverHandle)> {
    let mut cache = EvmCache::new(Arc::new(chain.provider::<AnyNetwork>().await?)).await;
    cache.advance_block(&chain.head())?;
    let runtime = AmmRuntime::spawn(
        cache,
        AdapterRegistry::new(),
        AmmRuntimeBaseline::from_verified_header(1, chain.head())?,
        AmmRuntimeConfig::default(),
    )?;
    let subscriber = AlloySubscriber::new(
        chain.provider::<Ethereum>().await?,
        SubscriberMode::PubSub,
        SubscriberConfig::default(),
    );
    let driver = runtime
        .attach_alloy_subscriber(
            subscriber,
            AmmSubscriberDriverConfig::default().with_canonical_log_source(source),
        )
        .await?;
    chain.wait_for_subscriber().await;
    Ok((runtime, driver))
}

fn delivered(stats: crate::adapters::AmmSubscriberDriverStats) -> u64 {
    stats.reconciliation_logs_fetched() + stats.subscription_logs_applied()
}

async fn follow(runtime: &AmmRuntimeHandle, chain: &Chain) -> Result<()> {
    let head = chain.head().hash;
    let mut snapshots = runtime.subscribe_snapshots();
    tokio::time::timeout(
        Duration::from_secs(5),
        snapshots.wait_for(|snapshot| snapshot.point().block_hash() == head),
    )
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn owners_receive_every_log_after_their_own_block_exactly_once() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attach(&chain, CanonicalLogSource::Reconcile).await?;
            let genesis = chain.head();
            for _ in 0..2 {
                chain.mine(&[emit(1), emit(2)]);
                follow(&runtime, &chain).await?;
            }
            let last = chain.head();

            let catch_up = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis), owner(2, &chain.header(501))])
                .await?;
            assert_eq!(catch_up.point.block_hash(), last.hash);
            assert_eq!(
                missed(&catch_up),
                [
                    (501, vec!["owner-1".to_owned()]),
                    (502, vec!["owner-1".to_owned()]),
                    (502, vec!["owner-2".to_owned()]),
                ]
            );

            // Mined while delivery is paused: belongs to the live stream alone.
            chain.mine(&[emit(1)]);
            let before = driver.stats();
            driver
                .control
                .commit(catch_up.transaction, 0, catch_up.point)
                .await?;
            follow(&runtime, &chain).await?;
            let after = driver.stats();
            assert_eq!(delivered(after) - delivered(before), 1);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn owners_of_replaced_and_forgotten_blocks_are_told_apart() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let genesis = chain.head();
            chain.mine(&[]);
            let (runtime, driver) = attach(&chain, CanonicalLogSource::Reconcile).await?;
            let replaced = chain.mine(&[emit(2)]);
            follow(&runtime, &chain).await?;
            chain.reorg(replaced.inner.number);
            chain.mine(&[emit(2)]);
            follow(&runtime, &chain).await?;

            let catch_up = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis), owner(2, &replaced)])
                .await?;
            assert_eq!(catch_up.expired, [owner_id(1)].into());
            assert_eq!(catch_up.replaced, [owner_id(2)].into());
            assert!(catch_up.logs.records().is_empty());
            driver.control.abort(catch_up.transaction).await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_log_request_neither_stages_owners_nor_stops_delivery() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attach(&chain, CanonicalLogSource::Reconcile).await?;
            let genesis = chain.header(GENESIS);
            chain.mine(&[emit(1)]);
            follow(&runtime, &chain).await?;

            chain.hold("eth_getLogs");
            let hanging = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis)])
                .await;
            assert!(hanging.is_err());
            chain.mine(&[]);
            follow(&runtime, &chain).await?;

            chain.release("eth_getLogs");
            let catch_up = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis)])
                .await?;
            assert_eq!(catch_up.logs.records().len(), 1);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_announced_before_the_new_log_stream_is_not_taken_as_empty() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let source = CanonicalLogSource::Subscription {
                grace: Duration::from_secs(1),
            };
            let (runtime, driver) = attach(&chain, source).await?;
            let genesis = chain.head();
            let mined = AtomicBool::new(false);
            chain.on_request(move |chain, method| {
                if method == "eth_subscribe" && !mined.swap(true, Ordering::Relaxed) {
                    chain.mine(&[emit(1)]);
                }
                Ok(())
            });
            let catch_up = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis)])
                .await?;
            assert_eq!(catch_up.point.block_hash(), genesis.hash);
            driver
                .control
                .commit(catch_up.transaction, 0, catch_up.point)
                .await?;
            for _ in 0..2 {
                chain.mine(&[emit(1)]);
                follow(&runtime, &chain).await?;
            }
            assert_eq!(delivered(driver.stats()), 3);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_arriving_while_its_owner_is_staged_belongs_to_the_next_block() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            for source in [
                CanonicalLogSource::Reconcile,
                CanonicalLogSource::Subscription {
                    grace: Duration::from_secs(1),
                },
            ] {
                let chain = Chain::new();
                let (runtime, driver) = attach(&chain, source).await?;
                let genesis = chain.head();
                let request = "eth_getBlockByNumber";
                let requested = chain.requests(request).len();
                chain.hold(request);
                let (catch_up, ()) = tokio::join!(
                    driver.control.begin_catch_up(vec![owner(1, &genesis)]),
                    async {
                        chain.wait_for_requests(request, requested + 1).await;
                        chain.mine(&[emit(1)]);
                        // The log has to reach the subscriber before the answer does.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        chain.release(request);
                    }
                );
                let catch_up = catch_up?;
                assert_eq!(catch_up.point.block_hash(), genesis.hash);
                driver
                    .control
                    .commit(catch_up.transaction, 0, catch_up.point)
                    .await?;
                chain.mine(&[emit(1)]);
                follow(&runtime, &chain).await?;
                assert_eq!(delivered(driver.stats()), 2);
                runtime.shutdown().await?;
            }
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_waiting_behind_a_replaced_block_is_delivered() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let source = CanonicalLogSource::Subscription {
                grace: Duration::from_millis(100),
            };
            let (runtime, driver) = attach(&chain, source).await?;
            let genesis = chain.head();
            let added = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis)])
                .await?;
            driver
                .control
                .commit(added.transaction, 0, added.point)
                .await?;
            chain.mine(&[]);
            follow(&runtime, &chain).await?;
            chain.reorg(GENESIS + 1);
            chain.mine(&[]);
            chain.mine(&[emit(1)]);
            follow(&runtime, &chain).await?;
            assert_eq!(delivered(driver.stats()), 1);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merged_read_drops_logs_no_owner_waits_for() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attach(&chain, CanonicalLogSource::Reconcile).await?;
            let genesis = chain.head();
            let other = B256::repeat_byte(0xc6);
            let foreign = Tx::Raw {
                writes: Vec::new(),
                logs: vec![PrimitiveLog {
                    address: Address::repeat_byte(1),
                    data: LogData::new_unchecked(vec![other], Bytes::new()),
                }],
            };
            chain.mine(&[foreign, emit(1)]);
            follow(&runtime, &chain).await?;

            // The second owner's event joins the request for the first one's emitter
            let second = AmmLoadedOwner::new(
                AmmSubscriberOwnerPlan::new(
                    owner_id(2),
                    vec![ReactiveInterest::Logs(LogInterest {
                        provider_filter: Filter::new()
                            .address(Address::repeat_byte(2))
                            .event_signature(other),
                        local_matcher: None,
                        route_key: None,
                    })],
                ),
                AmmStatePoint::post_block(1, genesis.inner.number, genesis.hash),
            );
            let catch_up = driver
                .control
                .begin_catch_up(vec![owner(1, &genesis), second])
                .await?;

            assert_eq!(missed(&catch_up), [(501, vec!["owner-1".to_owned()])]);
            driver.control.abort(catch_up.transaction).await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}
