//! Repairs of usable pools while the chain moves on.

use std::sync::atomic::AtomicUsize;

use super::*;

const READS: [&str; 2] = ["eth_call", "eth_getStorageAt"];

fn read_count(chain: &Chain) -> usize {
    READS
        .map(|method| chain.requests(method).len())
        .iter()
        .sum()
}

fn hold_reads(chain: &Chain) {
    READS.iter().for_each(|method| chain.hold(method));
}

fn release_reads(chain: &Chain) {
    READS.iter().for_each(|method| chain.release(method));
}

async fn wait_for_reads(chain: &Chain, count: usize) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while read_count(chain) < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;
    Ok(())
}

/// A runtime with the usable pools `ids` and room to repair all of them at once.
async fn usable_pools(
    chain: &Chain,
    protocol: &'static str,
    ids: &[u8],
) -> Result<(AmmRuntimeHandle, AmmSubscriberDriverHandle)> {
    let pools = ids.iter().map(|id| watched::pool(chain, protocol, *id));
    let pools = pools.collect::<Vec<_>>();
    let runtime = runtime(chain, ids.len()).await?;
    let driver = subscribe(&runtime, chain).await?;
    runtime
        .queue_cold_start(pools, AmmColdStartOptions::default())
        .await?;
    usable(&runtime, ids.len()).await;
    Ok((runtime, driver))
}

fn changes(protocol: &str, ids: &[u8], value: u64) -> Vec<Tx> {
    ids.iter()
        .map(|id| watched::change_of(protocol, Address::repeat_byte(*id), value))
        .collect()
}

/// Let the first read of every pool arrive after another log of that pool.
async fn overtake_first_reads(
    runtime: &AmmRuntimeHandle,
    chain: &Chain,
    protocol: &str,
    ids: &[u8],
) -> Result<()> {
    // The second attempts stay unanswered.
    let answered = AtomicUsize::new(0);
    let count = ids.len();
    chain.on_request(move |chain, method| {
        if READS.contains(&method) && answered.fetch_add(1, Ordering::Relaxed) + 1 == count {
            hold_reads(chain);
        }
        Ok(())
    });
    let before = read_count(chain);
    hold_reads(chain);
    chain.mine(&changes(protocol, ids, 70));
    follow(runtime, chain).await?;
    wait_for_reads(chain, before + ids.len()).await?;
    chain.mine(&changes(protocol, ids, 71));
    follow(runtime, chain).await?;

    release_reads(chain);
    wait_for_reads(chain, before + 2 * count).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_with_a_log_in_every_block_is_repaired() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            for protocol in [watched::WATCHED, watched::RELOADED] {
                let chain = Chain::new();
                let address = Address::repeat_byte(0x31);
                let (runtime, _) = usable_pools(&chain, protocol, &[0x31]).await?;
                let mut events = runtime.subscribe_events();
                let moving = Arc::new(AtomicBool::new(true));
                let still_moving = Arc::clone(&moving);
                chain.on_request(move |chain, method| {
                    if READS.contains(&method) && still_moving.load(Ordering::Relaxed) {
                        let value = chain.head().inner.number;
                        chain.mine(&[watched::change_of(protocol, address, value)]);
                    }
                    Ok(())
                });

                chain.mine(&[watched::change_of(protocol, address, 7)]);
                tokio::time::timeout(Duration::from_secs(5), async {
                    let mut repaired = 0;
                    while repaired < 3 {
                        let event = events.next_event().await.expect("runtime is open");
                        repaired += usize::from(matches!(
                            event.kind(),
                            AmmRuntimeEventKind::PoolLifecycleTransition { to, .. }
                                if is_usable(to)
                        ));
                    }
                })
                .await?;

                moving.store(false, Ordering::Relaxed);
                usable(&runtime, 1).await;
                follow(&runtime, &chain).await?;
                usable(&runtime, 1).await;
                let head = chain.head().inner.number;
                for key in watched::SLOTS {
                    assert_eq!(
                        slot(&runtime, address, key),
                        Some(chain.storage(head, address, key))
                    );
                }
                runtime.shutdown().await?;
            }
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn blocks_without_an_own_log_do_not_void_a_repair() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            for protocol in [watched::WATCHED, watched::RELOADED] {
                let chain = Chain::new();
                let (runtime, driver) = usable_pools(&chain, protocol, &[0x31, 0x32]).await?;
                let paused = driver.stats().delivery_pauses();
                let mut events = runtime.subscribe_events();
                hold_reads(&chain);
                let before = read_count(&chain);
                chain.mine(&changes(protocol, &[0x31], 7));
                follow(&runtime, &chain).await?;
                wait_for_reads(&chain, before + 1).await?;
                chain.mine(&[]);
                follow(&runtime, &chain).await?;
                chain.mine(&changes(protocol, &[0x32], 8));
                follow(&runtime, &chain).await?;
                release_reads(&chain);

                usable(&runtime, 2).await;
                for (id, value) in [(0x31, 7), (0x32, 8)] {
                    let address = Address::repeat_byte(id);
                    assert_eq!(slot(&runtime, address, U256::ZERO), Some(U256::from(value)));
                    assert_eq!(times_read(&chain, (address, U256::ZERO)), 2);
                }
                assert_eq!(driver.stats().delivery_pauses(), paused);
                while let Ok(event) =
                    tokio::time::timeout(Duration::from_millis(20), events.next_event()).await
                {
                    let event = event.expect("runtime is open");
                    assert!(
                        !matches!(event.kind(), AmmRuntimeEventKind::WorkSuperseded { .. }),
                        "{event:?}"
                    );
                }
                runtime.shutdown().await?;
            }
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn overtaken_repairs_share_one_pause() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let ids = [0x31, 0x32, 0x33];
            let (runtime, driver) = usable_pools(&chain, watched::WATCHED, &ids).await?;
            let paused = driver.stats().delivery_pauses();
            overtake_first_reads(&runtime, &chain, watched::WATCHED, &ids).await?;
            let standing = chain.head().inner.number;
            chain.mine(&[]);
            release_reads(&chain);

            usable(&runtime, ids.len()).await;
            follow(&runtime, &chain).await?;
            assert_eq!(driver.stats().delivery_pauses(), paused + 1);
            for id in ids {
                let address = Address::repeat_byte(id);
                assert_eq!(slot(&runtime, address, U256::ZERO), Some(U256::from(71)));
                let last = chain
                    .reads()
                    .into_iter()
                    .rfind(|read| read.slots.contains(&(address, U256::ZERO)));
                assert_eq!(last.unwrap().block, standing);
            }
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_repair_does_not_stop_delivery() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let address = Address::repeat_byte(0x31);
            let (runtime, driver) = usable_pools(&chain, watched::WATCHED, &[0x31]).await?;
            overtake_first_reads(&runtime, &chain, watched::WATCHED, &[0x31]).await?;
            chain.mine(&[watched::change(address, 72)]);
            follow(&runtime, &chain).await?;
            assert!(!states(&runtime.latest_status()).iter().any(is_usable));
            let longest = driver.stats().longest_delivery_pause();
            let limit = SubscriberConfig::default().canonical_head_request_timeout;
            assert!(longest >= limit && longest < limit + Duration::from_secs(1));

            release_reads(&chain);
            usable(&runtime, 1).await;
            assert_eq!(slot(&runtime, address, U256::ZERO), Some(U256::from(72)));
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repair_is_tried_again_after_a_provider_error() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let address = Address::repeat_byte(0x31);
            let (runtime, _) = usable_pools(&chain, watched::WATCHED, &[0x31]).await?;
            let mut events = runtime.subscribe_events();
            chain.on_request(|_, method| match READS.contains(&method) {
                true => Err("upstream overloaded".to_owned()),
                false => Ok(()),
            });
            chain.mine(&[watched::change(address, 7)]);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !matches!(
                    events.next_event().await.expect("runtime is open").kind(),
                    AmmRuntimeEventKind::WorkFailed { .. }
                ) {}
            })
            .await?;
            assert!(!states(&runtime.latest_status()).iter().any(is_usable));

            chain.on_request(|_, _| Ok(()));
            chain.mine(&[]);
            let status = usable(&runtime, 1).await;
            assert_eq!(status.failures().count(), 0);
            assert_eq!(slot(&runtime, address, U256::ZERO), Some(U256::from(7)));
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_repair_leaves_the_slot_of_a_finished_pool_alone() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let ids = [0x31, 0x32];
            let (runtime, _) = usable_pools(&chain, watched::SHARED_WATCHED, &ids).await?;
            let before = read_count(&chain);
            chain.set_delay(Duration::from_millis(300));
            chain.mine(&changes(watched::SHARED_WATCHED, &ids[..1], 7));
            follow(&runtime, &chain).await?;
            wait_for_reads(&chain, before + 1).await?;
            chain.set_delay(Duration::ZERO);
            chain.mine(&changes(watched::SHARED_WATCHED, &ids[1..], 9));
            follow(&runtime, &chain).await?;

            usable(&runtime, 2).await;
            assert_eq!(
                slot(&runtime, watched::VAULT, watched::SLOTS[1]),
                Some(U256::from(9))
            );
            assert_eq!(
                slot(&runtime, Address::repeat_byte(0x31), U256::ZERO),
                Some(U256::from(7))
            );
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}
