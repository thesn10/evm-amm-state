//! What the runtime still follows after a delivery or a batch of logs failed.

use evm_amm_state::adapters::{
    AmmRuntimeHealth, AmmSubscriberDriverHandle, AmmSubscriberDriverState,
};

use super::*;

/// One failed read ends the driver; the state behind it is still that of its last block.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_subscriber_continues_after_a_failed_read() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let pool = v2_pool(&chain, 0x31);
            let runtime = runtime(&chain, 1).await?;
            let driver = subscribe(&runtime, &chain).await?;
            runtime
                .queue_cold_start(vec![pool.clone()], AmmColdStartOptions::default())
                .await?;
            usable(&runtime, 1).await;

            fail_delivery(&chain, &driver).await?;

            subscribe(&runtime, &chain).await?;
            chain.mine(&[]);
            follow(&runtime, &chain).await?;
            assert_same_as_fresh(&runtime, &chain, pool).await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

/// Attach a driver, make its next log read fail and wait until it has ended.
async fn fail_delivery(chain: &Chain, driver: &AmmSubscriberDriverHandle) -> Result<()> {
    chain.on_request(|_, method| match method {
        "eth_getLogs" => Err("upstream overloaded".to_owned()),
        _ => Ok(()),
    });
    chain.mine(&[sync(0x31, 70)]);
    let mut state = driver.subscribe_state();
    let failed = state.wait_for(|state| matches!(state, AmmSubscriberDriverState::Failed(_)));
    tokio::time::timeout(Duration::from_secs(5), failed).await??;
    chain.on_request(|_, _| Ok(()));
    Ok(())
}

/// Blocks mined while no driver is attached arrive exactly once, also past a replaced block.
#[tokio::test(flavor = "multi_thread")]
async fn blocks_mined_without_a_driver_are_applied_exactly_once() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            // Several blocks, a replaced block, and more blocks than the driver retains
            for (replaced, missed) in [(false, 3), (true, 3), (false, 100)] {
                let chain = Chain::new();
                let (v2, v3) = (v2_pool(&chain, 0x31), v3::pool(&chain));
                let runtime = runtime(&chain, 2).await?;
                let driver = subscribe(&runtime, &chain).await?;
                runtime
                    .queue_cold_start(vec![v2.clone(), v3.clone()], AmmColdStartOptions::default())
                    .await?;
                usable(&runtime, 2).await;
                chain.mine(&[sync(0x31, 60)]);
                follow(&runtime, &chain).await?;

                fail_delivery(&chain, &driver).await?;
                if replaced {
                    chain.reorg(chain.head().inner.number - 1);
                }
                // A mint applied twice or left out changes the liquidity
                (0..missed).for_each(|_| {
                    chain.mine(&[v3::mint(-120, 180, 5_000)]);
                });

                subscribe(&runtime, &chain).await?;
                chain.mine(&[v3::mint(-120, 180, 7_000)]);
                follow(&runtime, &chain).await?;
                usable(&runtime, 2).await;
                assert_same_as_fresh(&runtime, &chain, v2).await?;
                assert_same_as_fresh(&runtime, &chain, v3).await?;
                runtime.shutdown().await?;
            }
            Ok(())
        })
        .await
}

/// Two loading pools contradict each other over one missed log; a third pool has nothing to do with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_catch_up_leaves_other_pools_live() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let healthy = v2_pool(&chain, 0x31);
            let conflicting =
                [0x32, 0x33].map(|id| watched::pool(&chain, watched::CONFLICTING, id));
            let runtime = runtime(&chain, 2).await?;
            subscribe(&runtime, &chain).await?;
            runtime
                .queue_cold_start(vec![healthy.clone()], AmmColdStartOptions::default())
                .await?;
            usable(&runtime, 1).await;

            let vault_log = watched::change(watched::VAULT, 7);
            load_behind(&runtime, &chain, conflicting.to_vec(), &[&[vault_log]]).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;

            chain.mine(&[sync(0x31, 90)]);
            follow(&runtime, &chain).await?;
            assert_same_as_fresh(&runtime, &chain, healthy).await?;
            assert_ne!(
                runtime.latest_status().health(),
                AmmRuntimeHealth::Untrusted
            );
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

/// A node that does not answer is asked again, longer each time, without a block to wake the runtime.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_waits_for_a_node_that_does_not_answer() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (first, second) = (v2_pool(&chain, 0x31), v2_pool(&chain, 0x32));
            let runtime = runtime(&chain, 1).await?;
            subscribe(&runtime, &chain).await?;
            runtime
                .queue_cold_start(vec![first], AmmColdStartOptions::default())
                .await?;
            usable(&runtime, 1).await;
            let mut events = runtime.subscribe_events();

            chain.hold("eth_call");
            chain.hold("eth_getStorageAt");
            runtime
                .queue_cold_start(vec![second.clone()], AmmColdStartOptions::default())
                .await?;
            chain.mine(&[sync(0x32, 70)]);
            follow(&runtime, &chain).await?;
            chain.refuse_with(429);
            chain.on_request(|_, method| match method {
                "eth_getLogs" => Err("too many requests".to_owned()),
                _ => Ok(()),
            });
            let asked = chain.requests("eth_getLogs").len();
            chain.release("eth_call");
            chain.release("eth_getStorageAt");
            tokio::time::sleep(Duration::from_millis(3_500)).await;

            // At once, then after 1 s and another 2 s
            assert_eq!(chain.requests("eth_getLogs").len() - asked, 3);
            let failures = delivery_failures(&mut events).await;
            assert_eq!(failures, [(Some(AmmReadClass::Unanswered), 1); 3]);
            assert_ne!(
                runtime.latest_status().health(),
                AmmRuntimeHealth::Untrusted
            );

            chain.on_request(|_, _| Ok(()));
            usable(&runtime, 2).await;
            assert_same_as_fresh(&runtime, &chain, second).await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

const READS: [&str; 2] = ["eth_call", "eth_getStorageAt"];

/// When the reads of a repair are answered, seen from the reconnect.
#[derive(Clone, Copy, Debug)]
enum RepairEnds {
    After,
    During,
    Before,
}

/// A reconnect finds one pool repairing and one loading, as it mostly will on mainnet.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_subscriber_joins_while_pools_repair_and_load() -> Result<()> {
    use RepairEnds::{After, Before, During};
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let healthy = v2_pool(&chain, 0x31);
            let repaired = watched::pool(&chain, watched::WATCHED, 0x32);
            let runtime = runtime(&chain, 3).await?;
            let mut driver = subscribe(&runtime, &chain).await?;
            runtime
                .queue_cold_start(
                    vec![healthy.clone(), repaired.clone()],
                    AmmColdStartOptions::default(),
                )
                .await?;
            usable(&runtime, 2).await;

            let rounds = [After, During, Before];
            for (round, ends) in (0u8..).zip(rounds) {
                let value = 70 + u64::from(round);
                let loading = v2_pool(&chain, 0x40 + round);
                READS.iter().for_each(|method| chain.hold(method));
                chain.mine(&[watched::change(Address::repeat_byte(0x32), value)]);
                follow(&runtime, &chain).await?;
                runtime
                    .queue_cold_start(vec![loading], AmmColdStartOptions::default())
                    .await?;
                fail_delivery(&chain, &driver).await?;

                let release = || READS.iter().for_each(|method| chain.release(method));
                driver = match ends {
                    After => {
                        let driver = subscribe(&runtime, &chain).await?;
                        // Delivery is back, the repairing pool is not Live yet
                        chain.mine(&[sync(0x31, value)]);
                        follow(&runtime, &chain).await?;
                        assert_eq!(live(&runtime), usize::from(round) + 1, "{ends:?}");
                        release();
                        driver
                    }
                    During => {
                        let attached = subscribe(&runtime, &chain);
                        release();
                        attached.await?
                    }
                    Before => {
                        release();
                        usable(&runtime, 3 + usize::from(round)).await;
                        subscribe(&runtime, &chain).await?
                    }
                };

                chain.mine(&[]);
                follow(&runtime, &chain).await?;
                let pools = 3 + usize::from(round);
                status_where(&runtime, |status| {
                    states(status) == vec![PoolRuntimeState::Live; pools]
                })
                .await;
                assert_eq!(
                    runtime.latest_status().health(),
                    AmmRuntimeHealth::Healthy,
                    "{ends:?}"
                );
                assert_same_as_fresh(&runtime, &chain, repaired.clone()).await?;
                assert_same_as_fresh(&runtime, &chain, healthy.clone()).await?;
            }
            driver.shutdown().await?;
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

fn live(runtime: &AmmRuntimeHandle) -> usize {
    count(runtime, |state| *state == PoolRuntimeState::Live)
}

/// Blocks announced into a closed connection arrive with their logs once alloy has reconnected.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_connection_loses_no_log() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            for missed in [1, 3] {
                let chain = Chain::new();
                let (quiet, busy) = (v2_pool(&chain, 0x31), v2_pool(&chain, 0x32));
                let runtime = runtime(&chain, 2).await?;
                subscribe(&runtime, &chain).await?;
                runtime
                    .queue_cold_start(vec![quiet.clone(), busy], AmmColdStartOptions::default())
                    .await?;
                usable(&runtime, 2).await;

                chain.disconnect();
                chain.mine(&[sync(0x31, 70)]);
                (1..missed).for_each(|_| {
                    chain.mine(&[]);
                });

                // Every header is followed at once by the log of the next block
                tokio::time::timeout(Duration::from_secs(5), async {
                    while runtime.latest_snapshot().point().block_number() == GENESIS {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        chain.mine(&[]);
                        chain.mine(&[sync(0x32, chain.head().inner.number)]);
                    }
                })
                .await?;

                follow(&runtime, &chain).await?;
                assert_same_as_fresh(&runtime, &chain, quiet).await?;
                runtime.shutdown().await?;
            }
            Ok(())
        })
        .await
}

/// A header that does not connect to the runtime's block reloads the pools in place.
#[tokio::test(flavor = "multi_thread")]
async fn a_header_without_its_parents_reloads_the_pools() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            // The chain went on without the runtime, or replaced its block
            for replaced in [false, true] {
                let chain = Chain::new();
                let pool = v2_pool(&chain, 0x31);
                let runtime = runtime(&chain, 1).await?;
                ingest_empty(&runtime, &chain).await?;
                runtime
                    .queue_cold_start(vec![pool.clone()], AmmColdStartOptions::default())
                    .await?;
                usable(&runtime, 1).await;

                if replaced {
                    chain.reorg(GENESIS + 1);
                }
                chain.mine(&[sync(0x31, 70)]);
                (0..if replaced { 1 } else { 100 }).for_each(|_| {
                    chain.mine(&[]);
                });
                let batch = AmmCanonicalBatch::from_verified_block(
                    1,
                    chain.head(),
                    runtime.interest_revision(),
                    ReactiveInputBatch::new(Vec::new()),
                )?;
                runtime.ingest_batch(batch).await?;
                assert_ne!(runtime.latest_status().health(), AmmRuntimeHealth::Healthy);

                usable(&runtime, 1).await;
                assert_same_as_fresh(&runtime, &chain, pool).await?;
                assert_eq!(runtime.latest_status().health(), AmmRuntimeHealth::Healthy);
                runtime.shutdown().await?;
            }
            Ok(())
        })
        .await
}
