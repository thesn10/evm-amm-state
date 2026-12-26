//! When the driver gives up on a subscription that stops delivering, on a paused clock.

use evm_amm_state::adapters::{AmmRuntimeHealth, AmmSubscriberDriverState};
use tokio::time::Instant;

use super::*;

const BLOCK_TIME: Duration = Duration::from_secs(2);
/// A head is overdue after one block time and one read, and gets one more read to arrive.
const GIVES_UP: Duration = Duration::from_secs(8);

/// A runtime without pools and its driver; no state is read, so one thread is enough.
async fn attached(chain: &Chain) -> Result<(AmmRuntimeHandle, AmmSubscriberDriverHandle)> {
    let runtime = runtime(chain, 1).await?;
    let driver = runtime
        .attach_alloy_subscriber(
            AlloySubscriber::new(
                chain.provider::<Ethereum>().await?,
                SubscriberMode::PubSub,
                SubscriberConfig::default(),
            ),
            AmmSubscriberDriverConfig::default().with_block_time(BLOCK_TIME),
        )
        .await?;
    chain.wait_for_subscriber().await;
    chain.mine(&[]);
    follow(&runtime, chain).await?;

    Ok((runtime, driver))
}

/// The reason the driver failed with, and how long that took.
async fn failure(driver: &AmmSubscriberDriverHandle) -> Result<(String, Duration)> {
    let since = Instant::now();
    let mut state = driver.subscribe_state();
    let failed = state.wait_for(|state| matches!(state, AmmSubscriberDriverState::Failed(_)));
    let reason = match &*tokio::time::timeout(Duration::from_secs(60), failed).await?? {
        AmmSubscriberDriverState::Failed(reason) => reason.clone(),
        _ => unreachable!(),
    };

    Ok((reason, since.elapsed()))
}

fn is_running(driver: &AmmSubscriberDriverHandle) -> bool {
    matches!(
        driver.latest_state(),
        AmmSubscriberDriverState::Running { .. }
    )
}

#[tokio::test(start_paused = true)]
async fn a_quiet_chain_keeps_its_driver() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attached(&chain).await?;

            tokio::time::sleep(Duration::from_secs(600)).await;

            assert!(is_running(&driver));
            assert!(chain.requests("eth_blockNumber").len() > 50);
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(start_paused = true)]
async fn a_silent_subscription_ends_its_driver() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attached(&chain).await?;

            chain.mute(true);
            chain.mine(&[]);
            let (reason, after) = failure(&driver).await?;

            assert!(reason.contains("no head was announced"), "{reason}");
            assert!(after <= GIVES_UP, "{after:?}");
            assert_ne!(
                runtime.latest_status().health(),
                AmmRuntimeHealth::Untrusted
            );
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

/// A load balancer may answer from a node that is ahead of the one that pushes.
#[tokio::test(start_paused = true)]
async fn a_head_announced_late_keeps_the_driver() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attached(&chain).await?;

            chain.mute(true);
            chain.mine(&[]);
            chain.wait_for_requests("eth_blockNumber", 1).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
            chain.mute(false);
            chain.announce_head();
            follow(&runtime, &chain).await?;
            tokio::time::sleep(Duration::from_secs(4)).await;

            assert!(is_running(&driver));
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}

#[tokio::test(start_paused = true)]
async fn a_read_that_hangs_ends_its_driver() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            let chain = Chain::new();
            let (runtime, driver) = attached(&chain).await?;

            // The next head needs its parent, which the node never answers
            chain.hold("eth_getBlockByHash");
            chain.mute(true);
            chain.mine(&[]);
            chain.mute(false);
            chain.mine(&[]);
            let (reason, after) = failure(&driver).await?;

            assert!(reason.contains("parent block"), "{reason}");
            assert!(after <= Duration::from_secs(4), "{after:?}");
            runtime.shutdown().await?;
            Ok(())
        })
        .await
}
