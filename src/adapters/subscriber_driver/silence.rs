//! Notices heads that stop arriving on a connection that still answers.

use tokio::time::Instant;

use super::*;

/// When the next head is due, and the block the node already had when it was last overdue.
pub(super) struct AmmHeadWatch {
    due: Instant,
    missing: Option<u64>,
}

impl AmmHeadWatch {
    /// Allow one block time and one read from now for the next head.
    pub(super) fn new(wait: Duration) -> Self {
        Self {
            due: Instant::now() + wait,
            missing: None,
        }
    }
}

impl<P> AlloyAmmSubscriberDriver<P>
where
    P: Provider<Ethereum> + Clone + Send + Sync + 'static,
{
    /// The longest one provider read of canonical delivery may take.
    pub(super) fn read_limit(&self) -> Duration {
        self.subscriber.config().canonical_head_request_timeout
    }

    /// Restart the wait after a head arrived.
    pub(super) fn expect_head(&mut self) {
        self.head_watch = AmmHeadWatch::new(self.block_time + self.read_limit());
    }

    /// When to ask the node for its head; event-only delivery never reads.
    pub(super) fn head_due(&self) -> Option<Instant> {
        (self.canonical_log_source != CanonicalLogSource::SubscriptionOnly)
            .then_some(self.head_watch.due)
    }

    /// Fail once the node has a block that the subscription does not deliver.
    pub(super) async fn check_silent_head(&mut self) -> Result<(), AmmSubscriberDriverError> {
        if self.head_due().is_none_or(|due| Instant::now() < due) {
            return Ok(());
        }
        if let Some(block) = self.head_watch.missing {
            return Err(AmmSubscriberDriverError::MissingHead(block));
        }

        let latest = reconciliation::within(
            self.read_limit(),
            "latest block number",
            self.subscriber.provider().get_block_number(),
        )
        .await?
        .map_err(|error| {
            AmmSubscriberDriverError::Provider(AmmReadError::rpc("latest block number", &error))
        })?;
        let delivered = self.runtime.latest_snapshot().point().block_number();
        let received = self.pending_headers.keys().next_back().copied();

        if latest > delivered.max(received.unwrap_or(0)) {
            // Another node behind the same endpoint may be a little ahead
            self.head_watch = AmmHeadWatch {
                due: Instant::now() + self.read_limit(),
                missing: Some(latest),
            };
        } else {
            self.expect_head();
        }
        Ok(())
    }
}
