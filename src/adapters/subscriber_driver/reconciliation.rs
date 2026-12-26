//! Exact canonical reads with bounded parallelism and deterministic merging.
use super::*;
use crate::alloy_rpc_types_eth::Filter;
use futures::{StreamExt, stream};

impl<P> AlloyAmmSubscriberDriver<P>
where
    P: Provider<Ethereum> + Clone + Send + Sync + 'static,
{
    pub(super) async fn fetch_reconciliation_logs(
        &mut self,
        block: &BlockRef,
        filters: Vec<Filter>,
    ) -> Result<BTreeMap<u64, RpcLog>, AmmSubscriberDriverError> {
        let limit = self.read_limit();
        let provider = self.subscriber.provider();
        fetch_block_logs(provider, &self.stats, block, filters, limit).await
    }
}

/// Bound one provider read of canonical delivery.
pub(super) async fn within<F: std::future::IntoFuture>(
    limit: Duration,
    read: &str,
    future: F,
) -> Result<F::Output, AmmSubscriberDriverError> {
    tokio::time::timeout(limit, future).await.map_err(|_| {
        let message = format!("{read} did not answer within {limit:?}");
        AmmSubscriberDriverError::Provider(AmmReadError::unanswered(message))
    })
}

pub(super) async fn fetch_block_logs<P: Provider<Ethereum> + Clone>(
    provider: &P,
    stats: &AmmSubscriberDriverCounters,
    block: &BlockRef,
    filters: Vec<Filter>,
    limit: Duration,
) -> Result<BTreeMap<u64, RpcLog>, AmmSubscriberDriverError> {
    // Parallel preparation does not collapse these into one billable call.
    // No tasks outlive this future; dropping it cancels remaining waiters.
    let mut reads = stream::iter(filters)
        .map(|filter| {
            let provider = provider.clone();
            async move {
                AmmSubscriberDriverCounters::add(&stats.reconciliation_requests, 1);
                let whole_block =
                    filter.address.is_empty() && filter.topics.iter().all(|topic| topic.is_empty());
                AmmSubscriberDriverCounters::add(&stats.whole_block_requests, whole_block.into());
                let filter = filter.at_block_hash(block.hash);
                within(
                    limit,
                    "canonical log reconciliation",
                    provider.get_logs(&filter),
                )
                .await
            }
        })
        .buffered(4);
    let mut logs = BTreeMap::new();
    while let Some(result) = reads.next().await {
        let fetched = result?.map_err(|error| {
            let error = AmmReadError::rpc("canonical log reconciliation", &error);
            AmmSubscriberDriverError::Provider(error)
        })?;
        AmmSubscriberDriverCounters::add(&stats.reconciliation_logs_fetched, fetched.len() as u64);
        for log in fetched {
            let key = validated_log_key(&log, block)?;
            match logs.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(log);
                }
                std::collections::btree_map::Entry::Occupied(entry)
                    if !same_validated_log(entry.get(), &log) =>
                {
                    return Err(AmmSubscriberDriverError::InvalidCanonicalLog(
                        "conflicting logs share one global log index",
                    ));
                }
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
        }
    }
    Ok(logs)
}

// Both logs have already been validated against the same header and keyed by
// global log index. Optional timestamp presence is not consensus identity.
pub(super) fn same_validated_log(a: &RpcLog, b: &RpcLog) -> bool {
    a.inner == b.inner
        && a.transaction_hash == b.transaction_hash
        && a.transaction_index == b.transaction_index
}
