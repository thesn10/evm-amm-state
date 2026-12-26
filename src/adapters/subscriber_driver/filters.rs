//! Log filters of one block read, and the filters the driver holds in place of subscriptions.
use std::collections::BTreeSet;

use alloy_primitives::{Address, B256};
use evm_fork_cache::reactive::LogInterest;

use super::*;
use crate::alloy_rpc_types_eth::Filter;

impl<P> AlloyAmmSubscriberDriver<P>
where
    P: Provider<Ethereum> + Clone + Send + Sync + 'static,
{
    /// Whether no log is subscribed: every block's logs are read and matched here.
    pub(super) fn holds_log_filters(&self) -> bool {
        self.canonical_log_source == CanonicalLogSource::Reconcile
            && self.subscriber.config().preconfirmations == PreconfirmationMode::Disabled
    }

    /// Part `interests` into what the subscriber is told and what stays here.
    pub(super) fn split_interests(
        &self,
        interests: &[ReactiveInterest<Ethereum>],
    ) -> (
        Vec<ReactiveInterest<Ethereum>>,
        Vec<ReactiveInterest<Ethereum>>,
    ) {
        let holds = self.holds_log_filters();
        interests
            .iter()
            .cloned()
            .partition(|interest| !holds || !matches!(interest, ReactiveInterest::Logs(_)))
    }

    /// Every log interest in force, subscribed or held.
    pub(super) fn log_interests(&self) -> impl Iterator<Item = &LogInterest> {
        self.subscriber
            .registered_interests()
            .iter()
            .chain(self.held_logs.values().flatten())
            .filter_map(|interest| match interest {
                ReactiveInterest::Logs(logs) => Some(logs),
                _ => None,
            })
    }

    /// The `eth_getLogs` requests that cover `filters` for one block.
    pub(super) fn block_filters(&self, filters: &[Filter]) -> Vec<Filter> {
        if self.holds_log_filters() {
            merged_filters(filters, self.max_addresses_per_get_logs)
        } else {
            reconciliation_filters(filters, self.max_addresses_per_get_logs)
        }
    }
}

/// One request per block for all emitters, wider than the interests: match its logs locally.
///
/// Emitters without an event constraint are read apart, so that they do not widen the
/// others, and filters without an emitter keep their own topics.
fn merged_filters(filters: &[Filter], max_addresses: usize) -> Vec<Filter> {
    let (open, addressed): (Vec<_>, Vec<_>) = filters
        .iter()
        .cloned()
        .partition(|filter| filter.address.is_empty());
    let (by_event, any_event): (Vec<_>, Vec<_>) = addressed
        .into_iter()
        .partition(|filter| !filter.topics[0].is_empty());

    let events: BTreeSet<B256> = by_event
        .iter()
        .flat_map(|filter| filter.topics[0].iter().copied())
        .collect();
    let by_event_base = Filter::new().event_signature(events.into_iter().collect::<Vec<_>>());

    let mut requests = chunked(&by_event, by_event_base, max_addresses);
    requests.extend(chunked(&any_event, Filter::new(), max_addresses));
    requests.extend(reconciliation_filters(&open, max_addresses));

    requests
}

/// `base` once per chunk of the emitters `filters` name.
fn chunked(filters: &[Filter], base: Filter, max_addresses: usize) -> Vec<Filter> {
    let addresses: BTreeSet<Address> = filters
        .iter()
        .flat_map(|filter| filter.address.iter().copied())
        .collect();

    addresses
        .into_iter()
        .collect::<Vec<_>>()
        .chunks(max_addresses.max(1))
        .map(|chunk| base.clone().address(chunk.to_vec()))
        .collect()
}

pub(super) fn reconciliation_filters(filters: &[Filter], max_addresses: usize) -> Vec<Filter> {
    // Only equal topic tuples can share an address union. Combining arbitrary
    // address/topic sets creates a cross product; dropping indexed topics can
    // turn a position-specific interest into an entire protocol feed.
    let mut groups: Vec<Filter> = Vec::new();
    for filter in filters {
        if let Some(group) = groups
            .iter_mut()
            .find(|group| group.topics == filter.topics)
        {
            if group.address.is_empty() || filter.address.is_empty() {
                group.address = Default::default();
            } else {
                group.address = group
                    .address
                    .iter()
                    .chain(filter.address.iter())
                    .copied()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
                    .into();
            }
        } else {
            groups.push(filter.clone());
        }
    }
    groups
        .into_iter()
        .flat_map(|group| {
            if group.address.is_empty() {
                return vec![group];
            }
            group
                .address
                .iter()
                .copied()
                .collect::<Vec<_>>()
                .chunks(max_addresses.max(1))
                .map(|chunk| group.clone().address(chunk.to_vec()))
                .collect()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merged_reads_join_emitters_without_widening_them_to_any_event() {
        let [a, b, c] = [1, 2, 3].map(Address::repeat_byte);
        let [first, second, id] = [4, 5, 6].map(B256::repeat_byte);
        let open = Filter::new().event_signature(first).topic1(id);
        let filters = [
            Filter::new().address(a).event_signature(first).topic1(id),
            Filter::new().address(b).event_signature(second),
            Filter::new().address(c),
            open.clone(),
        ];

        let merged = merged_filters(&filters, 2_000);

        assert_eq!(
            merged,
            vec![
                Filter::new()
                    .address(vec![a, b])
                    .event_signature(vec![first, second]),
                Filter::new().address(vec![c]),
                open,
            ]
        );
        assert_eq!(merged_filters(&filters[..2], 1).len(), 2);
    }

    #[test]
    fn preserves_emitter_topic_pairs_and_every_indexed_constraint() {
        let first = Filter::new()
            .address(Address::repeat_byte(1))
            .event_signature(B256::repeat_byte(2))
            .topic1(B256::repeat_byte(3));
        let second = Filter::new()
            .address(Address::repeat_byte(4))
            .event_signature(B256::repeat_byte(5))
            .topic3(B256::repeat_byte(6));
        assert_eq!(
            reconciliation_filters(&[first.clone(), second.clone()], 256),
            vec![first, second]
        );
    }

    #[test]
    fn equal_predicates_coalesce_and_chunk_without_losing_topics() {
        let filters: Vec<_> = (0..=255)
            .map(|i| {
                Filter::new()
                    .address(Address::repeat_byte(i))
                    .event_signature(B256::repeat_byte(2))
                    .topic1(B256::repeat_byte(3))
                    .topic2(B256::repeat_byte(4))
            })
            .collect();
        let result = reconciliation_filters(&filters, 100);
        assert_eq!(
            result.iter().map(|f| f.address.len()).collect::<Vec<_>>(),
            [100, 100, 56]
        );
        assert!(result.iter().all(|f| f.topics == filters[0].topics));
    }
    #[test]
    fn wildcard_and_disjoint_predicates_preserve_the_original_union() {
        let a = Address::repeat_byte(1);
        let b = Address::repeat_byte(2);
        let t = B256::repeat_byte(3);
        let filters = vec![
            Filter::new()
                .event_signature(t)
                .topic2(B256::repeat_byte(4)),
            Filter::new().address(a).topic1(B256::repeat_byte(5)),
            Filter::new()
                .address(b)
                .event_signature(B256::repeat_byte(6)),
        ];
        let result = reconciliation_filters(&filters, 1);
        let matches = |filters: &[Filter], address, topics: [B256; 4]| {
            filters.iter().any(|f| {
                (f.address.is_empty() || f.address.matches(&address))
                    && f.topics
                        .iter()
                        .zip(topics.iter())
                        .all(|(expected, topic)| expected.is_empty() || expected.matches(topic))
            })
        };
        for address in [a, b, Address::ZERO] {
            for first in [t, B256::repeat_byte(6), B256::ZERO] {
                for second in [B256::repeat_byte(5), B256::ZERO] {
                    for third in [B256::repeat_byte(4), B256::ZERO] {
                        let topics = [first, second, third, B256::ZERO];
                        assert_eq!(
                            matches(&filters, address, topics),
                            matches(&result, address, topics)
                        );
                    }
                }
            }
        }
    }
}
