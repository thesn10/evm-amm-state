//! The loaded pools waiting to join, and when a package that failed is tried again.

use std::time::Duration;

use tokio::time::Instant;

use super::adoption::AmmLoadedPool;
use super::*;
use crate::adapters::runtime::AmmReadClass;

const MAX_ERRORS: u32 = 5;
const MAX_WAIT: Duration = Duration::from_secs(30);

/// How a package failed to join.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AmmAdoptionFailure {
    /// A provider read failed; rejected requests count as lasting.
    Read(AmmReadClass),
    /// The next block can change the outcome.
    Passing,
    /// The same pools would fail the same way.
    Lasting,
}

/// Loaded pools waiting to join together.
pub(super) struct AmmAdoptionQueue {
    waiting: VecDeque<AmmLoadedPool>,
    /// Halved after a failure, so that one bad pool cannot hold up the others.
    package_limit: usize,
    /// The point the last failed attempt began at; the next one waits for another.
    failed_at: Option<AmmStatePoint>,
    /// Attempts in a row the node did not answer.
    unanswered: u32,
    /// Nothing is tried before this while the node does not answer.
    not_before: Option<Instant>,
}

impl Default for AmmAdoptionQueue {
    fn default() -> Self {
        Self {
            waiting: VecDeque::new(),
            package_limit: usize::MAX,
            failed_at: None,
            unanswered: 0,
            not_before: None,
        }
    }
}

impl AmmAdoptionQueue {
    pub(super) fn push(&mut self, pool: AmmLoadedPool) {
        self.waiting.push_back(pool);
    }

    /// Whether a package can be tried now.
    pub(super) fn is_due(&self, point: AmmStatePoint) -> bool {
        self.failed_at != Some(point) && self.next_at().is_some_and(|at| at <= Instant::now())
    }

    /// When a wait ends that nothing else would wake the runtime for.
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.next_at().filter(|at| *at > Instant::now())
    }

    /// The earliest time at which any waiting pool may be tried.
    fn next_at(&self) -> Option<Instant> {
        let now = Instant::now();
        let pool = self
            .waiting
            .iter()
            .map(|pool| pool.not_before.unwrap_or(now))
            .min()?;

        Some(self.not_before.map_or(pool, |queue| queue.max(pool)))
    }

    /// The next package of pools whose wait is over.
    pub(super) fn take(&mut self) -> Vec<AmmLoadedPool> {
        let now = Instant::now();
        let (mut due, later): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|pool| pool.not_before.is_none_or(|at| at <= now));
        let package = due.drain(..self.package_limit.min(due.len())).collect();
        self.waiting = due.into_iter().chain(later).collect();

        package
    }

    pub(super) fn succeeded(&mut self) {
        self.package_limit = self.package_limit.saturating_mul(2);
        self.unanswered = 0;
        self.not_before = None;
    }

    /// Queue a failed `package` again, or hand back the single pool to give up on.
    pub(super) fn failed(
        &mut self,
        mut package: Vec<AmmLoadedPool>,
        failure: AmmAdoptionFailure,
        point: AmmStatePoint,
    ) -> Option<AmmLoadedPool> {
        use AmmAdoptionFailure::{Lasting, Passing, Read};

        let alone = package.len() == 1;
        let halved = (package.len() / 2).max(1);
        let now = Instant::now();
        match failure {
            Lasting | Read(AmmReadClass::Rejected) if alone => return package.pop(),
            Passing | Lasting | Read(AmmReadClass::Rejected) => {
                self.failed_at = Some(point);
                package
                    .into_iter()
                    .rev()
                    .for_each(|pool| self.waiting.push_front(pool));
            }
            Read(AmmReadClass::Unanswered) => {
                self.failed_at = None;
                self.unanswered = self.unanswered.saturating_add(1);
                self.not_before = Some(now + wait_after(self.unanswered));
                self.waiting.extend(package);
            }
            Read(AmmReadClass::Errored) => {
                if alone && package[0].errors + 1 >= MAX_ERRORS {
                    return package.pop();
                }
                self.failed_at = None;
                let delayed = package.into_iter().map(|pool| delayed(pool, alone, now));
                self.waiting.extend(delayed);
            }
        }
        self.package_limit = halved;

        None
    }
}

/// Halving only isolates the bad pool; attempts count once it is alone.
fn delayed(mut pool: AmmLoadedPool, alone: bool, now: Instant) -> AmmLoadedPool {
    pool.errors += u32::from(alone);
    pool.not_before = Some(now + wait_after(pool.errors));

    pool
}

/// 1 s after the first failure, doubling up to 30 s.
fn wait_after(failures: u32) -> Duration {
    let doubled = 1 << failures.saturating_sub(1).min(5);
    Duration::from_secs(doubled).min(MAX_WAIT)
}

#[cfg(all(test, feature = "uniswap-v2"))]
mod tests {
    use alloy_primitives::{Address, B256};

    use super::*;
    use crate::adapters::{PoolGeneration, PoolInstanceId, PoolRegistration};

    fn pool(id: u8) -> AmmLoadedPool {
        let key = PoolKey::UniswapV2(Address::repeat_byte(id));
        let instance = PoolInstanceId::new(key.clone(), PoolGeneration::new(1));
        let owner = RuntimeOwnerId::Pool(instance.clone());

        AmmLoadedPool::new(
            RuntimeWorkId::new(owner, WorkId::new(u64::from(id))),
            instance,
            PoolRegistration::new(key),
            point(1),
        )
    }

    fn point(block: u64) -> AmmStatePoint {
        AmmStatePoint::post_block(1, block, B256::ZERO)
    }

    async fn pass(seconds: u64) {
        tokio::time::advance(Duration::from_secs(seconds)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_package_waits_longer_each_time_without_end() {
        let mut queue = AmmAdoptionQueue::default();
        (1..=4).for_each(|id| queue.push(pool(id)));
        let failure = AmmAdoptionFailure::Read(AmmReadClass::Unanswered);

        for (seconds, size) in [1, 2, 4, 8, 16, 30, 30, 30]
            .into_iter()
            .zip([4, 2, 1, 1, 1, 1, 1, 1])
        {
            let package = queue.take();
            assert_eq!(package.len(), size);
            assert!(queue.failed(package, failure, point(1)).is_none());
            pass(seconds - 1).await;
            assert!(!queue.is_due(point(1)) && queue.deadline().is_some());
            pass(1).await;
            assert!(queue.is_due(point(1)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_errored_pool_is_given_up_after_five_attempts_alone() {
        let mut queue = AmmAdoptionQueue::default();
        (1..=2).for_each(|id| queue.push(pool(id)));
        let failure = AmmAdoptionFailure::Read(AmmReadClass::Errored);

        // Halving is no attempt
        let package = queue.take();
        assert!(queue.failed(package, failure, point(1)).is_none());
        pass(1).await;

        // A second pool joins while the first waits
        let package = queue.take();
        assert!(queue.failed(package, failure, point(1)).is_none());
        let other = queue.take();
        assert_eq!(other.len(), 1);
        queue.succeeded();
        for seconds in [1, 2, 4] {
            pass(seconds).await;
            let package = queue.take();
            assert!(queue.failed(package, failure, point(1)).is_none());
        }
        pass(8).await;

        let package = queue.take();
        assert!(queue.failed(package, failure, point(1)).is_some());
        assert!(queue.deadline().is_none() && !queue.is_due(point(1)));
    }

    #[tokio::test]
    async fn a_rejected_pool_is_given_up_once_alone() {
        let mut queue = AmmAdoptionQueue::default();
        (1..=2).for_each(|id| queue.push(pool(id)));
        let failure = AmmAdoptionFailure::Read(AmmReadClass::Rejected);

        let package = queue.take();
        assert!(queue.failed(package, failure, point(1)).is_none());
        assert!(!queue.is_due(point(1)) && queue.is_due(point(2)));
        let package = queue.take();
        assert!(queue.failed(package, failure, point(2)).is_some());
    }
}
