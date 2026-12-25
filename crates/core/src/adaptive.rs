use std::sync::Mutex;

/// Successes at the best known size before looking for a larger one again.
const PATIENCE: u32 = 200;

/// Finds the largest request size that a server accepts.
///
/// Servers limit block ranges, result counts and batches, but each in its own
/// way and rarely in a machine-readable form. So this only learns from which
/// sizes worked: it doubles until one fails, then searches between the largest
/// good and the smallest bad size. Now and then it forgets the bad size, since
/// limits on result counts allow for more in quiet parts of the chain.
#[derive(Debug)]
pub struct AdaptiveSize {
    max: u64,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    size: u64,
    /// Largest size that worked, or 0.
    good: u64,
    /// Smallest size that failed.
    bad: Option<u64>,
    /// Successes since the search ended.
    settled: u32,
}

impl AdaptiveSize {
    /// Both sizes are raised to at least 1, and `initial` is capped at `max`.
    pub fn new(initial: u64, max: u64) -> Self {
        let max = max.max(1);
        Self {
            max,
            state: Mutex::new(State {
                size: initial.clamp(1, max),
                good: 0,
                bad: None,
                settled: 0,
            }),
        }
    }

    /// The size to use for the next request.
    pub fn get(&self) -> u64 {
        self.lock().size
    }

    /// Reports that a request of `size` worked.
    pub fn succeeded(&self, size: u64) {
        let mut state = self.lock();
        // Smaller requests, such as the end of a range, say nothing new.
        if size < state.size {
            return;
        }
        state.good = state.good.max(size);
        if state.bad.is_some_and(|bad| bad <= state.good) {
            state.bad = None;
        }
        state.size = match state.bad {
            None => size.saturating_mul(2),
            Some(bad) if bad - state.good > (state.good / 8).max(1) => state.good.midpoint(bad),
            Some(_) => {
                state.settled += 1;
                if state.settled >= PATIENCE {
                    state.settled = 0;
                    state.bad = None;
                }
                state.good
            }
        }
        .min(self.max);
    }

    /// Reports that a request of `size` was too large. For any `size` above 1,
    /// [`Self::get`] returns less than that afterwards.
    pub fn failed(&self, size: u64) {
        let mut state = self.lock();
        let bad = state.bad.map_or(size, |bad| bad.min(size));
        state.bad = Some(bad);
        state.settled = 0;
        if state.good >= bad {
            // It worked before, but not for this part of the chain.
            state.good = bad / 2;
        }
        if state.size >= bad {
            state.size = if state.good > 0 { state.good } else { bad / 2 }.max(1);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // No code can panic while holding the lock.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sends `requests` to a server with a fixed limit; returns the failures.
    fn drive(size: &AdaptiveSize, limit: u64, requests: u32) -> u32 {
        let mut failures = 0;
        for _ in 0..requests {
            let next = size.get();
            if next <= limit {
                size.succeeded(next);
            } else {
                size.failed(next);
                assert!(size.get() < next);
                failures += 1;
            }
        }
        failures
    }

    #[test]
    fn settles_close_below_any_limit_with_few_failures() {
        for limit in [1, 2, 3, 10, 50, 100, 999, 1_999] {
            let size = AdaptiveSize::new(100, 2_000);
            let failures = drive(&size, limit, 40);
            assert!(failures <= 10, "limit {limit}: {failures} failures");
            let settled = size.get();
            assert!(
                settled <= limit && settled >= limit - limit / 8,
                "{settled}/{limit}"
            );
            // Looking for a higher limit must stay cheap.
            let failures = drive(&size, limit, 10_000);
            assert!(failures <= 250, "limit {limit}: {failures} later failures");
        }
    }

    #[test]
    fn grows_to_the_maximum_and_never_beyond() {
        let size = AdaptiveSize::new(100, 1_000);
        assert_eq!(drive(&size, u64::MAX, 100), 0);
        assert_eq!(size.get(), 1_000);

        let fixed = AdaptiveSize::new(7, 7);
        assert_eq!(drive(&fixed, u64::MAX, 100), 0);
        assert_eq!(fixed.get(), 7);
    }

    #[test]
    fn follows_a_limit_that_moves() {
        let size = AdaptiveSize::new(100, 100_000);
        drive(&size, 5_000, 100);
        drive(&size, 40, 100);
        assert!((35..=40).contains(&size.get()), "{}", size.get());
        drive(&size, 5_000, 300);
        assert!((4_375..=5_000).contains(&size.get()), "{}", size.get());
    }

    #[test]
    fn late_results_of_larger_requests_do_not_disturb() {
        // Several requests of the same size are usually in flight.
        let size = AdaptiveSize::new(100, 10_000);
        for _ in 0..4 {
            size.failed(100);
        }
        assert_eq!(size.get(), 50);
        size.succeeded(50);
        size.failed(100);
        assert_eq!(size.get(), 75);
    }
}
