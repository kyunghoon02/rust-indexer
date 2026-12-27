use std::{sync::Mutex, time::Duration};

use tokio::{sync::Notify, time::Instant};

const MIN_PAUSE: Duration = Duration::from_millis(250);
const MAX_PAUSE: Duration = Duration::from_secs(8);

/// Pauses all requests together once the node reports a rate limit or fails. If
/// each request backed off alone, the others would keep the limit exceeded.
#[derive(Debug)]
pub struct Throttle {
    /// Longest time that a request takes.
    timeout: Duration,
    max_outage_pause: Duration,
    state: Mutex<State>,
    /// Wakes those who wait when `until` has changed.
    changed: Notify,
}

#[derive(Debug)]
struct State {
    until: Instant,
    /// Length of the next pause.
    pause: Duration,
    outage: Option<Outage>,
}

/// Until a request succeeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outage {
    Paused,
    /// One request is finding out whether it is over.
    Probing,
}

impl Throttle {
    pub fn new(timeout: Duration, max_outage_pause: Duration) -> Self {
        Self {
            timeout,
            max_outage_pause,
            state: Mutex::new(State {
                until: Instant::now(),
                pause: MIN_PAUSE,
                outage: None,
            }),
            changed: Notify::new(),
        }
    }

    /// Waits until a request may be sent.
    pub async fn ready(&self) {
        loop {
            // Before looking at the state, to not miss a change right after.
            let changed = self.changed.notified();
            let until = {
                let mut state = self.lock();
                let now = Instant::now();
                if state.until <= now {
                    if state.outage.is_some() {
                        state.outage = Some(Outage::Probing);
                        // By then it has ended, even if nobody reports how.
                        state.until = now + self.timeout;
                    }
                    return;
                }
                state.until
            };
            tokio::select! {
                () = tokio::time::sleep_until(until) => {}
                () = changed => {}
            }
        }
    }

    /// Whether it would take a while to find out if an outage is over.
    pub fn is_down(&self) -> bool {
        let state = self.lock();
        state.outage.is_some() && state.until > Instant::now()
    }

    pub fn limited(&self) {
        let mut state = self.lock();
        let now = Instant::now();
        // Requests sent before the pause fail together and count once.
        if state.until <= now || state.outage.is_some() {
            state.outage = None;
            state.until = now + state.pause.min(MAX_PAUSE);
            state.pause = (state.pause * 2).min(MAX_PAUSE);
            self.changed.notify_waiters();
        }
    }

    /// Like [`Self::limited`], if the node could not be reached or is broken.
    pub fn failed(&self) {
        let mut state = self.lock();
        state.pause = match state.outage {
            None => MIN_PAUSE,
            Some(Outage::Probing) => (state.pause * 2).min(self.max_outage_pause),
            // Sent before the pause.
            Some(Outage::Paused) => return,
        };
        state.outage = Some(Outage::Paused);
        state.until = Instant::now() + state.pause;
        self.changed.notify_waiters();
    }

    /// Also ends an outage if the request was sent before it, since the node has
    /// just answered. If that is wrong, the next request starts a new one.
    pub fn succeeded(&self) {
        let mut state = self.lock();
        if state.outage.take().is_some() {
            state.until = Instant::now();
            state.pause = MIN_PAUSE;
            self.changed.notify_waiters();
        }
        // Slowly, as some requests get through even above the limit.
        state.pause = (state.pause * 9 / 10).max(MIN_PAUSE);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // No code can panic while holding the lock.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    async fn waits(throttle: &Throttle) -> Duration {
        let started = Instant::now();
        throttle.ready().await;
        started.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn pauses_grow_with_repeated_limits_and_shrink_again() {
        let throttle = Throttle::new(SECOND, SECOND);
        let mut last = Duration::ZERO;
        for expected in [250, 500, 1_000, 2_000, 4_000, 8_000, 8_000] {
            // Several requests in flight run into the same limit.
            for _ in 0..8 {
                throttle.limited();
            }
            last = waits(&throttle).await;
            assert_eq!(last.as_millis(), expected);
        }
        for _ in 0..100 {
            throttle.succeeded();
        }
        throttle.limited();
        let shortest = waits(&throttle).await;
        assert!(shortest < last);
        assert_eq!(shortest, MIN_PAUSE);
    }

    #[tokio::test(start_paused = true)]
    async fn one_request_at_a_time_checks_whether_an_outage_is_over() {
        let throttle = Throttle::new(10 * SECOND, SECOND);
        for expected in [250, 500, 1_000, 1_000] {
            // Several requests in flight fail together.
            for _ in 0..8 {
                throttle.failed();
            }
            assert_eq!(waits(&throttle).await.as_millis(), expected);
        }
        // Nobody else may try until the last request has failed or timed out.
        let second = async { tokio::time::timeout(9 * SECOND, throttle.ready()).await };
        assert!(second.await.is_err());
        assert_eq!(waits(&throttle).await, SECOND);

        // Everyone continues as soon as it succeeds.
        let started = Instant::now();
        let others = futures::future::join_all((0..8).map(|_| throttle.ready()));
        let probe = async {
            tokio::time::sleep(SECOND).await;
            throttle.succeeded();
        };
        tokio::join!(others, probe);
        assert_eq!(started.elapsed(), SECOND);
    }
}
