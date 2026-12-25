use std::{sync::Mutex, time::Duration};

use tokio::time::Instant;

const MIN_PAUSE: Duration = Duration::from_millis(250);
const MAX_PAUSE: Duration = Duration::from_secs(8);

/// Pauses all requests together once the node reports a rate limit. If each
/// request backed off alone, the others would keep the limit exceeded.
#[derive(Debug)]
pub struct Throttle(Mutex<State>);

#[derive(Debug)]
struct State {
    until: Instant,
    /// Length of the next pause.
    pause: Duration,
}

impl Throttle {
    pub fn new() -> Self {
        Self(Mutex::new(State {
            until: Instant::now(),
            pause: MIN_PAUSE,
        }))
    }

    /// Waits until requests may be sent.
    pub async fn ready(&self) {
        loop {
            let until = self.lock().until;
            if until <= Instant::now() {
                return;
            }
            tokio::time::sleep_until(until).await;
        }
    }

    pub fn limited(&self) {
        let mut state = self.lock();
        let now = Instant::now();
        // Requests sent before the pause fail together and count once.
        if state.until <= now {
            state.until = now + state.pause;
            state.pause = (state.pause * 2).min(MAX_PAUSE);
        }
    }

    pub fn succeeded(&self) {
        let mut state = self.lock();
        // Slowly, as some requests get through even above the limit.
        state.pause = (state.pause * 9 / 10).max(MIN_PAUSE);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // No code can panic while holding the lock.
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn pauses_grow_with_repeated_limits_and_shrink_again() {
        let throttle = Throttle::new();
        let mut last = Duration::ZERO;
        for expected in [250, 500, 1_000, 2_000, 4_000, 8_000, 8_000] {
            // Several requests in flight run into the same limit.
            for _ in 0..8 {
                throttle.limited();
            }
            let started = Instant::now();
            throttle.ready().await;
            last = started.elapsed();
            assert_eq!(last.as_millis(), expected);
        }
        for _ in 0..100 {
            throttle.succeeded();
        }
        throttle.limited();
        let started = Instant::now();
        throttle.ready().await;
        assert!(started.elapsed() < last);
        assert_eq!(started.elapsed(), MIN_PAUSE);
    }
}
