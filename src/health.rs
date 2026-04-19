use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Healthy = 0,
    Unhealthy = 1,
}

impl From<u8> for State {
    fn from(v: u8) -> Self {
        match v {
            1 => State::Unhealthy,
            _ => State::Healthy,
        }
    }
}

#[derive(Default)]
pub struct BackendHealth {
    state: AtomicU8,
    consecutive_failures: AtomicU32,
    last_failure_epoch_ms: AtomicI64,
    unhealthy_after_failures: u32,
    cooldown_ms: u64,
}

impl BackendHealth {
    pub fn new(unhealthy_after_failures: u32, cooldown_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            state: AtomicU8::new(State::Healthy as u8),
            consecutive_failures: AtomicU32::new(0),
            last_failure_epoch_ms: AtomicI64::new(0),
            unhealthy_after_failures,
            cooldown_ms,
        })
    }

    pub fn state(&self) -> State {
        State::from(self.state.load(Ordering::Acquire))
    }

    /// Called on any successful ClickHouse insert (direct or replay).
    pub fn record_success(&self) {
        self.consecutive_failures.store(0, Ordering::Release);
        self.state.store(State::Healthy as u8, Ordering::Release);
    }

    /// Called on CH insert failure. Returns the new state.
    pub fn record_failure(&self) -> State {
        let fails = self.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
        self.last_failure_epoch_ms
            .store(now_ms(), Ordering::Release);
        if fails >= self.unhealthy_after_failures {
            self.state.store(State::Unhealthy as u8, Ordering::Release);
            State::Unhealthy
        } else {
            self.state()
        }
    }

    /// Whether a direct attempt should be made right now. When Unhealthy,
    /// direct attempts are skipped until the cooldown elapses — at which point
    /// one probe attempt is allowed through (if it succeeds, the state flips
    /// back to Healthy; if it fails, the failure counter resumes climbing).
    pub fn should_attempt_direct(&self) -> bool {
        match self.state() {
            State::Healthy => true,
            State::Unhealthy => {
                let last = self.last_failure_epoch_ms.load(Ordering::Acquire);
                now_ms().saturating_sub(last) as u64 >= self.cooldown_ms
            }
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
