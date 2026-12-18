use dashmap::DashMap;
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

const WINDOW_SECS: usize = 30;
const MIN_SAMPLES: u64 = 20;
const ERROR_TRIP_RATIO: f64 = 0.50;
const OPEN_COOLDOWN: Duration = Duration::from_secs(10);
const HALF_OPEN_PROBES: u32 = 5;
const HALF_OPEN_RECOVERY_RATIO: f64 = 0.80;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug, Default, Clone, Copy)]
struct Bucket {
    sec_epoch: u64,
    successes: u64,
    failures: u64,
}

struct TenantBreakerInner {
    state: BreakerState,
    opened_at: Option<Instant>,
    buckets: [Bucket; WINDOW_SECS],
    half_open_in_flight: u32,
    half_open_successes: u32,
    half_open_failures: u32,
    epoch_origin: Instant,
}

impl TenantBreakerInner {
    fn new(now: Instant) -> Self {
        Self {
            state: BreakerState::Closed,
            opened_at: None,
            buckets: [Bucket::default(); WINDOW_SECS],
            half_open_in_flight: 0,
            half_open_successes: 0,
            half_open_failures: 0,
            epoch_origin: now,
        }
    }

    fn current_sec(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.epoch_origin).as_secs()
    }

    fn reset_window(&mut self) {
        self.buckets = [Bucket::default(); WINDOW_SECS];
        self.half_open_in_flight = 0;
        self.half_open_successes = 0;
        self.half_open_failures = 0;
    }

    fn allow_request(&mut self, now: Instant) -> bool {
        match self.state {
            BreakerState::Closed => true,
            BreakerState::Open => {
                if let Some(opened) = self.opened_at {
                    if now.saturating_duration_since(opened) >= OPEN_COOLDOWN {
                        self.state = BreakerState::HalfOpen;
                        self.half_open_in_flight = 1;
                        self.half_open_successes = 0;
                        self.half_open_failures = 0;
                        return true;
                    }
                }
                false
            }
            BreakerState::HalfOpen => {
                let total_probes =
                    self.half_open_in_flight + self.half_open_successes + self.half_open_failures;
                if total_probes < HALF_OPEN_PROBES {
                    self.half_open_in_flight += 1;
                    true
                } else {
                    false
                }
            }
        }
    }

    fn record_outcome(&mut self, now: Instant, succeeded: bool) {
        match self.state {
            BreakerState::Closed => {
                let sec = self.current_sec(now);
                let idx = (sec as usize) % WINDOW_SECS;
                if self.buckets[idx].sec_epoch != sec {
                    self.buckets[idx] = Bucket {
                        sec_epoch: sec,
                        successes: 0,
                        failures: 0,
                    };
                }
                if succeeded {
                    self.buckets[idx].successes += 1;
                } else {
                    self.buckets[idx].failures += 1;
                }

                // Evaluate 30s sliding window
                let mut total_ok = 0u64;
                let mut total_fail = 0u64;
                for b in &self.buckets {
                    if sec.saturating_sub(b.sec_epoch) < WINDOW_SECS as u64 {
                        total_ok += b.successes;
                        total_fail += b.failures;
                    }
                }
                let samples = total_ok + total_fail;
                if samples >= MIN_SAMPLES && (total_fail as f64) / (samples as f64) > ERROR_TRIP_RATIO
                {
                    self.state = BreakerState::Open;
                    self.opened_at = Some(now);
                }
            }
            BreakerState::HalfOpen => {
                self.half_open_in_flight = self.half_open_in_flight.saturating_sub(1);
                if succeeded {
                    self.half_open_successes += 1;
                } else {
                    self.half_open_failures += 1;
                }
                let finished = self.half_open_successes + self.half_open_failures;
                if finished >= HALF_OPEN_PROBES {
                    let ratio = (self.half_open_successes as f64) / (finished as f64);
                    if ratio >= HALF_OPEN_RECOVERY_RATIO {
                        self.state = BreakerState::Closed;
                        self.opened_at = None;
                        self.reset_window();
                    } else {
                        self.state = BreakerState::Open;
                        self.opened_at = Some(now);
                    }
                }
            }
            BreakerState::Open => {}
        }
    }
}

/// Per-tenant 30-second sliding-window circuit breaker (Section 5.3 / 9.5).
#[derive(Clone, Default)]
pub struct TenantCircuitBreaker {
    breakers: Arc<DashMap<String, Arc<Mutex<TenantBreakerInner>>>>,
}

impl TenantCircuitBreaker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn allow(&self, tenant_id: &str) -> bool {
        self.allow_at(tenant_id, Instant::now())
    }

    pub fn allow_at(&self, tenant_id: &str, now: Instant) -> bool {
        let entry = self
            .breakers
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(TenantBreakerInner::new(now))))
            .clone();
        let allowed = entry.lock().allow_request(now);
        allowed
    }

    pub fn record(&self, tenant_id: &str, succeeded: bool) {
        self.record_at(tenant_id, Instant::now(), succeeded);
    }

    pub fn record_at(&self, tenant_id: &str, now: Instant, succeeded: bool) {
        let entry = self
            .breakers
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(TenantBreakerInner::new(now))))
            .clone();
        entry.lock().record_outcome(now, succeeded);
    }

    pub fn state(&self, tenant_id: &str) -> BreakerState {
        self.breakers
            .get(tenant_id)
            .map(|b| b.lock().state)
            .unwrap_or(BreakerState::Closed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trips_open_on_50pct_errors_and_recovers_after_half_open_probes() {
        let cb = TenantCircuitBreaker::new();
        let t0 = Instant::now();

        // 20 samples: 9 ok, 11 fail (> 50%) -> trips OPEN
        for _ in 0..9 {
            assert!(cb.allow_at("tenant-a", t0));
            cb.record_at("tenant-a", t0, true);
        }
        for _ in 0..11 {
            assert!(cb.allow_at("tenant-a", t0));
            cb.record_at("tenant-a", t0, false);
        }
        assert_eq!(cb.state("tenant-a"), BreakerState::Open);
        assert!(!cb.allow_at("tenant-a", t0 + Duration::from_secs(5)));

        // Healthy tenant-b is completely unaffected
        assert!(cb.allow_at("tenant-b", t0 + Duration::from_secs(5)));

        // After 10s cool-down -> HALF-OPEN admits 5 probes; 4/5 (80%) recovers to CLOSED
        let t1 = t0 + Duration::from_secs(11);
        for i in 0..5 {
            assert!(cb.allow_at("tenant-a", t1));
            cb.record_at("tenant-a", t1, i != 0); // 4 successes, 1 failure = 80%
        }
        assert_eq!(cb.state("tenant-a"), BreakerState::Closed);
    }
}
