//! Dual-watermark hysteresis flow-control state machine for Kafka consumer partitions.
//!
//! Coordinates pod-wide backpressure (concurrency HWM, RSS memory soft cap) with
//! per-partition guards (dedicated tenant saturation, offset skew) while preventing
//! rapid pause/resume thrashing on Kafka brokers.

use crate::offset_tracker::TopicPartition;
use std::collections::{HashMap, HashSet};

/// Independent condition that can hold a Kafka partition in the paused state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PauseReason {
    /// Pod-wide in-flight task count reached 100% of `max_inflight_worker`.
    GlobalHighWatermark,
    /// Pod RSS memory ratio reached the 80% cgroup soft cap.
    MemorySoftCap,
    /// Single-tenant dedicated partition hit its per-tenant concurrency limit.
    DedicatedTenantSaturated,
    /// Uncommitted offset skew behind a slow head-of-line job exceeded `max_offset_skew`.
    OffsetSkewGuard,
}

impl PauseReason {
    /// Returns the Prometheus label value for this pause reason.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GlobalHighWatermark => "global_hwm",
            Self::MemorySoftCap => "memory_soft_cap",
            Self::DedicatedTenantSaturated => "dedicated_tenant",
            Self::OffsetSkewGuard => "offset_skew",
        }
    }
}

/// Minimal diff of Kafka `pause()` and `resume()` operations produced by [`FlowControlController::evaluate`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FlowControlDelta {
    pub to_pause: Vec<TopicPartition>,
    pub to_resume: Vec<TopicPartition>,
}

/// Dual-watermark (100% High / 70% Low hysteresis) pause/resume controller.
/// Tracks per-partition pause reasons so a partition only resumes when ALL reasons clear.
#[derive(Debug)]
pub struct FlowControlController {
    max_inflight_worker: usize,
    low_watermark_worker: usize,
    rss_pause_ratio: f64,
    rss_resume_ratio: f64,
    global_paused: bool,
    rss_paused: bool,
    assigned: HashSet<TopicPartition>,
    active_reasons: HashMap<TopicPartition, HashSet<PauseReason>>,
    currently_paused: HashSet<TopicPartition>,
}

impl FlowControlController {
    /// Creates a controller with 100%/70% concurrency hysteresis and 80%/65% RSS hysteresis.
    pub fn new(max_inflight_worker: usize) -> Self {
        // 30% deadband (100% pause -> 70% resume) prevents rapid pause/resume thrashing
        // when tasks complete one-by-one at the concurrency ceiling.
        let low_watermark_worker = ((max_inflight_worker as f64) * 0.70).floor() as usize;
        Self {
            max_inflight_worker,
            low_watermark_worker,
            rss_pause_ratio: 0.80,
            rss_resume_ratio: 0.65,
            global_paused: false,
            rss_paused: false,
            assigned: HashSet::new(),
            active_reasons: HashMap::new(),
            currently_paused: HashSet::new(),
        }
    }

    /// Synchronizes the controller with the consumer's current partition assignment,
    /// pruning any revoked partitions so stale pause reasons do not leak across rebalances.
    pub fn set_assigned(&mut self, partitions: impl IntoIterator<Item = TopicPartition>) {
        // Replace active assignment and prune revoked partitions so stale pause state cannot leak.
        self.assigned = partitions.into_iter().collect();
        self.active_reasons
            .retain(|tp, _| self.assigned.contains(tp));
        self.currently_paused.retain(|tp| self.assigned.contains(tp));
    }

    /// Sets or clears a partition-scoped pause reason (e.g., `DedicatedTenantSaturated` or `OffsetSkewGuard`).
    pub fn set_partition_reason(&mut self, tp: &TopicPartition, reason: PauseReason, active: bool) {
        // Ignore updates for partitions not currently owned by this consumer instance.
        if !self.assigned.contains(tp) {
            return;
        }
        let set = self.active_reasons.entry(tp.clone()).or_default();
        if active {
            set.insert(reason);
        } else {
            set.remove(&reason);
        }
    }

    /// Evaluates global worker concurrency + RSS memory ratio + per-partition reasons,
    /// returning the exact minimal set of Kafka `pause()` and `resume()` calls to apply.
    pub fn evaluate(&mut self, current_worker_inflight: usize, rss_ratio: f64) -> FlowControlDelta {
        // 1. Global worker concurrency hysteresis (100% pause, <= 70% resume)
        if !self.global_paused && current_worker_inflight >= self.max_inflight_worker {
            self.global_paused = true;
        } else if self.global_paused && current_worker_inflight <= self.low_watermark_worker {
            self.global_paused = false;
        }

        // 2. Pod RSS soft guard hysteresis (80% pause, <= 65% resume)
        if !self.rss_paused && rss_ratio >= self.rss_pause_ratio {
            self.rss_paused = true;
        } else if self.rss_paused && rss_ratio <= self.rss_resume_ratio {
            self.rss_paused = false;
        }

        // 3. Reconcile global pause flags into each partition's reason set and emit minimal pause/resume diffs.
        let mut delta = FlowControlDelta::default();
        for tp in &self.assigned {
            let set = self.active_reasons.entry(tp.clone()).or_default();
            if self.global_paused {
                set.insert(PauseReason::GlobalHighWatermark);
            } else {
                set.remove(&PauseReason::GlobalHighWatermark);
            }
            if self.rss_paused {
                set.insert(PauseReason::MemorySoftCap);
            } else {
                set.remove(&PauseReason::MemorySoftCap);
            }

            // A partition stays paused until EVERY active reason has cleared, preventing
            // e.g. an RSS recovery from prematurely resuming a saturated dedicated partition.
            let should_be_paused = !set.is_empty();
            let is_paused = self.currently_paused.contains(tp);

            if should_be_paused && !is_paused {
                self.currently_paused.insert(tp.clone());
                delta.to_pause.push(tp.clone());
            } else if !should_be_paused && is_paused {
                self.currently_paused.remove(tp);
                delta.to_resume.push(tp.clone());
            }
        }
        delta
    }

    /// Counts how many currently assigned partitions have `reason` active (for Prometheus gauges).
    pub fn paused_count_by_reason(&self, reason: PauseReason) -> usize {
        self.active_reasons
            .values()
            .filter(|reasons| reasons.contains(&reason))
            .count()
    }

    /// Returns `true` if `tp` is currently paused on the Kafka consumer.
    pub fn is_paused(&self, tp: &TopicPartition) -> bool {
        self.currently_paused.contains(tp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hysteresis_prevents_pause_resume_thrashing() {
        let mut fc = FlowControlController::new(100);
        let p0 = TopicPartition::new("jobs.dispatch.tier0", 0);
        let p1 = TopicPartition::new("jobs.dispatch.tier0", 1);
        fc.set_assigned([p0.clone(), p1.clone()]);

        // Below 100 -> nothing paused
        let d = fc.evaluate(99, 0.30);
        assert!(d.to_pause.is_empty() && d.to_resume.is_empty());

        // Hit 100% HWM -> pauses both partitions
        let d = fc.evaluate(100, 0.30);
        assert_eq!(d.to_pause.len(), 2);
        assert!(fc.is_paused(&p0) && fc.is_paused(&p1));

        // Drain to 75% (still above 70% LWM) -> stays paused (no thrashing!)
        let d = fc.evaluate(75, 0.30);
        assert!(d.to_resume.is_empty());

        // Drain to 70% LWM -> resumes both
        let d = fc.evaluate(70, 0.30);
        assert_eq!(d.to_resume.len(), 2);
        assert!(!fc.is_paused(&p0) && !fc.is_paused(&p1));
    }

    #[test]
    fn dedicated_partition_pause_does_not_affect_other_partitions() {
        let mut fc = FlowControlController::new(500);
        let shared = TopicPartition::new("jobs.dispatch.tier1", 7);
        let dedicated = TopicPartition::new("jobs.dispatch.tier1", 42);
        fc.set_assigned([shared.clone(), dedicated.clone()]);

        fc.set_partition_reason(&dedicated, PauseReason::DedicatedTenantSaturated, true);
        let d = fc.evaluate(120, 0.20);
        assert_eq!(d.to_pause, vec![dedicated.clone()]);
        assert!(!fc.is_paused(&shared));
        assert!(fc.is_paused(&dedicated));

        fc.set_partition_reason(&dedicated, PauseReason::DedicatedTenantSaturated, false);
        let d = fc.evaluate(70, 0.20);
        assert_eq!(d.to_resume, vec![dedicated]);
    }
}
