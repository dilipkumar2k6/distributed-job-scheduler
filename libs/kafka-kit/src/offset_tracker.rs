//! Per-partition contiguous offset watermark tracking for out-of-order async Kafka workers.
//!
//! Because tasks spawned onto Tokio finish out of order, committing the highest completed
//! offset would silently skip slower in-flight offsets on crash. This tracker advances the
//! committable watermark only across contiguous completions starting at `base_offset`.

use std::collections::{BTreeSet, HashMap};

/// Identifies a Kafka (topic, partition) pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: i32,
}

impl TopicPartition {
    /// Creates a new `(topic, partition)` key.
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }
}

/// Per-partition contiguous offset watermark tracker for safe out-of-order async execution.
///
/// Tracks `base_offset` (the lowest uncommitted offset still in flight) and `completed`
/// (offsets >= `base_offset` that reached a durable terminal/deferred state).
/// Only `base_offset` is ever committed to Kafka, guaranteeing zero silent message loss on crash.
#[derive(Debug, Default)]
pub struct SinglePartitionTracker {
    base_offset: Option<i64>,
    highest_seen: Option<i64>,
    completed: BTreeSet<i64>,
    last_committed: Option<i64>,
}

impl SinglePartitionTracker {
    /// Records that `offset` has been polled and dispatched for async execution.
    pub fn mark_in_flight(&mut self, offset: i64) {
        // Anchor `base_offset` on the first polled offset and advance the high-water mark.
        if self.base_offset.is_none() {
            self.base_offset = Some(offset);
        }
        self.highest_seen = Some(self.highest_seen.map_or(offset, |h| h.max(offset)));
    }

    /// Marks `offset` as durably handled and advances `base_offset` across all contiguous completions.
    pub fn mark_completed(&mut self, offset: i64) {
        // Record the completed offset (seeding `base_offset` if called out-of-band).
        if self.base_offset.is_none() {
            self.base_offset = Some(offset);
        }
        self.completed.insert(offset);
        if let Some(mut base) = self.base_offset {
            // Drain every contiguous completed offset starting at `base` so the watermark
            // leaps forward as soon as a head-of-line slow task finishes.
            while self.completed.remove(&base) {
                base += 1;
            }
            self.base_offset = Some(base);
        }
    }

    /// Next offset to commit to Kafka (representing all offsets < returned value durably handled).
    pub fn committable_offset(&self) -> Option<i64> {
        let base = self.base_offset?;
        // Skip redundant broker commit RPCs when the watermark has not moved.
        if self.last_committed == Some(base) {
            return None;
        }
        // Only commit if at least one offset has advanced beyond the initial base
        if self.highest_seen.map_or(false, |h| base > self.last_committed.unwrap_or(-1) && base <= h + 1) {
            Some(base)
        } else {
            None
        }
    }

    /// Records that Kafka durably accepted `offset` as the committed consumer-group watermark.
    pub fn mark_committed(&mut self, offset: i64) {
        self.last_committed = Some(offset);
    }

    /// Number of uncommitted offsets currently pinned behind `base_offset`.
    pub fn offset_skew(&self) -> usize {
        // Bounded by `max_offset_skew` via `OffsetSkewGuard` so a single stalled task
        // cannot grow `completed` unboundedly in RAM or cause massive crash-replay windows.
        match (self.base_offset, self.highest_seen) {
            (Some(base), Some(high)) if high >= base => (high - base + 1) as usize,
            _ => 0,
        }
    }

    /// Returns the number of offsets still actively executing (not yet completed).
    pub fn in_flight_count(&self) -> usize {
        self.offset_skew().saturating_sub(self.completed.len())
    }
}

/// Manages contiguous offset watermarks across all partitions assigned to a consumer pod.
#[derive(Debug, Default)]
pub struct PartitionOffsetTracker {
    max_offset_skew: usize,
    partitions: HashMap<TopicPartition, SinglePartitionTracker>,
}

impl PartitionOffsetTracker {
    /// Creates a multi-partition tracker with the given per-partition `max_offset_skew` ceiling.
    pub fn new(max_offset_skew: usize) -> Self {
        Self {
            max_offset_skew,
            partitions: HashMap::new(),
        }
    }

    /// Initializes tracking state for a newly assigned partition.
    pub fn on_assigned(&mut self, tp: TopicPartition) {
        self.partitions.entry(tp).or_default();
    }

    /// Removes a revoked partition and returns its final committable offset (if any) for pre-rebalance commit.
    pub fn on_revoked(&mut self, tp: &TopicPartition) -> Option<i64> {
        self.partitions
            .remove(tp)
            .and_then(|t| t.committable_offset())
    }

    /// Marks `offset` on `tp` as in-flight.
    pub fn mark_in_flight(&mut self, tp: &TopicPartition, offset: i64) {
        self.partitions
            .entry(tp.clone())
            .or_default()
            .mark_in_flight(offset);
    }

    /// Marks `offset` on `tp` as durably completed/deferred, advancing the contiguous watermark if possible.
    pub fn mark_completed(&mut self, tp: &TopicPartition, offset: i64) {
        self.partitions
            .entry(tp.clone())
            .or_default()
            .mark_completed(offset);
    }

    /// Returns `true` if `tp`'s uncommitted offset span has reached or exceeded `max_offset_skew`.
    pub fn is_skew_exceeded(&self, tp: &TopicPartition) -> bool {
        self.partitions
            .get(tp)
            .map(|t| t.offset_skew() >= self.max_offset_skew)
            .unwrap_or(false)
    }

    /// Returns the count of actively executing (incomplete) offsets on `tp`.
    pub fn in_flight_for(&self, tp: &TopicPartition) -> usize {
        self.partitions
            .get(tp)
            .map(|t| t.in_flight_count())
            .unwrap_or(0)
    }

    /// Collects all partitions that have a new contiguous offset ready to commit.
    pub fn collect_committable(&self) -> HashMap<TopicPartition, i64> {
        let mut out = HashMap::new();
        for (tp, tracker) in &self.partitions {
            if let Some(off) = tracker.committable_offset() {
                out.insert(tp.clone(), off);
            }
        }
        out
    }

    /// Updates `last_committed` across all partitions after a successful Kafka commit call.
    pub fn mark_all_committed(&mut self, committed: &HashMap<TopicPartition, i64>) {
        for (tp, off) in committed {
            if let Some(tracker) = self.partitions.get_mut(tp) {
                tracker.mark_committed(*off);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_of_order_completions_never_commit_past_slow_offset() {
        let mut tracker = PartitionOffsetTracker::new(5_000);
        let tp = TopicPartition::new("jobs.dispatch.tier0", 0);
        tracker.on_assigned(tp.clone());

        // Offsets 100, 101, 102 in flight
        tracker.mark_in_flight(&tp, 100);
        tracker.mark_in_flight(&tp, 101);
        tracker.mark_in_flight(&tp, 102);

        // 102 and 100 finish, but 101 is still running!
        tracker.mark_completed(&tp, 102);
        assert_eq!(tracker.collect_committable().get(&tp), Some(&100)); // Nothing contiguous past 100 yet
        tracker.mark_completed(&tp, 100);
        assert_eq!(tracker.collect_committable().get(&tp), Some(&101)); // 100 done, stops at 101

        // Once 101 finishes, contiguous watermark leaps straight to 103!
        tracker.mark_completed(&tp, 101);
        let ready = tracker.collect_committable();
        assert_eq!(ready.get(&tp), Some(&103));
        tracker.mark_all_committed(&ready);
        assert!(tracker.collect_committable().is_empty());
    }

    #[test]
    fn skew_guard_triggers_at_threshold() {
        let mut tracker = PartitionOffsetTracker::new(3);
        let tp = TopicPartition::new("jobs.dispatch.tier1", 1);
        tracker.mark_in_flight(&tp, 10);
        tracker.mark_in_flight(&tp, 11);
        assert!(!tracker.is_skew_exceeded(&tp));
        tracker.mark_in_flight(&tp, 12);
        assert!(tracker.is_skew_exceeded(&tp));
        tracker.mark_completed(&tp, 10);
        assert!(!tracker.is_skew_exceeded(&tp));
    }
}
