//! Cache-line-aligned Hierarchical Timing Wheel for sub-second and rolling-horizon scheduling.
//!
//! Uses a 2-tier hot dispatch structure — **Wheel 0** (`100 × 10ms` for Tier 0 precision)
//! and **Wheel 1** (`60 × 1s` for standard dispatch) — fed by **Wheel 2** (`60 × 1m`
//! rolling 1-hour horizon) via lock-free bucket detach and chunked cascade, with dormant
//! Wheel 3 (`24 × 1h`) and Wheel 4 (`30 × 1d`) expansion hooks.

use common_types::{PriorityTier, TaskExecutionEnvelope};
use dashmap::{DashMap, DashSet};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

/// Cache-line-aligned (exact 64 bytes) compact wheel index entry.
/// Keeps hot timing-wheel buckets L1/L2 CPU-cache friendly while full payload envelopes
/// live in an indexed side table keyed by `payload_slot`.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct CompactTaskEntry {
    pub scheduled_epoch_ms: i64, // 8 bytes
    pub payload_slot: u64,       // 8 bytes
    pub job_id_hash: u64,        // 8 bytes
    pub tenant_hash: u64,        // 8 bytes
    pub virtual_shard_id: u32,   // 4 bytes
    pub priority_tier: u8,       // 1 byte (0=Tier0, 1=Tier1, 2=Tier2)
    pub is_recurring: u8,        // 1 byte
    pub _reserved: [u8; 26],     // 26 bytes -> total = 64 bytes
}

impl CompactTaskEntry {
    /// Decodes the compact `u8` priority byte back into a typed `PriorityTier`.
    pub fn tier(&self) -> PriorityTier {
        match self.priority_tier {
            0 => PriorityTier::Tier0,
            1 => PriorityTier::Tier1,
            _ => PriorityTier::Tier2,
        }
    }
}

/// Full staged task payload stored alongside its `CompactTaskEntry` slot.
#[derive(Debug, Clone)]
pub struct StagedTask {
    pub virtual_shard_id: u32,
    pub is_recurring: bool,
    pub envelope: TaskExecutionEnvelope,
}

/// Lean Production Hierarchical Timing Wheel:
/// - **Wheel 0**: 100 × 10ms buckets (Tier 0 sub-second precision, P99 < 20ms)
/// - **Wheel 1**: 60 × 1s buckets (active dispatch second wheel)
/// - **Wheel 2**: 60 × 1m buckets (1-hour rolling horizon, lock-free detach & chunked cascade)
/// - **Wheel 3 / Wheel 4**: Dormant horizon expansion hooks (24×1h / 30×1d)
pub struct HierarchicalTimingWheel {
    wheel0_10ms: Vec<Mutex<Vec<CompactTaskEntry>>>,
    wheel1_1s: Vec<Mutex<Vec<CompactTaskEntry>>>,
    wheel2_1m: Vec<Mutex<Vec<CompactTaskEntry>>>,
    /// Dormant horizon expansion hooks (Wheel 3: 24×1h, Wheel 4: 30×1d).
    wheel3_1h_hook: Vec<Mutex<Vec<CompactTaskEntry>>>,
    wheel4_1d_hook: Vec<Mutex<Vec<CompactTaskEntry>>>,
    /// Per-shard `DashSet<job_id>` for O(1) `insert_if_absent()` dedup across Push & Loader.
    dedup_by_shard: DashMap<u32, Arc<DashSet<String>>>,
    /// Side storage for full envelopes keyed by monotonic `payload_slot`.
    payloads: DashMap<u64, StagedTask>,
    /// Reverse index `job_id -> payload_slot` for O(1) Phase 2 cancellation eviction.
    job_to_slot: DashMap<String, (u32, u64)>,
    next_slot: std::sync::atomic::AtomicU64,
}

impl Default for HierarchicalTimingWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl HierarchicalTimingWheel {
    /// Allocates all timing wheel buckets and concurrent dedup/payload side tables.
    pub fn new() -> Self {
        Self {
            wheel0_10ms: (0..100).map(|_| Mutex::new(Vec::new())).collect(),
            wheel1_1s: (0..60).map(|_| Mutex::new(Vec::new())).collect(),
            wheel2_1m: (0..60).map(|_| Mutex::new(Vec::new())).collect(),
            wheel3_1h_hook: (0..24).map(|_| Mutex::new(Vec::new())).collect(),
            wheel4_1d_hook: (0..30).map(|_| Mutex::new(Vec::new())).collect(),
            dedup_by_shard: DashMap::new(),
            payloads: DashMap::new(),
            job_to_slot: DashMap::new(),
            next_slot: std::sync::atomic::AtomicU64::new(1),
        }
    }

    fn shard_dedup(&self, virtual_shard_id: u32) -> Arc<DashSet<String>> {
        self.dedup_by_shard
            .entry(virtual_shard_id)
            .or_insert_with(|| Arc::new(DashSet::new()))
            .clone()
    }

    /// Inserts a task into the appropriate wheel tier iff `job_id` is not already staged
    /// for `virtual_shard_id`. Returns `true` if newly inserted, `false` if deduplicated.
    pub fn insert_if_absent(&self, task: StagedTask, now_ms: i64) -> bool {
        // O(1) per-shard deduplication across Feeder 1 (push) and Feeder 2 (frontier/recovery loader).
        let dedup = self.shard_dedup(task.virtual_shard_id);
        if !dedup.insert(task.envelope.job_id.clone()) {
            return false;
        }

        // Allocate a monotonic payload slot and pack a cache-line-aligned 64B index entry.
        let slot = self
            .next_slot
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let sched_ms = task.envelope.scheduled_epoch_ms;
        let tier_u8 = match task.envelope.priority_tier {
            PriorityTier::Tier0 => 0,
            PriorityTier::Tier1 => 1,
            PriorityTier::Tier2 => 2,
        };

        let entry = CompactTaskEntry {
            scheduled_epoch_ms: sched_ms,
            payload_slot: slot,
            job_id_hash: fnv1a_64(task.envelope.job_id.as_bytes()),
            tenant_hash: fnv1a_64(task.envelope.tenant_id.as_bytes()),
            virtual_shard_id: task.virtual_shard_id,
            priority_tier: tier_u8,
            is_recurring: u8::from(task.is_recurring),
            _reserved: [0u8; 26],
        };

        // Insert full payload and reverse index before placing the compact entry into a
        // wheel bucket so a concurrent tick can never observe a slot with a missing payload.
        self.job_to_slot
            .insert(task.envelope.job_id.clone(), (task.virtual_shard_id, slot));
        self.payloads.insert(slot, task);

        // Place the compact entry into the finest wheel tier covering its remaining delay.
        self.place_entry(entry, now_ms);
        true
    }

    /// Routes a compact entry to the finest wheel tier covering `scheduled_epoch_ms - now_ms`.
    /// Uses `div_euclid`/`rem_euclid` so negative/edge timestamps still map to valid `[0, N)` indices.
    fn place_entry(&self, entry: CompactTaskEntry, now_ms: i64) {
        let delta_ms = entry.scheduled_epoch_ms - now_ms;
        // Tier 0 tasks due within 1s go to Wheel 0 (10ms buckets, 100 slots = 1s span)
        // for sub-20ms P99 dispatch accuracy; all other <60s tasks go to Wheel 1 (1s buckets).
        if entry.priority_tier == 0 && delta_ms < 1_000 {
            let idx = (entry.scheduled_epoch_ms.div_euclid(10)).rem_euclid(100) as usize;
            self.wheel0_10ms[idx].lock().push(entry);
        } else if delta_ms < 60_000 {
            let idx = (entry.scheduled_epoch_ms.div_euclid(1_000)).rem_euclid(60) as usize;
            self.wheel1_1s[idx].lock().push(entry);
        } else if delta_ms < 3_600_000 {
            let idx = (entry.scheduled_epoch_ms.div_euclid(60_000)).rem_euclid(60) as usize;
            self.wheel2_1m[idx].lock().push(entry);
        } else if delta_ms < 86_400_000 {
            let idx = (entry.scheduled_epoch_ms.div_euclid(3_600_000)).rem_euclid(24) as usize;
            self.wheel3_1h_hook[idx].lock().push(entry);
        } else {
            let idx = (entry.scheduled_epoch_ms.div_euclid(86_400_000)).rem_euclid(30) as usize;
            self.wheel4_1d_hook[idx].lock().push(entry);
        }
    }

    /// Phase 2 Cancellation: O(1) eviction from the side payload table & dedup set.
    /// The compact wheel entry becomes a harmless no-op tombstone when popped.
    pub fn evict_job(&self, job_id: &str) -> bool {
        // Remove from reverse index, side payload table, and shard dedup set; any remaining
        // CompactTaskEntry in a wheel bucket becomes a harmless tombstone skipped on pop.
        if let Some((_, (shard_id, slot))) = self.job_to_slot.remove(job_id) {
            self.payloads.remove(&slot);
            if let Some(dedup) = self.dedup_by_shard.get(&shard_id) {
                dedup.remove(job_id);
            }
            return true;
        }
        false
    }

    /// Lock-free bucket detach + chunked cascade (`chunk_size` = 1,000) from Wheel 2 (1m)
    /// into Wheel 1 (1s) / Wheel 0 (10ms) without holding the Wheel 2 bucket lock during redistribution.
    pub fn cascade_wheel2_bucket(&self, minute_slot: usize, now_ms: i64, chunk_size: usize) -> usize {
        // Detach the entire minute bucket with O(1) `mem::take` so producers staging new
        // tasks into Wheel 2 are never blocked while we redistribute entries in chunks.
        let detached: Vec<CompactTaskEntry> = {
            let mut guard = self.wheel2_1m[minute_slot % 60].lock();
            std::mem::take(&mut *guard)
        };

        // Process in bounded chunks and group by destination bucket to minimize lock
        // acquisitions on Wheel 0 / Wheel 1 during high-volume minute rollovers.
        let mut cascaded = 0usize;
        for chunk in detached.chunks(chunk_size.max(1)) {
            let mut grouped_w1: HashMap<usize, Vec<CompactTaskEntry>> = HashMap::new();
            let mut grouped_w0: HashMap<usize, Vec<CompactTaskEntry>> = HashMap::new();
            for &entry in chunk {
                if !self.payloads.contains_key(&entry.payload_slot) {
                    continue; // Already cancelled/evicted
                }
                if entry.priority_tier == 0 && entry.scheduled_epoch_ms - now_ms < 1_000 {
                    let idx = (entry.scheduled_epoch_ms.div_euclid(10)).rem_euclid(100) as usize;
                    grouped_w0.entry(idx).or_default().push(entry);
                } else {
                    let idx = (entry.scheduled_epoch_ms.div_euclid(1_000)).rem_euclid(60) as usize;
                    grouped_w1.entry(idx).or_default().push(entry);
                }
                cascaded += 1;
            }
            // Flush grouped batches into destination Wheel 0 / Wheel 1 buckets with one lock per bucket.
            for (idx, mut batch) in grouped_w0 {
                self.wheel0_10ms[idx].lock().append(&mut batch);
            }
            for (idx, mut batch) in grouped_w1 {
                self.wheel1_1s[idx].lock().append(&mut batch);
            }
        }
        cascaded
    }

    /// Pops all due tasks (`scheduled_epoch_ms <= now_ms`) from **Wheel 0** (10ms Tier 0 wheel).
    pub fn pop_due_wheel0(&self, now_ms: i64) -> Vec<StagedTask> {
        // Scan all 100 × 10ms buckets, popping entries with `scheduled_epoch_ms <= now_ms`
        // and retaining future entries in place.
        let mut due = Vec::new();
        for bucket in &self.wheel0_10ms {
            let mut guard = bucket.lock();
            if guard.is_empty() {
                continue;
            }
            let mut remaining = Vec::new();
            for entry in guard.drain(..) {
                if entry.scheduled_epoch_ms <= now_ms {
                    // If `payloads.remove` returns None, the job was already evicted via
                    // Phase 2 cancellation — silently discard the tombstone entry.
                    if let Some((_, task)) = self.payloads.remove(&entry.payload_slot) {
                        self.job_to_slot.remove(&task.envelope.job_id);
                        if let Some(dedup) = self.dedup_by_shard.get(&task.virtual_shard_id) {
                            dedup.remove(&task.envelope.job_id);
                        }
                        due.push(task);
                    }
                } else {
                    remaining.push(entry);
                }
            }
            *guard = remaining;
        }
        due
    }

    /// Pops all due tasks (`scheduled_epoch_ms <= now_ms`) from **Wheel 1** (1s dispatch wheel).
    pub fn pop_due_wheel1(&self, now_ms: i64) -> Vec<StagedTask> {
        // Scan all 60 × 1s buckets, popping entries with `scheduled_epoch_ms <= now_ms`
        // and retaining future entries in place.
        let mut due = Vec::new();
        for bucket in &self.wheel1_1s {
            let mut guard = bucket.lock();
            if guard.is_empty() {
                continue;
            }
            let mut remaining = Vec::new();
            for entry in guard.drain(..) {
                if entry.scheduled_epoch_ms <= now_ms {
                    // If `payloads.remove` returns None, the job was already evicted via
                    // Phase 2 cancellation — silently discard the tombstone entry.
                    if let Some((_, task)) = self.payloads.remove(&entry.payload_slot) {
                        self.job_to_slot.remove(&task.envelope.job_id);
                        if let Some(dedup) = self.dedup_by_shard.get(&task.virtual_shard_id) {
                            dedup.remove(&task.envelope.job_id);
                        }
                        due.push(task);
                    }
                } else {
                    remaining.push(entry);
                }
            }
            *guard = remaining;
        }
        due
    }

    /// Returns the number of live (non-evicted, non-popped) tasks currently staged in the wheel.
    pub fn staged_count(&self) -> usize {
        self.payloads.len()
    }
}

/// Non-cryptographic 64-bit FNV-1a hash used to pack compact job/tenant fingerprints into 64B entries.
fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{ExecutionTarget, InvocationType, PayloadDescriptor, RetryPolicy};

    fn mk_task(job_id: &str, tier: PriorityTier, sched_ms: i64) -> StagedTask {
        StagedTask {
            virtual_shard_id: 42,
            is_recurring: false,
            envelope: TaskExecutionEnvelope {
                job_id: job_id.to_string(),
                tenant_id: "acme".to_string(),
                idempotency_key: format!("idem_{job_id}"),
                priority_tier: tier,
                scheduled_epoch_ms: sched_ms,
                deadline_epoch_ms: None,
                retry_count: 0,
                execution_target: ExecutionTarget {
                    invocation_type: InvocationType::HttpWebhook,
                    target_endpoint: "http://example.local/hook".to_string(),
                    http_method: "POST".to_string(),
                    grpc_service: None,
                    grpc_method: None,
                    auth_provider: None,
                    timeout_ms: 5_000,
                    heartbeat_cadence_ms: 1_500,
                    event_schema: None,
                },
                payload_descriptor: PayloadDescriptor::default(),
                retry_policy: RetryPolicy::default(),
                traceparent: None,
                tracestate: None,
                parent_job_id: None,
                data_residency: Default::default(),
            },
        }
    }

    #[test]
    fn compact_task_entry_is_exact_64_byte_cache_line() {
        assert_eq!(std::mem::size_of::<CompactTaskEntry>(), 64);
        assert_eq!(std::mem::align_of::<CompactTaskEntry>(), 64);
    }

    #[test]
    fn dedup_cascade_and_eviction_work_accurately() {
        let wheel = HierarchicalTimingWheel::new();
        let now = 1_700_000_000_000_i64;

        // Tier 0 due in 250ms -> Wheel 0
        assert!(wheel.insert_if_absent(mk_task("j_t0", PriorityTier::Tier0, now + 250), now));
        // Duplicate rejected
        assert!(!wheel.insert_if_absent(mk_task("j_t0", PriorityTier::Tier0, now + 250), now));

        // Tier 1 due in 2 minutes -> Wheel 2
        let two_min = now + 120_000;
        assert!(wheel.insert_if_absent(mk_task("j_w2", PriorityTier::Tier1, two_min), now));

        // Cancelled task evicted before firing
        assert!(wheel.insert_if_absent(mk_task("j_cancel", PriorityTier::Tier0, now + 100), now));
        assert!(wheel.evict_job("j_cancel"));

        // Pop Wheel 0 at now + 300ms -> only j_t0 fires
        let fired_w0 = wheel.pop_due_wheel0(now + 300);
        assert_eq!(fired_w0.len(), 1);
        assert_eq!(fired_w0[0].envelope.job_id, "j_t0");

        // Cascade Wheel 2 bucket into Wheel 1, then pop at two_min
        let min_slot = (two_min.div_euclid(60_000)).rem_euclid(60) as usize;
        assert_eq!(wheel.cascade_wheel2_bucket(min_slot, two_min - 5_000, 1_000), 1);
        let fired_w1 = wheel.pop_due_wheel1(two_min);
        assert_eq!(fired_w1.len(), 1);
        assert_eq!(fired_w1[0].envelope.job_id, "j_w2");
    }
}
