//! Cache-line-aligned **Lean 2-Tier Hierarchical Timing Wheel** for sub-second and
//! 60-minute rolling-horizon scheduling.
//!
//! Aligns with `docs/Planet_Scale_Distributed_Job_Scheduler.md` Section 7:
//! - **Wheel 0**: `100 × 10ms` (`1 second`) for Priority Tier 0 sub-second precision (`P99 < 20ms`).
//! - **Wheel 1**: `3,600 × 1s` (`60 minutes`) covering 100% of the 30-minute in-memory staging
//!   horizon with 2× headroom and a single-hop `Wheel 1 → Wheel 0` cascade at `T - 1s`.
//! - Long-horizon jobs (`> 30m` up to `30d`) stay on ScyllaDB NVMe until pulled into `Wheel 1`
//!   by each node's in-process Band 4 Frontier Loader.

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

/// Number of `10ms` buckets in **Wheel 0** (`100 × 10ms = 1 second`).
pub const WHEEL0_BUCKETS: usize = 100;
/// Number of `1s` buckets in **Wheel 1** (`3,600 × 1s = 60 minutes`, 2× the 30m staging window).
pub const WHEEL1_BUCKETS: usize = 3_600;

/// Lean 2-Tier Production Hierarchical Timing Wheel:
/// - **Wheel 0**: `100 × 10ms` buckets (`1s`, **Tier 0 express lane**, `P99 < 20ms`)
/// - **Wheel 1**: `3,600 × 1s` buckets (`60m` rolling horizon), each partitioned into 3 per-tier
///   sub-buckets (`[Tier0, Tier1, Tier2]`) so:
///   - `T - 1s` cascade detaches **only `Tier 0`** in $O(1)$ (`< 50ns`) without touching Tier 1/2
///   - `100ms` ticks pop **only `Tier 1`**
///   - `1s` ticks pop **only `Tier 2`**
pub struct HierarchicalTimingWheel {
    wheel0_10ms: Vec<Mutex<Vec<CompactTaskEntry>>>,
    wheel1_1s: Vec<[Mutex<Vec<CompactTaskEntry>>; 3]>,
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
    /// Allocates both timing wheel rings (`Wheel 0: 100×10ms`, `Wheel 1: 3,600×1s×3 tiers`)
    /// and concurrent dedup/payload side tables.
    pub fn new() -> Self {
        Self {
            wheel0_10ms: (0..WHEEL0_BUCKETS).map(|_| Mutex::new(Vec::new())).collect(),
            wheel1_1s: (0..WHEEL1_BUCKETS)
                .map(|_| [Mutex::new(Vec::new()), Mutex::new(Vec::new()), Mutex::new(Vec::new())])
                .collect(),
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

    /// Routes a compact entry to the appropriate wheel tier (`Wheel 0` or `Wheel 1`).
    /// Uses `div_euclid`/`rem_euclid` so negative/edge timestamps still map to valid `[0, N)` indices.
    fn place_entry(&self, entry: CompactTaskEntry, now_ms: i64) {
        let delta_ms = entry.scheduled_epoch_ms - now_ms;
        // Tier 0 tasks due within 1s go straight to Wheel 0 (`100 × 10ms = 1s`) for sub-20ms P99
        // dispatch accuracy; all other staged tasks (up to the 60m Wheel 1 horizon) go directly
        // into Wheel 1 (`3,600 × 1s`).
        if entry.priority_tier == 0 && delta_ms < 1_000 {
            let idx = (entry.scheduled_epoch_ms.div_euclid(10)).rem_euclid(WHEEL0_BUCKETS as i64)
                as usize;
            self.wheel0_10ms[idx].lock().push(entry);
        } else {
            let idx = (entry.scheduled_epoch_ms.div_euclid(1_000))
                .rem_euclid(WHEEL1_BUCKETS as i64) as usize;
            let tier_idx = usize::from(entry.priority_tier.min(2));
            self.wheel1_1s[idx][tier_idx].lock().push(entry);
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

    /// True $O(1)$ (`< 50ns`) detachment of **only the Tier-0 sub-bucket** in `Wheel 1[second_slot]`.
    /// Tier 1 and Tier 2 sub-buckets are never locked or scanned.
    pub fn detach_wheel1_tier0_bucket(&self, second_slot: usize) -> Vec<CompactTaskEntry> {
        let mut guard = self.wheel1_1s[second_slot % WHEEL1_BUCKETS][0].lock();
        std::mem::take(&mut *guard)
    }

    /// Inserts a chunk of detached Tier-0 entries into `Wheel 0` (`100 × 10ms`) using striped
    /// per-bucket locking (one lock acquisition per destination `10ms` bucket).
    /// Invoked concurrently by [`crate::cascade_pool::CascadeWorkerPool`] background workers.
    pub fn insert_wheel0_chunk(&self, entries: &[CompactTaskEntry]) -> usize {
        let mut grouped_w0: HashMap<usize, Vec<CompactTaskEntry>> = HashMap::new();
        let mut moved = 0usize;
        for &entry in entries {
            if !self.payloads.contains_key(&entry.payload_slot) {
                continue; // Already cancelled/evicted
            }
            let idx = (entry.scheduled_epoch_ms.div_euclid(10)).rem_euclid(WHEEL0_BUCKETS as i64)
                as usize;
            grouped_w0.entry(idx).or_default().push(entry);
            moved += 1;
        }
        for (idx, mut batch) in grouped_w0 {
            self.wheel0_10ms[idx].lock().append(&mut batch);
        }
        moved
    }

    /// Synchronous single-hop cascade helper (`Wheel 1 [Tier 0]` -> `Wheel 0 [10ms]`) in
    /// `chunk_size` batches. Tier 1 and Tier 2 sub-buckets are never touched.
    pub fn cascade_wheel1_to_wheel0(&self, second_slot: usize, _now_ms: i64, chunk_size: usize) -> usize {
        let detached = self.detach_wheel1_tier0_bucket(second_slot);
        let mut cascaded = 0usize;
        for chunk in detached.chunks(chunk_size.max(1)) {
            cascaded += self.insert_wheel0_chunk(chunk);
        }
        cascaded
    }

    /// O(1) single-slot pop of due tasks (`scheduled_epoch_ms <= now_ms`) from **Wheel 1**
    /// (`3,600 × 1s`). When `tier_filter` is `Some(tier_u8)` (e.g. `Some(1)` on `100ms` ticks,
    /// `Some(2)` on `1s` ticks), ONLY that tier's sub-bucket is locked and popped; `None` pops
    /// remaining due entries across all 3 tier sub-buckets for that slot.
    pub fn pop_due_wheel1_slot(
        &self,
        second_slot: usize,
        now_ms: i64,
        tier_filter: Option<u8>,
    ) -> Vec<StagedTask> {
        let mut due = Vec::new();
        let slot = &self.wheel1_1s[second_slot % WHEEL1_BUCKETS];
        let range = match tier_filter {
            Some(t) => {
                let idx = usize::from(t.min(2));
                idx..=idx
            }
            None => 0..=2,
        };
        for tier_idx in range {
            let mut guard = slot[tier_idx].lock();
            if guard.is_empty() {
                continue;
            }
            let mut remaining = Vec::new();
            for entry in guard.drain(..) {
                if entry.scheduled_epoch_ms <= now_ms {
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

    /// Pops all due tasks (`scheduled_epoch_ms <= now_ms`) from **Wheel 1** (`3,600 × 1s` dispatch wheel).
    pub fn pop_due_wheel1(&self, now_ms: i64) -> Vec<StagedTask> {
        // Full catch-up scan across all 3,600 × 1s slots (used by handoff & time-jump tests).
        let mut due = Vec::new();
        for slot in &self.wheel1_1s {
            for bucket in slot {
                let mut guard = bucket.lock();
                if guard.is_empty() {
                    continue;
                }
                let mut remaining = Vec::new();
                for entry in guard.drain(..) {
                    if entry.scheduled_epoch_ms <= now_ms {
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

        // Tier 1 due in 2 minutes -> directly into Wheel 1 (3,600 × 1s = 60m horizon)
        let two_min = now + 120_000;
        assert!(wheel.insert_if_absent(mk_task("j_w1_2m", PriorityTier::Tier1, two_min), now));

        // Tier 0 due in 2 minutes + 340ms -> Wheel 1 now, then single-hop cascade into Wheel 0 at T-1s
        let two_min_t0 = now + 120_340;
        assert!(wheel.insert_if_absent(mk_task("j_t0_2m", PriorityTier::Tier0, two_min_t0), now));

        // Cancelled task evicted before firing
        assert!(wheel.insert_if_absent(mk_task("j_cancel", PriorityTier::Tier0, now + 100), now));
        assert!(wheel.evict_job("j_cancel"));

        // Pop Wheel 0 at now + 300ms -> only j_t0 fires
        let fired_w0 = wheel.pop_due_wheel0(now + 300);
        assert_eq!(fired_w0.len(), 1);
        assert_eq!(fired_w0[0].envelope.job_id, "j_t0");

        // Single-hop cascade of Tier 0 task from Wheel 1 -> Wheel 0 at T-1s
        let sec_slot = (two_min_t0.div_euclid(1_000)).rem_euclid(WHEEL1_BUCKETS as i64) as usize;
        assert_eq!(
            wheel.cascade_wheel1_to_wheel0(sec_slot, two_min_t0 - 500, 1_000),
            1
        );
        let fired_w0_cascaded = wheel.pop_due_wheel0(two_min_t0);
        assert_eq!(fired_w0_cascaded.len(), 1);
        assert_eq!(fired_w0_cascaded[0].envelope.job_id, "j_t0_2m");

        // Tier 1 task stays in Wheel 1 and fires directly at two_min (no Wheel 2 needed!)
        let fired_w1 = wheel.pop_due_wheel1(two_min);
        assert_eq!(fired_w1.len(), 1);
        assert_eq!(fired_w1[0].envelope.job_id, "j_w1_2m");
    }

    #[test]
    fn tiered_slot_pop_separates_tier1_100ms_and_tier2_1s_cadences() {
        let wheel = HierarchicalTimingWheel::new();
        let now = 1_700_000_000_000_i64;
        let target_sec_ms = now + 5_000;
        let slot = (target_sec_ms.div_euclid(1_000)).rem_euclid(WHEEL1_BUCKETS as i64) as usize;

        // Stage Tier 0 (+5.25s), Tier 1 (+5.10s), and Tier 2 (+5.00s) into the same Wheel 1 slot.
        assert!(wheel.insert_if_absent(mk_task("t0_5s", PriorityTier::Tier0, target_sec_ms + 250), now));
        assert!(wheel.insert_if_absent(mk_task("t1_5s", PriorityTier::Tier1, target_sec_ms + 100), now));
        assert!(wheel.insert_if_absent(mk_task("t2_5s", PriorityTier::Tier2, target_sec_ms), now));

        // At T - 1s, cascade moves ONLY Tier 0 into Wheel 0; Tier 1 & Tier 2 stay in Wheel 1.
        assert_eq!(
            wheel.cascade_wheel1_to_wheel0(slot, target_sec_ms - 500, 1_000),
            1
        );

        // On 100ms tick at target_sec_ms + 100ms, Tier 1 pops while Tier 2 remains for the 1s tick.
        let t1 = wheel.pop_due_wheel1_slot(slot, target_sec_ms + 100, Some(1));
        assert_eq!(t1.len(), 1);
        assert_eq!(t1[0].envelope.job_id, "t1_5s");

        // On 10ms tick at target_sec_ms + 250ms, cascaded Tier 0 pops from Wheel 0.
        let t0 = wheel.pop_due_wheel0(target_sec_ms + 250);
        assert_eq!(t0.len(), 1);
        assert_eq!(t0[0].envelope.job_id, "t0_5s");

        // On 1s tick at target_sec_ms + 1000ms, Tier 2 pops from Wheel 1.
        let t2 = wheel.pop_due_wheel1_slot(slot, target_sec_ms + 1_000, None);
        assert_eq!(t2.len(), 1);
        assert_eq!(t2[0].envelope.job_id, "t2_5s");
    }
}
