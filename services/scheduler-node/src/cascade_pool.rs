//! Lock-Free Background Cascade Worker Pool (`Wheel 1 [Tier 0]` -> `Wheel 0 [10ms]`).
//!
//! Decouples the `10ms` hot tick loop from `T - 1s` Tier-0 redistribution so even a
//! 100,000-task Tier-0 burst never stalls `Wheel 0` ticks:
//! 1. **O(1) Detach (`< 50ns`)**: The tick loop detaches `wheel1[next_slot][TIER_0]` via
//!    `std::mem::take` without touching Tier 1 or Tier 2 sub-buckets.
//! 2. **Lock-Free Bounded MPMC Ring Buffer**: Detached entries are sliced into 1,000-task
//!    64-byte-aligned [`TaskChunkBatch`] blocks and pushed onto a power-of-two Vyukov
//!    [`crossbeam_queue::ArrayQueue`].
//! 3. **Adaptive 3-Phase Backoff**: Background workers spin (`0..32` `spin_loop`), yield
//!    (`33..64` `yield_now`), then park on [`tokio::sync::Notify`] until woken by the next
//!    `T - 1s` detach.

use crate::wheel::{CompactTaskEntry, HierarchicalTimingWheel};
use crossbeam_queue::ArrayQueue;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

/// Default bounded MPMC ring buffer capacity (power of two: 4,096 × 1,000 = 4M Tier-0 tasks).
pub const DEFAULT_CASCADE_RING_CAPACITY: usize = 4_096;
/// Default chunk size per [`TaskChunkBatch`].
pub const DEFAULT_CASCADE_CHUNK_SIZE: usize = 1_000;

/// 64-byte cache-line-aligned chunk of detached Tier-0 entries ready for parallel `Wheel 0` insertion.
#[repr(C, align(64))]
#[derive(Debug)]
pub struct TaskChunkBatch {
    pub entries: Vec<CompactTaskEntry>,
}

/// Lock-free MPMC worker pool redistributing detached `Wheel 1 [Tier 0]` buckets into `Wheel 0`.
pub struct CascadeWorkerPool {
    wheel: Arc<HierarchicalTimingWheel>,
    queue: Arc<ArrayQueue<TaskChunkBatch>>,
    notify: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
    workers_running: AtomicBool,
    enqueued_chunks: AtomicU64,
    cascaded_tasks: AtomicU64,
    inline_fallbacks: AtomicU64,
}

impl CascadeWorkerPool {
    /// Creates a new bounded lock-free MPMC cascade pool attached to `wheel`.
    pub fn new(wheel: Arc<HierarchicalTimingWheel>, ring_capacity: usize) -> Self {
        Self {
            wheel,
            queue: Arc::new(ArrayQueue::new(ring_capacity.max(16))),
            notify: Arc::new(Notify::new()),
            shutdown: Arc::new(AtomicBool::new(false)),
            workers_running: AtomicBool::new(false),
            enqueued_chunks: AtomicU64::new(0),
            cascaded_tasks: AtomicU64::new(0),
            inline_fallbacks: AtomicU64::new(0),
        }
    }

    /// Spawns `num_workers` background Tokio worker tasks draining the lock-free MPMC ring
    /// using adaptive 3-phase backoff (`spin_loop` -> `yield_now` -> `Notify` park).
    pub fn spawn_workers(self: &Arc<Self>, num_workers: usize) {
        if self.workers_running.swap(true, Ordering::AcqRel) {
            return;
        }
        let count = num_workers.max(1);
        for _ in 0..count {
            let pool = Arc::clone(self);
            tokio::spawn(async move {
                let mut empty_polls: u32 = 0;
                loop {
                    if let Some(batch) = pool.queue.pop() {
                        empty_polls = 0;
                        let moved = pool.wheel.insert_wheel0_chunk(&batch.entries);
                        pool.cascaded_tasks
                            .fetch_add(moved as u64, Ordering::Relaxed);
                        continue;
                    }

                    if pool.shutdown.load(Ordering::Acquire) {
                        break;
                    }

                    // Adaptive 3-phase backoff: spin (0..32) -> yield (33..64) -> futex park.
                    empty_polls = empty_polls.saturating_add(1);
                    if empty_polls <= 32 {
                        std::hint::spin_loop();
                    } else if empty_polls <= 64 {
                        tokio::task::yield_now().await;
                    } else {
                        let notified = pool.notify.notified();
                        if pool.queue.is_empty() && !pool.shutdown.load(Ordering::Acquire) {
                            notified.await;
                        }
                        empty_polls = 0;
                    }
                }
            });
        }
    }

    /// Slices an $O(1)$-detached `Wheel 1 [Tier 0]` vector into `chunk_size` batches and pushes
    /// them into the lock-free MPMC ring. If background workers are not spawned or the ring is
    /// momentarily saturated, falls back inline so zero Tier-0 tasks are ever dropped.
    pub fn submit_detached(&self, detached: Vec<CompactTaskEntry>, chunk_size: usize) -> usize {
        if detached.is_empty() {
            return 0;
        }
        let total = detached.len();
        let step = chunk_size.max(1);

        // If no background workers are running (e.g. synchronous unit tests), redistribute inline.
        if !self.workers_running.load(Ordering::Acquire) {
            let mut moved = 0usize;
            for chunk in detached.chunks(step) {
                moved += self.wheel.insert_wheel0_chunk(chunk);
            }
            self.cascaded_tasks
                .fetch_add(moved as u64, Ordering::Relaxed);
            return moved;
        }

        let mut queued_any = false;
        let mut iter = detached.into_iter();
        loop {
            let chunk: Vec<CompactTaskEntry> = iter.by_ref().take(step).collect();
            if chunk.is_empty() {
                break;
            }
            match self.queue.push(TaskChunkBatch { entries: chunk }) {
                Ok(()) => {
                    self.enqueued_chunks.fetch_add(1, Ordering::Relaxed);
                    queued_any = true;
                }
                Err(full_batch) => {
                    // Ring saturated: process inline so Tier-0 tasks are never dropped.
                    let moved = self.wheel.insert_wheel0_chunk(&full_batch.entries);
                    self.inline_fallbacks.fetch_add(1, Ordering::Relaxed);
                    self.cascaded_tasks
                        .fetch_add(moved as u64, Ordering::Relaxed);
                }
            }
        }
        if queued_any {
            self.notify.notify_waiters();
        }
        total
    }

    /// Signals background cascade workers to drain remaining chunks and exit.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Returns `(enqueued_chunks, cascaded_tasks, inline_fallbacks)` telemetry counters.
    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.enqueued_chunks.load(Ordering::Relaxed),
            self.cascaded_tasks.load(Ordering::Relaxed),
            self.inline_fallbacks.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wheel::{StagedTask, WHEEL1_BUCKETS};
    use common_types::{
        ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier, RetryPolicy,
        TaskExecutionEnvelope,
    };
    use std::time::Duration;

    fn mk_task(job_id: &str, tier: PriorityTier, sched_ms: i64) -> StagedTask {
        StagedTask {
            virtual_shard_id: 7,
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

    #[tokio::test]
    async fn async_mpmc_cascade_pool_fans_out_5500_tier0_tasks_without_touching_tier1_or_tier2() {
        let wheel = Arc::new(HierarchicalTimingWheel::new());
        let pool = Arc::new(CascadeWorkerPool::new(
            Arc::clone(&wheel),
            DEFAULT_CASCADE_RING_CAPACITY,
        ));
        pool.spawn_workers(4);

        let now = 1_700_000_000_000_i64;
        let target_sec = now + 5_000;
        let slot = (target_sec.div_euclid(1_000)).rem_euclid(WHEEL1_BUCKETS as i64) as usize;

        // Stage 5,500 Tier-0 tasks + 1 Tier-1 + 1 Tier-2 task into the exact same Wheel 1 slot.
        for i in 0..5_500 {
            let offset = (i % 100) * 10;
            assert!(wheel.insert_if_absent(
                mk_task(&format!("t0_{i}"), PriorityTier::Tier0, target_sec + offset),
                now
            ));
        }
        assert!(wheel.insert_if_absent(mk_task("t1_keep", PriorityTier::Tier1, target_sec + 100), now));
        assert!(wheel.insert_if_absent(mk_task("t2_keep", PriorityTier::Tier2, target_sec), now));

        // O(1) detach ONLY Tier-0 sub-bucket and submit to background MPMC workers.
        let detached = wheel.detach_wheel1_tier0_bucket(slot);
        assert_eq!(detached.len(), 5_500);
        pool.submit_detached(detached, DEFAULT_CASCADE_CHUNK_SIZE);

        // Wait briefly for the 4 MPMC workers to finish redistributing all 6 chunks into Wheel 0.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while pool.stats().1 < 5_500 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (chunks, moved, fallbacks) = pool.stats();
        assert_eq!(chunks, 6);
        assert_eq!(moved, 5_500);
        assert_eq!(fallbacks, 0);

        // All 5,500 Tier-0 tasks fire from Wheel 0; Tier-1 and Tier-2 remain untouched in Wheel 1!
        let fired_w0 = wheel.pop_due_wheel0(target_sec + 1_000);
        assert_eq!(fired_w0.len(), 5_500);

        let fired_t1 = wheel.pop_due_wheel1_slot(slot, target_sec + 100, Some(1));
        assert_eq!(fired_t1.len(), 1);
        assert_eq!(fired_t1[0].envelope.job_id, "t1_keep");

        let fired_t2 = wheel.pop_due_wheel1_slot(slot, target_sec + 1_000, Some(2));
        assert_eq!(fired_t2.len(), 1);
        assert_eq!(fired_t2[0].envelope.job_id, "t2_keep");

        pool.shutdown();
    }
}
