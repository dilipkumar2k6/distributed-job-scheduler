//! Section 13.2: Upstream Weighted Fair Queuing (WFQ) & Dominant Resource Fairness (DRF)
//! with Bounded Per-Tenant Deferral Queues and Crash-Safe Watermark Holdback.
//!
//! Enforces multi-tenant fairness between the Timing Wheel and Kafka dispatch without ever
//! pausing the `10ms` timing wheel clock:
//! 1. **Tier-0 Express Exemption**: Priority `Tier0` tasks (`P99 < 20ms`) always bypass WFQ/DRF
//!    deferral so noisy Tier-1/Tier-2 tenants never add jitter to mission-critical jobs.
//! 2. **Weighted Fair Queuing (WFQ)**: Each tenant $i$ has weight $w_i$ (default `1.0`). Under
//!    contention, its fair capacity share per tick is:
//!    `C_i = (w_i / sum(w_j)) * R_total_capacity`.
//! 3. **Dominant Resource Fairness (DRF)**: Tracks each tenant's dominant resource share across
//!    multi-dimensional cost `(tasks / tick_task_cap, payload_bytes / tick_byte_cap)` divided by
//!    weight `w_i`, always selecting the active tenant with the lowest weighted dominant share.
//! 4. **Bounded Per-Tenant FIFO Deferral Queue & Crash-Safe Watermark Holdback**: Excess tasks
//!    stay in tenant $i$'s bounded FIFO queue (default `64 MB` anti-OOM cap) and drain smoothly
//!    on subsequent ticks. While tasks remain queued, [`WfqDrfShaper::oldest_deferred_epoch_ms`]
//!    pins `last_dispatched_watermark_ms` behind the oldest un-emitted task so crash recovery
//!    rehydrates them cleanly from ScyllaDB with zero loss.

use crate::wheel::StagedTask;
use common_types::PriorityTier;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};

/// Default per-tenant in-memory WFQ Deferral Queue byte cap (`64 MB` anti-OOM bound).
pub const DEFAULT_MAX_DEFERRAL_BYTES_PER_TENANT: usize = 64 * 1024 * 1024;
/// Default tick byte capacity (`16 MB` per tick across all tenants) for DRF byte-share accounting.
pub const DEFAULT_TICK_BYTE_CAPACITY: usize = 16 * 1024 * 1024;

/// Per-tenant FIFO deferral queue with live byte accounting for anti-OOM backpressure.
#[derive(Default)]
struct TenantDeferralQueue {
    queue: VecDeque<StagedTask>,
    queued_bytes: usize,
}

/// Result of a single WFQ/DRF scheduling pass.
#[derive(Debug)]
pub struct WfqScheduleOutcome {
    /// Tasks selected for immediate Kafka dispatch on this tick (Tier 0 + WFQ/DRF fair-share Tier 1/2).
    pub emit_now: Vec<StagedTask>,
    /// Number of newly deferred tasks held in per-tenant WFQ FIFO queues (or overflowed if capped).
    pub deferred_count: usize,
    /// Overflow tasks exceeding a tenant's hard anti-OOM byte cap (returned to caller for backpressure).
    pub overflow_tasks: Vec<StagedTask>,
}

/// Upstream WFQ + DRF shaper with bounded per-tenant FIFO deferral queues.
pub struct WfqDrfShaper {
    /// Maximum Tier-1/2 tasks emitted across all tenants in a single tick (`R_total_capacity`).
    tick_task_capacity: usize,
    /// Per-tenant hard cap per tick (preserves backwards-compatible single-tenant ceiling).
    max_per_tenant_per_tick: usize,
    /// Maximum payload bytes emitted across all tenants in a single tick for DRF accounting.
    tick_byte_capacity: usize,
    /// Anti-OOM byte cap per tenant deferral queue (`64 MB` default).
    max_deferral_bytes_per_tenant: usize,
    /// Configurable tenant weights `w_i` (default `1.0`).
    tenant_weights: Mutex<HashMap<String, f64>>,
    /// Per-tenant bounded FIFO deferral queues.
    deferral_queues: Mutex<HashMap<String, TenantDeferralQueue>>,
}

impl WfqDrfShaper {
    /// Constructs a WFQ + DRF shaper with total tick capacity and per-tenant caps.
    pub fn new(
        tick_task_capacity: usize,
        max_per_tenant_per_tick: usize,
        tick_byte_capacity: usize,
        max_deferral_bytes_per_tenant: usize,
    ) -> Self {
        Self {
            tick_task_capacity: tick_task_capacity.max(1),
            max_per_tenant_per_tick: max_per_tenant_per_tick.max(1),
            tick_byte_capacity: tick_byte_capacity.max(1024),
            max_deferral_bytes_per_tenant: max_deferral_bytes_per_tenant.max(1024),
            tenant_weights: Mutex::new(HashMap::new()),
            deferral_queues: Mutex::new(HashMap::new()),
        }
    }

    /// Configures WFQ/DRF weight `w_i` for `tenant_id` (clamped to `>= 0.1`).
    pub fn set_tenant_weight(&self, tenant_id: impl Into<String>, weight: f64) {
        self.tenant_weights
            .lock()
            .insert(tenant_id.into(), weight.max(0.1));
    }

    /// Returns the configured WFQ weight `w_i` for `tenant_id` (default `1.0`).
    pub fn tenant_weight(&self, tenant_id: &str) -> f64 {
        self.tenant_weights
            .lock()
            .get(tenant_id)
            .copied()
            .unwrap_or(1.0)
    }

    /// Returns `true` if `tenant_id`'s in-memory WFQ Deferral Queue has reached its `75%`
    /// anti-OOM high-watermark, signaling the Band 4 Frontier Loader to pause prefetches.
    pub fn is_tenant_backpressured(&self, tenant_id: &str) -> bool {
        self.deferral_queues
            .lock()
            .get(tenant_id)
            .map(|q| q.queued_bytes * 4 >= self.max_deferral_bytes_per_tenant * 3)
            .unwrap_or(false)
    }

    /// Returns the total number of tasks currently buffered across all per-tenant deferral queues.
    pub fn total_deferred_tasks(&self) -> usize {
        self.deferral_queues
            .lock()
            .values()
            .map(|q| q.queue.len())
            .sum()
    }

    /// Crash-Safe Watermark Holdback (Section 13.2):
    /// Returns the oldest `scheduled_epoch_ms` still buffered in `tenant_id`'s deferral queue
    /// for `virtual_shard_id`, so ScyllaDB `shard_progress` never advances past un-emitted work.
    pub fn oldest_deferred_epoch_ms(&self, tenant_id: &str, virtual_shard_id: u32) -> Option<i64> {
        self.deferral_queues.lock().get(tenant_id).and_then(|q| {
            q.queue
                .iter()
                .filter(|t| t.virtual_shard_id == virtual_shard_id)
                .map(|t| t.envelope.scheduled_epoch_ms)
                .min()
        })
    }

    /// Estimates the in-memory & network footprint (bytes) of a staged task for DRF & anti-OOM accounting.
    fn estimate_task_bytes(task: &StagedTask) -> usize {
        let payload_len = task
            .envelope
            .payload_descriptor
            .inline_payload
            .as_ref()
            .map(|p| p.len())
            .unwrap_or_else(|| {
                if task.envelope.payload_descriptor.claim_check_uri.is_some() {
                    4_096 // Offloaded >2KB Claim-Check reference weight
                } else {
                    0
                }
            });
        // Base struct + metadata overhead (256B) + payload size.
        256 + payload_len
    }

    /// Runs one WFQ + DRF scheduling pass across `incoming` due tasks and any previously
    /// buffered per-tenant deferral queues:
    /// 1. All `Tier0` tasks emit immediately (express lane).
    /// 2. `Tier1`/`Tier2` tasks are enqueued into per-tenant bounded FIFO queues.
    /// 3. Active tenants are scheduled in **weighted DRF order** (lowest `dominant_share / w_i`
    ///    first) up to `tick_task_capacity`, `tick_byte_capacity`, and `max_per_tenant_per_tick`.
    pub fn schedule_tick(&self, incoming: Vec<StagedTask>) -> WfqScheduleOutcome {
        let mut emit_now = Vec::new();
        let mut overflow_tasks = Vec::new();

        let mut queues = self.deferral_queues.lock();

        // Step 1: Fast-track all Priority Tier 0 tasks; enqueue Tier 1/2 into per-tenant FIFOs.
        for task in incoming {
            if task.envelope.priority_tier == PriorityTier::Tier0 {
                emit_now.push(task);
                continue;
            }
            let bytes = Self::estimate_task_bytes(&task);
            let tq = queues.entry(task.envelope.tenant_id.clone()).or_default();
            if tq.queued_bytes + bytes > self.max_deferral_bytes_per_tenant && !tq.queue.is_empty()
            {
                overflow_tasks.push(task);
            } else {
                tq.queued_bytes += bytes;
                tq.queue.push_back(task);
            }
        }

        // Step 2: Snapshot weights for all currently active (non-empty) tenants.
        let weights_map = self.tenant_weights.lock();
        let active_tenants: Vec<(String, f64)> = queues
            .iter()
            .filter(|(_, q)| !q.queue.is_empty())
            .map(|(tid, _)| (tid.clone(), weights_map.get(tid).copied().unwrap_or(1.0)))
            .collect();
        drop(weights_map);

        if active_tenants.is_empty() {
            return WfqScheduleOutcome {
                emit_now,
                deferred_count: overflow_tasks.len(),
                overflow_tasks,
            };
        }

        // Step 3: DRF + WFQ fair-share selection loop.
        // At each step, pick the eligible active tenant with the smallest weighted dominant share:
        //   dominant_share(i) = max(emitted_tasks_i / R_tasks, emitted_bytes_i / R_bytes) / w_i
        let mut emitted_tasks_per_tenant: HashMap<String, usize> = HashMap::new();
        let mut emitted_bytes_per_tenant: HashMap<String, usize> = HashMap::new();
        let mut total_emitted_tasks = 0usize;
        let mut total_emitted_bytes = 0usize;

        while total_emitted_tasks < self.tick_task_capacity
            && total_emitted_bytes < self.tick_byte_capacity
        {
            let mut best_tenant: Option<(&str, f64)> = None;

            for (tid, weight) in &active_tenants {
                let Some(tq) = queues.get(tid) else {
                    continue;
                };
                if tq.queue.is_empty() {
                    continue;
                }
                let t_tasks = emitted_tasks_per_tenant.get(tid).copied().unwrap_or(0);
                if t_tasks >= self.max_per_tenant_per_tick {
                    continue;
                }
                let t_bytes = emitted_bytes_per_tenant.get(tid).copied().unwrap_or(0);

                // Dominant resource share normalized by WFQ weight w_i.
                let task_share = t_tasks as f64 / self.tick_task_capacity as f64;
                let byte_share = t_bytes as f64 / self.tick_byte_capacity as f64;
                let weighted_dom_share = task_share.max(byte_share) / *weight;

                match best_tenant {
                    None => best_tenant = Some((tid.as_str(), weighted_dom_share)),
                    Some((_, best_score)) if weighted_dom_share < best_score => {
                        best_tenant = Some((tid.as_str(), weighted_dom_share));
                    }
                    _ => {}
                }
            }

            let Some((chosen_tid, _)) = best_tenant else {
                break;
            };

            let tq = queues.get_mut(chosen_tid).expect("active tenant queue exists");
            let task = tq.queue.pop_front().expect("non-empty active tenant queue");
            let bytes = Self::estimate_task_bytes(&task);
            tq.queued_bytes = tq.queued_bytes.saturating_sub(bytes);

            *emitted_tasks_per_tenant
                .entry(chosen_tid.to_string())
                .or_insert(0) += 1;
            *emitted_bytes_per_tenant
                .entry(chosen_tid.to_string())
                .or_insert(0) += bytes;
            total_emitted_tasks += 1;
            total_emitted_bytes += bytes;
            emit_now.push(task);
        }

        // Remove empty tenant queue entries to keep memory tidy over long lifetimes.
        queues.retain(|_, q| !q.queue.is_empty());
        let remaining_deferred: usize = queues.values().map(|q| q.queue.len()).sum();

        WfqScheduleOutcome {
            emit_now,
            deferred_count: remaining_deferred + overflow_tasks.len(),
            overflow_tasks,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{ExecutionTarget, InvocationType, PayloadDescriptor, RetryPolicy, TaskExecutionEnvelope};

    fn mk_task(tenant: &str, job_id: &str, tier: PriorityTier, sched_ms: i64, size_bytes: usize) -> StagedTask {
        StagedTask {
            virtual_shard_id: 12,
            is_recurring: false,
            envelope: TaskExecutionEnvelope {
                job_id: job_id.to_string(),
                tenant_id: tenant.to_string(),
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
                payload_descriptor: PayloadDescriptor {
                    inline_payload: Some(vec![b'x'; size_bytes]),
                    claim_check_uri: None,
                    content_type: "application/json".to_string(),
                },
                retry_policy: RetryPolicy::default(),
                traceparent: None,
                tracestate: None,
                parent_job_id: None,
                data_residency: Default::default(),
            },
        }
    }

    #[test]
    fn wfq_allocates_proportional_to_tenant_weights_and_holds_watermark() {
        let shaper = WfqDrfShaper::new(40, 100, DEFAULT_TICK_BYTE_CAPACITY, DEFAULT_MAX_DEFERRAL_BYTES_PER_TENANT);
        shaper.set_tenant_weight("gold", 3.0);
        shaper.set_tenant_weight("bronze", 1.0);

        let mut incoming = Vec::new();
        for i in 0..50 {
            incoming.push(mk_task("gold", &format!("g_{i}"), PriorityTier::Tier1, 10_000 + i, 512));
            incoming.push(mk_task("bronze", &format!("b_{i}"), PriorityTier::Tier1, 10_000 + i, 512));
        }

        // Tick 1: total capacity 40 -> gold (~30, 75%) vs bronze (~10, 25%)
        let out1 = shaper.schedule_tick(incoming);
        let gold_n = out1.emit_now.iter().filter(|t| t.envelope.tenant_id == "gold").count();
        let bronze_n = out1.emit_now.iter().filter(|t| t.envelope.tenant_id == "bronze").count();
        assert_eq!(out1.emit_now.len(), 40);
        assert_eq!(gold_n, 30);
        assert_eq!(bronze_n, 10);
        assert_eq!(shaper.total_deferred_tasks(), 60);

        // Watermark holdback pins bronze at its oldest deferred task (10_000 + 10 = 10_010)
        assert_eq!(shaper.oldest_deferred_epoch_ms("bronze", 12), Some(10_010));
        assert_eq!(shaper.oldest_deferred_epoch_ms("gold", 12), Some(10_030));

        // Subsequent ticks smoothly drain all remaining 60 tasks without re-entering the wheel.
        let out2 = shaper.schedule_tick(Vec::new());
        let out3 = shaper.schedule_tick(Vec::new());
        assert_eq!(out2.emit_now.len() + out3.emit_now.len(), 60);
        assert_eq!(shaper.total_deferred_tasks(), 0);
        assert_eq!(shaper.oldest_deferred_epoch_ms("bronze", 12), None);
    }

    #[test]
    fn drf_equalizes_dominant_resource_share_for_heavy_vs_light_payload_tenants() {
        // 20 tasks or 200KB per tick; equal weights (1.0 each).
        let shaper = WfqDrfShaper::new(20, 20, 200_000, DEFAULT_MAX_DEFERRAL_BYTES_PER_TENANT);

        let mut incoming = Vec::new();
        for i in 0..20 {
            // Heavy tenant: 50KB/task (dominant resource = bytes: 25% of byte cap per task!)
            incoming.push(mk_task("heavy", &format!("h_{i}"), PriorityTier::Tier2, 5_000 + i, 50_000));
            // Light tenant: 256B/task (dominant resource = tasks: 5% of task cap per task!)
            incoming.push(mk_task("light", &format!("l_{i}"), PriorityTier::Tier2, 5_000 + i, 256));
        }

        let out = shaper.schedule_tick(incoming);
        let heavy_n = out.emit_now.iter().filter(|t| t.envelope.tenant_id == "heavy").count();
        let light_n = out.emit_now.iter().filter(|t| t.envelope.tenant_id == "light").count();
        // DRF prevents heavy-payload tenant from monopolizing the tick: light tenant gets more tasks!
        assert!(light_n > heavy_n, "expected DRF to give light ({light_n}) > heavy ({heavy_n})");
        assert!(heavy_n >= 1);
    }

    #[test]
    fn tier0_bypasses_wfq_and_anti_oom_cap_signals_backpressure() {
        // 1 Tier-1/2 task per tick, 3,072B per-tenant deferral cap (75% high-watermark = 2,304B).
        let shaper = WfqDrfShaper::new(1, 1, 100_000, 3_072);
        let mut incoming = Vec::new();
        for i in 0..10 {
            incoming.push(mk_task("flood", &format!("f_{i}"), PriorityTier::Tier2, 1_000 + i, 512));
        }
        incoming.push(mk_task("vip", "t0_urgent", PriorityTier::Tier0, 1_000, 512));

        let out = shaper.schedule_tick(incoming);
        assert!(out.emit_now.iter().any(|t| t.envelope.job_id == "t0_urgent"));
        assert!(!out.overflow_tasks.is_empty());
        assert!(shaper.is_tenant_backpressured("flood"));
    }
}
