//! Hot-path Kafka task dispatcher, WFQ tenant shaper, and 500ms LWT watermark checkpointer.
//!
//! Enforces active shard ownership before every dispatch, attaches `x-shard-fencing-token`
//! headers for downstream zombie rejection, emits async recurring projection batons, and
//! checkpoints per-tenant shard progress to ScyllaDB via Paxos LWT (`IF lease_fencing_token <= τ`).

use crate::shard_table::ShardTable;
use crate::wfq_drf::{
    WfqDrfShaper, DEFAULT_MAX_DEFERRAL_BYTES_PER_TENANT, DEFAULT_TICK_BYTE_CAPACITY,
};
use crate::wheel::StagedTask;
use anyhow::Result;
use chrono::Utc;
use common_types::{HEADER_SHARD_FENCING_TOKEN, RECURRING_PROJECT_TOPIC};
use kafka_kit::producer::DispatchProducer;
use parking_lot::Mutex;
use scylla_kit::{ShardProgressRecord, ShardStore};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::warn;

/// Outcome of a single dispatch tick across a batch of due tasks.
#[derive(Debug, Default, Clone)]
pub struct DispatchReport {
    pub dispatched_count: usize,
    pub deferred_by_wfq_count: usize,
    pub skipped_revoked_count: usize,
    pub recurring_batons_emitted: usize,
}

/// Dispatches due tasks from the timing wheel to Kafka (`jobs.dispatch.<tier>`) with:
/// - `x-shard-fencing-token: τ` header (fencing downstream against zombie schedulers)
/// - Upstream WFQ + DRF fair-share shaper with bounded per-tenant FIFO deferral queues
/// - Async recurring baton pass to `jobs.recurring.project`
/// - `500ms` ScyllaDB Paxos LWT watermark checkpointing with crash-safe deferral holdback
pub struct Dispatcher {
    shard_table: Arc<ShardTable>,
    store: Arc<dyn ShardStore>,
    producer: Arc<dyn DispatchProducer>,
    wfq_drf: Arc<WfqDrfShaper>,
    /// Tracks latest dispatched `(scheduled_epoch_ms, job_id, fencing_token)` per `(tenant_id, shard_id)`.
    pending_watermarks: Mutex<HashMap<(String, u32), (i64, String, u64)>>,
}

impl Dispatcher {
    /// Creates a dispatcher enforcing WFQ + DRF shaping (`max_per_tenant_per_tick` clamped >= 1).
    pub fn new(
        shard_table: Arc<ShardTable>,
        store: Arc<dyn ShardStore>,
        producer: Arc<dyn DispatchProducer>,
        max_per_tenant_per_tick: usize,
    ) -> Self {
        let per_tenant = max_per_tenant_per_tick.max(1);
        let total_cap = per_tenant.saturating_mul(4).max(per_tenant);
        Self {
            shard_table,
            store,
            producer,
            wfq_drf: Arc::new(WfqDrfShaper::new(
                total_cap,
                per_tenant,
                DEFAULT_TICK_BYTE_CAPACITY,
                DEFAULT_MAX_DEFERRAL_BYTES_PER_TENANT,
            )),
            pending_watermarks: Mutex::new(HashMap::new()),
        }
    }

    /// Configures WFQ/DRF weight `w_i` for a tenant (e.g. `gold = 3.0`, `bronze = 1.0`).
    pub fn set_tenant_weight(&self, tenant_id: impl Into<String>, weight: f64) {
        self.wfq_drf.set_tenant_weight(tenant_id, weight);
    }

    /// Exposes the underlying [`WfqDrfShaper`] for Loader backpressure checks and telemetry.
    pub fn wfq_drf(&self) -> &Arc<WfqDrfShaper> {
        &self.wfq_drf
    }

    /// Dispatches due + previously WFQ-deferred tasks in DRF/WFQ fair-share order.
    /// Excess tasks stay in bounded per-tenant FIFO deferral queues; only anti-OOM overflow
    /// tasks are returned to the caller for backpressure.
    pub async fn dispatch_batch(&self, tasks: Vec<StagedTask>) -> Result<(DispatchReport, Vec<StagedTask>)> {
        let mut report = DispatchReport::default();

        // Filter out tasks belonging to revoked shards before entering WFQ/DRF queues.
        let mut active_tasks = Vec::with_capacity(tasks.len());
        for task in tasks {
            if self.shard_table.active_token(task.virtual_shard_id).is_some() {
                active_tasks.push(task);
            } else {
                report.skipped_revoked_count += 1;
            }
        }

        // Run WFQ + DRF fair-share pass across incoming due tasks + buffered deferral queues.
        let outcome = self.wfq_drf.schedule_tick(active_tasks);
        report.deferred_by_wfq_count = outcome.deferred_count;

        for task in outcome.emit_now {
            let Some(fencing_token) = self.shard_table.active_token(task.virtual_shard_id) else {
                report.skipped_revoked_count += 1;
                continue;
            };
            self.dispatch_single(&task, fencing_token).await?;
            report.dispatched_count += 1;
            if task.is_recurring {
                report.recurring_batons_emitted += 1;
            }
        }

        Ok((report, outcome.overflow_tasks))
    }

    /// Publishes a single due task to its priority-tier Kafka topic, emits an async
    /// recurring baton if needed, and advances the in-memory pending watermark.
    pub async fn dispatch_single(&self, task: &StagedTask, fencing_token: u64) -> Result<()> {
        let topic = task.envelope.priority_tier.dispatch_topic();
        let payload = serde_json::to_vec(&task.envelope)?;
        let mut headers = HashMap::new();
        // Attach the shard's fencing token so downstream Workers/consumers can reject
        // late or partitioned deliveries from a deposed Scheduler Node.
        headers.insert(
            HEADER_SHARD_FENCING_TOKEN.to_string(),
            fencing_token.to_string(),
        );
        headers.insert(
            "x-virtual-shard-id".to_string(),
            task.virtual_shard_id.to_string(),
        );

        // Partition key = `tenant_id:job_id` so whale tenants spread evenly across all P worker pods
        // instead of bottlenecking on a single partition.
        let partition_key = format!("{}:{}", task.envelope.tenant_id, task.envelope.job_id);
        self.producer
            .send(&topic, &partition_key, &payload, &headers)
            .await?;

        // Async recurring baton pass -> jobs.recurring.project (never blocks hot dispatch)
        if task.is_recurring {
            let baton = json!({
                "job_id": task.envelope.job_id,
                "tenant_id": task.envelope.tenant_id,
                "virtual_shard_id": task.virtual_shard_id,
                "fired_epoch_ms": task.envelope.scheduled_epoch_ms,
                "fencing_token": fencing_token,
            });
            self.producer
                .send(
                    RECURRING_PROJECT_TOPIC,
                    &task.envelope.tenant_id,
                    &serde_json::to_vec(&baton)?,
                    &headers,
                )
                .await?;
        }

        // Advance in-memory pending watermark for next 500ms Paxos LWT checkpoint.
        // Batching checkpoints every 500ms amortizes Paxos LWT cost across thousands of
        // dispatches while bounding crash-recovery re-scan lag to <= 500ms.
        let mut wms = self.pending_watermarks.lock();
        let key = (task.envelope.tenant_id.clone(), task.virtual_shard_id);
        let should_update = match wms.get(&key) {
            Some((prev_ts, _, prev_tok)) => {
                task.envelope.scheduled_epoch_ms >= *prev_ts || fencing_token > *prev_tok
            }
            None => true,
        };
        if should_update {
            wms.insert(
                key,
                (
                    task.envelope.scheduled_epoch_ms,
                    task.envelope.job_id.clone(),
                    fencing_token,
                ),
            );
        }

        Ok(())
    }

    /// Commits pending `(tenant_id, virtual_shard_id)` watermarks to ScyllaDB `shard_progress`
    /// using Paxos LWT (`IF lease_fencing_token <= τ`).
    /// If any LWT is rejected (meaning a newer owner took over with `τ + 1`), immediately
    /// self-revokes that shard in `ShardTable`!
    pub async fn flush_watermarks(&self) -> Result<(usize, usize)> {
        // Drain the map under a brief lock so new dispatches can accumulate concurrently
        // while we issue async ScyllaDB Paxos LWT writes for this checkpoint window.
        let batch: Vec<((String, u32), (i64, String, u64))> = {
            let mut wms = self.pending_watermarks.lock();
            wms.drain().collect()
        };

        let mut committed = 0usize;
        let mut rejected = 0usize;
        let now_ms = Utc::now().timestamp_millis();

        // Commit each pending watermark via ScyllaDB Paxos LWT (`IF lease_fencing_token <= τ`),
        // clamping behind the oldest WFQ-deferred task (Section 13.2 crash-safe holdback).
        for ((tenant_id, shard_id), (epoch_ms, job_id, token)) in batch {
            let safe_epoch_ms = match self.wfq_drf.oldest_deferred_epoch_ms(&tenant_id, shard_id) {
                Some(oldest_deferred) => epoch_ms.min(oldest_deferred.saturating_sub(1)),
                None => epoch_ms,
            };
            let applied = self
                .store
                .checkpoint_watermark_lwt(ShardProgressRecord {
                    tenant_id: tenant_id.clone(),
                    virtual_shard_id: shard_id,
                    last_dispatched_epoch_ms: safe_epoch_ms,
                    last_dispatched_job_id: job_id,
                    lease_fencing_token: token,
                    updated_at_ms: now_ms,
                })
                .await?;

            if applied {
                committed += 1;
            } else {
                rejected += 1;
                warn!(
                    shard_id,
                    token,
                    tenant = %tenant_id,
                    "Paxos LWT watermark rejected (stale fencing token); self-revoking shard"
                );
                self.shard_table.revoke_shard(shard_id);
            }
        }

        Ok((committed, rejected))
    }
}
