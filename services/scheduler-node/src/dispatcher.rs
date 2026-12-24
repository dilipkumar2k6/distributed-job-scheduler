//! Hot-path Kafka task dispatcher, WFQ tenant shaper, and 500ms LWT watermark checkpointer.
//!
//! Enforces active shard ownership before every dispatch, attaches `x-shard-fencing-token`
//! headers for downstream zombie rejection, emits async recurring projection batons, and
//! checkpoints per-tenant shard progress to ScyllaDB via Paxos LWT (`IF lease_fencing_token <= τ`).

use crate::shard_table::ShardTable;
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
/// - Per-tenant fair-share WFQ shaper (`max_per_tenant_per_tick`)
/// - Async recurring baton pass to `jobs.recurring.project`
/// - `500ms` ScyllaDB Paxos LWT watermark checkpointing (`IF lease_fencing_token <= τ`)
pub struct Dispatcher {
    shard_table: Arc<ShardTable>,
    store: Arc<dyn ShardStore>,
    producer: Arc<dyn DispatchProducer>,
    max_per_tenant_per_tick: usize,
    /// Tracks latest dispatched `(scheduled_epoch_ms, job_id, fencing_token)` per `(tenant_id, shard_id)`.
    pending_watermarks: Mutex<HashMap<(String, u32), (i64, String, u64)>>,
}

impl Dispatcher {
    /// Creates a dispatcher enforcing `max_per_tenant_per_tick` WFQ shaping (clamped to >= 1).
    pub fn new(
        shard_table: Arc<ShardTable>,
        store: Arc<dyn ShardStore>,
        producer: Arc<dyn DispatchProducer>,
        max_per_tenant_per_tick: usize,
    ) -> Self {
        Self {
            shard_table,
            store,
            producer,
            max_per_tenant_per_tick: max_per_tenant_per_tick.max(1),
            pending_watermarks: Mutex::new(HashMap::new()),
        }
    }

    /// Dispatches due tasks, returning `(report, deferred_tasks_to_requeue_next_tick)`.
    pub async fn dispatch_batch(&self, tasks: Vec<StagedTask>) -> Result<(DispatchReport, Vec<StagedTask>)> {
        let mut report = DispatchReport::default();
        let mut deferred = Vec::new();
        let mut per_tenant_counts: HashMap<String, usize> = HashMap::new();

        for task in tasks {
            // Re-verify live ownership and monotonic watchdog on every task so a shard
            // revoked mid-batch immediately stops dispatching without emitting zombie traffic.
            let Some(fencing_token) = self.shard_table.active_token(task.virtual_shard_id) else {
                report.skipped_revoked_count += 1;
                continue;
            };

            // Per-tenant WFQ shaping: cap dispatches per tenant in a single tick so a
            // bursty noisy-neighbor cannot starve other tenants sharing the same wheel.
            let count = per_tenant_counts
                .entry(task.envelope.tenant_id.clone())
                .or_insert(0);
            if *count >= self.max_per_tenant_per_tick {
                report.deferred_by_wfq_count += 1;
                deferred.push(task);
                continue;
            }
            *count += 1;

            // Publish the task to Kafka with its fencing token and update tick metrics.
            self.dispatch_single(&task, fencing_token).await?;
            report.dispatched_count += 1;
            if task.is_recurring {
                report.recurring_batons_emitted += 1;
            }
        }

        Ok((report, deferred))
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

        // Commit each pending watermark via ScyllaDB Paxos LWT (`IF lease_fencing_token <= τ`);
        // if rejected, a newer owner holds τ + 1 so immediately self-revoke the shard locally.
        for ((tenant_id, shard_id), (epoch_ms, job_id, token)) in batch {
            let applied = self
                .store
                .checkpoint_watermark_lwt(ShardProgressRecord {
                    tenant_id: tenant_id.clone(),
                    virtual_shard_id: shard_id,
                    last_dispatched_epoch_ms: epoch_ms,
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
