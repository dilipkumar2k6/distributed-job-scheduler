//! Deterministic UUIDv5 child-job projection for recurring schedules.
//!
//! Converts target occurrence timestamps into idempotent child `SubmitJobItem` batches
//! (`UUIDv5(schedule_id, target_epoch_ms)`) and submits them via `BatchSubmitClient`.

use crate::recurring_engine::{RecurringEngine, RecurringSchedule};
use anyhow::Result;
use ingress_service::ingress_models::{SubmitJobItem, SubmitJobResult};

impl RecurringEngine {
    /// Submits target timestamps as recurring child jobs (`idempotency_key = rec:<schedule_id>:<ts>`)
    /// through `BatchSubmitClient`. `ingress-service` deterministically derives the UUIDv5 `job_id`
    /// server-side from `(parent_job_id, scheduled_epoch_ms)` and deduplicates via Edge Redis.
    pub(crate) async fn project_target(
        &self,
        schedule: &mut RecurringSchedule,
        targets: Vec<i64>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        // Build recurring child job items; `ingress-service` derives deterministic UUIDv5 `job_id` server-side.
        let mut items = Vec::with_capacity(targets.len());
        for target_ms in &targets {
            items.push(SubmitJobItem {
                tenant_id: schedule.tenant_id.clone(),
                idempotency_key: format!("rec:{}:{}", schedule.schedule_id, target_ms),
                requested_tier: schedule.priority_tier,
                scheduled_epoch_ms: *target_ms,
                deadline_epoch_ms: None,
                execution_target: schedule.execution_target.clone(),
                payload_bytes: schedule.payload_bytes.clone(),
                retry_policy: schedule.retry_policy.clone(),
                is_recurring: true,
                parent_job_id: Some(schedule.schedule_id.clone()),
                data_residency: None,
            });
        }

        // Submit the batch through `BatchSubmitClient` so edge idempotency collapses duplicates.
        let results = self.ingress.submit_batch(items, now_ms).await?;

        // Advance run counters and active-child tracking only for newly admitted (non-deduped) jobs.
        for res in &results {
            if !res.deduplicated {
                schedule.runs_projected += 1;
                schedule.active_child_job_id = Some(res.job_id.clone());
            }
        }
        // Record the latest projected occurrence timestamp for stall reconciliation.
        if let Some(last) = targets.last() {
            schedule.last_projected_epoch_ms = Some(*last);
        }
        Ok(results)
    }
}
