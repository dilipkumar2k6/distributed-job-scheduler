//! Recurring schedule cancellation (metadata-only and Phase 4 series cancellation
//! that also tears down any active/staged child job via the 4-Phase Cancel protocol).

use crate::engine::{RecurringEngine, RecurringSchedule, ScheduleStatus};
use anyhow::{anyhow, Result};

impl RecurringEngine {
    /// Marks a schedule `Cancelled` without cancelling any currently active child job.
    pub fn cancel_schedule(&self, schedule_id: &str) -> Result<RecurringSchedule> {
        let mut s = self
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| anyhow!("unknown schedule_id {schedule_id}"))?;
        s.status = ScheduleStatus::Cancelled;
        Ok(s.clone())
    }

    /// Phase 4 Cancellation: marks the recurring series `Cancelled` and cancels its currently
    /// active/staged child job via the 4-Phase Distributed Cancellation Protocol.
    pub async fn cancel_schedule_series(&self, schedule_id: &str) -> Result<RecurringSchedule> {
        // Release the DashMap shard write guard before awaiting the async ingress cancellation RPC
        // to avoid holding locks across `.await` points.
        let (tenant_id, active_child, updated) = {
            let mut s = self
                .schedules
                .get_mut(schedule_id)
                .ok_or_else(|| anyhow!("unknown schedule_id {schedule_id}"))?;
            s.status = ScheduleStatus::Cancelled;
            let child = s.active_child_job_id.take();
            (s.tenant_id.clone(), child, s.clone())
        };
        // Propagate 4-Phase Distributed Cancellation to the currently active child job, if any.
        if let Some(child_id) = active_child {
            let _ = self.ingress.cancel_job(&tenant_id, &child_id).await?;
        }
        Ok(updated)
    }
}
