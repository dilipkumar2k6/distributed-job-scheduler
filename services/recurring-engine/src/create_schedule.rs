//! Registers a new recurring schedule, immediately projects its first deterministic
//! UUIDv5 child occurrence via `BatchSubmitClient`, caches it in memory, and persists
//! the schedule definition to ScyllaDB `recurring_job_definitions`.

use crate::schedule_spec::ScheduleSpec;
use crate::engine::{RecurringEngine, RecurringSchedule, ScheduleStatus};
use anyhow::{anyhow, Result};
use ingress_service::ingress_models::SubmitJobResult;

impl RecurringEngine {
    /// Registers a recurring schedule and immediately projects its first occurrence.
    pub async fn create_schedule(
        &self,
        mut schedule: RecurringSchedule,
        now_ms: i64,
    ) -> Result<(RecurringSchedule, Vec<SubmitJobResult>)> {
        // Parse the cron/interval expression, activate the schedule, and compute the first future tick.
        let spec = ScheduleSpec::parse(&schedule.schedule_expr)?;
        schedule.status = ScheduleStatus::Active;
        let first_ts = spec
            .next_after(now_ms)
            .ok_or_else(|| anyhow!("schedule {} has no future occurrences", schedule.schedule_id))?;

        // Project the initial deterministic UUIDv5 child job via `BatchSubmitClient`.
        let results = self
            .project_target(&mut schedule, vec![first_ts], now_ms)
            .await?;

        // Cache the active schedule in local RAM (`DashMap`) for fast baton lookups.
        self.schedules
            .insert(schedule.schedule_id.clone(), schedule.clone());

        // Persist the schedule definition durably to ScyllaDB `recurring_job_definitions`.
        self.persist_schedule(&schedule).await?;
        Ok((schedule, results))
    }
}
