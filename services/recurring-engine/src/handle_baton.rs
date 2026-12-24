//! Baton-pass handler for `jobs.recurring.project`: enforces overlap/misfire policies,
//! `max_runs` / `end_epoch_ms` bounds, and projects the next deterministic UUIDv5 child job.

use crate::schedule_spec::{OverlapPolicy, ScheduleSpec};
use crate::engine::{RecurringBaton, RecurringEngine, ScheduleStatus};
use anyhow::{anyhow, Result};
use ingress_service::ingress_models::SubmitJobResult;

impl RecurringEngine {
    /// Marks the currently active child job as completed (clears overlap guard for `Skip`/`Replace`).
    pub fn mark_child_completed(&self, schedule_id: &str, child_job_id: &str) {
        if let Some(mut s) = self.schedules.get_mut(schedule_id) {
            if s.active_child_job_id.as_deref() == Some(child_job_id) {
                s.active_child_job_id = None;
            }
        }
    }

    /// Processes a baton pass from `jobs.recurring.project`, projecting the next occurrence(s)
    /// idempotently via `UUIDv5(schedule_id, target_epoch_ms)`.
    pub async fn handle_baton(
        &self,
        baton: RecurringBaton,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        // Clone schedule state out of `DashMap` before any `.await` points and ignore inactive schedules.
        let mut schedule = self
            .schedules
            .get(&baton.schedule_id)
            .ok_or_else(|| anyhow!("unknown schedule_id {}", baton.schedule_id))?
            .clone();

        if schedule.status != ScheduleStatus::Active {
            return Ok(Vec::new());
        }

        // Section 5.6 Overlap / Concurrency Policy enforcement when a prior child is still active:
        // - `Skip` drops this tick to avoid overlapping runs.
        // - `Replace` tears down the prior child via 4-Phase Cancel before scheduling the new tick.
        // - `Queue` permits concurrent projection without cancelling the prior child.
        if let Some(active_child) = schedule.active_child_job_id.clone() {
            match schedule.overlap_policy {
                OverlapPolicy::Skip => {
                    return Ok(Vec::new());
                }
                OverlapPolicy::Replace => {
                    let _ = self
                        .ingress
                        .cancel_job(&schedule.tenant_id, &active_child)
                        .await?;
                    schedule.active_child_job_id = None;
                }
                OverlapPolicy::Queue => {}
            }
        }

        // Enforce optional `max_runs` cap before projecting further ticks.
        if let Some(max) = schedule.max_runs {
            if schedule.runs_projected >= max {
                schedule.status = ScheduleStatus::Completed;
                self.schedules.insert(schedule.schedule_id.clone(), schedule);
                return Ok(Vec::new());
            }
        }

        // Parse the schedule expression and project the next occurrence(s) under the misfire policy.
        let spec = ScheduleSpec::parse(&schedule.schedule_expr)?;
        let targets =
            spec.project_occurrences(baton.fired_epoch_ms, now_ms, schedule.misfire_policy);

        // Enforce optional `end_epoch_ms` boundary and complete the schedule if no valid ticks remain.
        let valid_targets: Vec<i64> = targets
            .into_iter()
            .filter(|ts| schedule.end_epoch_ms.map(|end| *ts <= end).unwrap_or(true))
            .collect();

        if valid_targets.is_empty() {
            schedule.status = ScheduleStatus::Completed;
            self.schedules.insert(schedule.schedule_id.clone(), schedule);
            return Ok(Vec::new());
        }

        // Project valid child occurrences via `BatchSubmitClient` and persist updated state in `DashMap`.
        let results = self
            .project_target(&mut schedule, valid_targets, now_ms)
            .await?;
        self.schedules
            .insert(schedule.schedule_id.clone(), schedule);
        Ok(results)
    }
}
