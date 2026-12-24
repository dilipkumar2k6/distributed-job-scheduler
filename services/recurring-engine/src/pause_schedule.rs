//! Pauses an active recurring schedule so subsequent batons project zero new child jobs.

use crate::engine::{RecurringEngine, RecurringSchedule, ScheduleStatus};
use anyhow::{anyhow, Result};

impl RecurringEngine {
    /// Pauses an active schedule so subsequent batons project zero new child jobs until resumed.
    pub fn pause_schedule(&self, schedule_id: &str) -> Result<RecurringSchedule> {
        let mut s = self
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| anyhow!("unknown schedule_id {schedule_id}"))?;
        s.status = ScheduleStatus::Paused;
        Ok(s.clone())
    }
}
