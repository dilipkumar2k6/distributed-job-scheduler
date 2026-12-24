//! Resumes a previously paused recurring schedule back to `ACTIVE`.

use crate::engine::{RecurringEngine, RecurringSchedule, ScheduleStatus};
use anyhow::{anyhow, Result};

impl RecurringEngine {
    /// Resumes a previously paused schedule back to `Active`.
    pub fn resume_schedule(&self, schedule_id: &str) -> Result<RecurringSchedule> {
        let mut s = self
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| anyhow!("unknown schedule_id {schedule_id}"))?;
        if s.status == ScheduleStatus::Paused {
            s.status = ScheduleStatus::Active;
        }
        Ok(s.clone())
    }
}
