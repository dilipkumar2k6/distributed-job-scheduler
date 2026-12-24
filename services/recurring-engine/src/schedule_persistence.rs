//! Durable persistence for recurring schedules in ScyllaDB
//! (`scheduler_strong.recurring_job_definitions`): boot hydration and schedule upserts.

use crate::recurring_engine::{RecurringEngine, RecurringSchedule};
use anyhow::Result;
use scylla_kit::RecurringDefinitionRow;

impl RecurringEngine {
    /// Hydrates all recurring schedules from durable ScyllaDB `scheduler_strong.recurring_job_definitions` on boot.
    pub async fn hydrate_from_store(&self) -> Result<usize> {
        // Skip hydration when running without a durable ScyllaDB store.
        let Some(store) = &self.store else {
            return Ok(0);
        };
        // Load all persisted recurring definitions and populate the in-memory `DashMap` cache.
        let rows = store.list_recurring_definitions().await?;
        let mut loaded = 0usize;
        for row in rows {
            if let Ok(sched) = serde_json::from_str::<RecurringSchedule>(&row.payload_json) {
                self.schedules.insert(sched.schedule_id.clone(), sched);
                loaded += 1;
            }
        }
        Ok(loaded)
    }

    /// Upserts the schedule definition into ScyllaDB `scheduler_strong.recurring_job_definitions`.
    pub(crate) async fn persist_schedule(&self, schedule: &RecurringSchedule) -> Result<()> {
        // Serialize and upsert the schedule JSON into ScyllaDB when durable storage is enabled.
        if let Some(store) = &self.store {
            let payload_json = serde_json::to_string(schedule)?;
            store
                .upsert_recurring_definition(RecurringDefinitionRow {
                    schedule_id: schedule.schedule_id.clone(),
                    tenant_id: schedule.tenant_id.clone(),
                    payload_json,
                    updated_at_ms: chrono::Utc::now().timestamp_millis(),
                })
                .await?;
        }
        Ok(())
    }
}
