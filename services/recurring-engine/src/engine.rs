//! Recurring & Cron Job Lifecycle Engine: baton-driven next-occurrence projection, overlap/misfire
//! enforcement, Phase 4 series cancellation, and self-healing stalled-schedule reconciliation.

use crate::cron::{deterministic_child_job_id, MisfirePolicy, OverlapPolicy, ScheduleSpec};
use anyhow::{anyhow, Result};
use common_types::{ExecutionTarget, PriorityTier, RetryPolicy};
use dashmap::DashMap;
use ingress_service::batch_submit_client::BatchSubmitClient;
use ingress_service::ingress_models::{SubmitJobItem, SubmitJobResult};
use scylla_kit::{RecurringDefinitionRow, ShardStore};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Lifecycle state of a recurring schedule series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ScheduleStatus {
    Active,
    Paused,
    Cancelled,
    Completed,
}

/// Persistent definition and runtime projection state for a recurring job series.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecurringSchedule {
    pub schedule_id: String,
    pub tenant_id: String,
    pub schedule_expr: String,
    pub priority_tier: PriorityTier,
    pub execution_target: ExecutionTarget,
    #[serde(default)]
    pub payload_bytes: Vec<u8>,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    #[serde(default)]
    pub overlap_policy: OverlapPolicy,
    #[serde(default)]
    pub misfire_policy: MisfirePolicy,
    #[serde(default)]
    pub max_runs: Option<u64>,
    #[serde(default)]
    pub end_epoch_ms: Option<i64>,
    pub runs_projected: u64,
    pub status: ScheduleStatus,
    pub last_projected_epoch_ms: Option<i64>,
    #[serde(default)]
    pub active_child_job_id: Option<String>,
}

/// Baton message consumed from Kafka `jobs.recurring.project` when a recurring child fires.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecurringBaton {
    pub schedule_id: String,
    pub fired_epoch_ms: i64,
}

/// Recurring & Cron Job Lifecycle Engine:
/// - Manages schedule definitions (`Active | Paused | Cancelled | Completed`)
/// - Consumes baton passes from `jobs.recurring.project`
/// - Projects deterministic `UUIDv5` child jobs via [`BatchSubmitClient`] (HTTP to
///   `/internal/v1/jobs/batchSubmit` in production; in-process `IngressService` in E2E tests)
pub struct RecurringEngine {
    schedules: DashMap<String, RecurringSchedule>,
    ingress: Arc<dyn BatchSubmitClient>,
    /// Optional durable store (`scheduler_strong.recurring_job_definitions`) so schedules survive pod restarts.
    store: Option<Arc<dyn ShardStore>>,
}

impl RecurringEngine {
    /// Creates a new `RecurringEngine` backed by the provided [`BatchSubmitClient`] for child projection.
    pub fn new(ingress: Arc<dyn BatchSubmitClient>) -> Self {
        Self {
            schedules: DashMap::new(),
            ingress,
            store: None,
        }
    }

    /// Attaches a durable `ShardStore` (`scheduler_strong.recurring_job_definitions`) for crash-safe persistence.
    pub fn with_store(mut self, store: Arc<dyn ShardStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// Hydrates all recurring schedules from durable ScyllaDB `scheduler_strong.recurring_job_definitions` on boot.
    pub async fn hydrate_from_store(&self) -> Result<usize> {
        let Some(store) = &self.store else {
            return Ok(0);
        };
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

    async fn persist_schedule(&self, schedule: &RecurringSchedule) -> Result<()> {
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

    /// Registers a recurring schedule and immediately projects its first occurrence.
    pub async fn create_schedule(
        &self,
        mut schedule: RecurringSchedule,
        now_ms: i64,
    ) -> Result<(RecurringSchedule, Vec<SubmitJobResult>)> {
        let spec = ScheduleSpec::parse(&schedule.schedule_expr)?;
        schedule.status = ScheduleStatus::Active;
        let first_ts = spec
            .next_after(now_ms)
            .ok_or_else(|| anyhow!("schedule {} has no future occurrences", schedule.schedule_id))?;

        let results = self.project_target(&mut schedule, vec![first_ts], now_ms).await?;
        self.schedules
            .insert(schedule.schedule_id.clone(), schedule.clone());
        self.persist_schedule(&schedule).await?;
        Ok((schedule, results))
    }

    /// Pauses an active schedule so subsequent batons project zero new child jobs until resumed.
    pub fn pause_schedule(&self, schedule_id: &str) -> Result<RecurringSchedule> {
        let mut s = self
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| anyhow!("unknown schedule_id {schedule_id}"))?;
        s.status = ScheduleStatus::Paused;
        Ok(s.clone())
    }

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
        if let Some(child_id) = active_child {
            let _ = self.ingress.cancel_job(&tenant_id, &child_id).await?;
        }
        Ok(updated)
    }

    /// Marks the currently active child job as completed (clears overlap guard for `Skip`/`Replace`).
    pub fn mark_child_completed(&self, schedule_id: &str, child_job_id: &str) {
        if let Some(mut s) = self.schedules.get_mut(schedule_id) {
            if s.active_child_job_id.as_deref() == Some(child_job_id) {
                s.active_child_job_id = None;
            }
        }
    }

    /// Section 5.7 Self-Healing Reconciliation Daemon: scans active schedules whose last projected
    /// occurrence is older than `now_ms` (e.g. lost baton pass) and idempotently re-projects them.
    pub async fn reconcile_stalled_schedules(&self, now_ms: i64) -> Result<usize> {
        let stalled: Vec<(String, i64)> = self
            .schedules
            .iter()
            .filter(|e| e.status == ScheduleStatus::Active)
            .filter_map(|e| {
                let last = e.last_projected_epoch_ms?;
                if last < now_ms {
                    Some((e.schedule_id.clone(), last))
                } else {
                    None
                }
            })
            .collect();

        let mut recovered = 0usize;
        for (schedule_id, last_ms) in stalled {
            let projected = self
                .handle_baton(
                    RecurringBaton {
                        schedule_id,
                        fired_epoch_ms: last_ms,
                    },
                    now_ms,
                )
                .await?;
            if projected.iter().any(|r| !r.deduplicated) {
                recovered += 1;
            }
        }
        Ok(recovered)
    }

    /// Returns a snapshot of all registered recurring schedules.
    pub fn list_schedules(&self) -> Vec<RecurringSchedule> {
        self.schedules.iter().map(|e| e.value().clone()).collect()
    }

    /// Processes a baton pass from `jobs.recurring.project`, projecting the next occurrence(s)
    /// idempotently via `UUIDv5(schedule_id, target_epoch_ms)`.
    pub async fn handle_baton(
        &self,
        baton: RecurringBaton,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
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

        let spec = ScheduleSpec::parse(&schedule.schedule_expr)?;
        let targets =
            spec.project_occurrences(baton.fired_epoch_ms, now_ms, schedule.misfire_policy);

        let valid_targets: Vec<i64> = targets
            .into_iter()
            .filter(|ts| schedule.end_epoch_ms.map(|end| *ts <= end).unwrap_or(true))
            .collect();

        if valid_targets.is_empty() {
            schedule.status = ScheduleStatus::Completed;
            self.schedules.insert(schedule.schedule_id.clone(), schedule);
            return Ok(Vec::new());
        }

        let results = self
            .project_target(&mut schedule, valid_targets, now_ms)
            .await?;
        self.schedules
            .insert(schedule.schedule_id.clone(), schedule);
        Ok(results)
    }

    // Converts target timestamps into deterministic UUIDv5 child jobs (`rec:<schedule_id>:<ts>`)
    // and submits them through IngressService so edge idempotency collapses duplicate projections.
    async fn project_target(
        &self,
        schedule: &mut RecurringSchedule,
        targets: Vec<i64>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        let mut items = Vec::with_capacity(targets.len());
        for target_ms in &targets {
            let child_id = deterministic_child_job_id(&schedule.schedule_id, *target_ms);
            items.push(SubmitJobItem {
                job_id: Some(child_id.clone()),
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

        let results = self.ingress.submit_batch(items, now_ms).await?;
        for res in &results {
            if !res.deduplicated {
                schedule.runs_projected += 1;
                schedule.active_child_job_id = Some(res.job_id.clone());
            }
        }
        if let Some(last) = targets.last() {
            schedule.last_projected_epoch_ms = Some(*last);
        }
        Ok(results)
    }
}
