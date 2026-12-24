//! Core data models and struct definition for `RecurringEngine`.
//!
//! Individual responsibilities live in dedicated sibling modules:
//! - [`crate::schedule_persistence`] — ScyllaDB `recurring_job_definitions` hydration & upsert
//! - [`crate::project_occurrences`] — deterministic UUIDv5 child-job projection
//! - [`crate::create_schedule`] — schedule registration & first-occurrence projection
//! - [`crate::list_schedules`] — schedule listing
//! - [`crate::pause_schedule`] — pause transition
//! - [`crate::resume_schedule`] — resume transition
//! - [`crate::cancel_schedule`] — metadata & Phase 4 series cancellation
//! - [`crate::handle_baton`] — baton-pass projection & overlap/misfire enforcement
//! - [`crate::reconcile_stalled_schedules`] — 30s self-healing stall reconciler

use crate::schedule_spec::{MisfirePolicy, OverlapPolicy};
use common_types::{ExecutionTarget, PriorityTier, RetryPolicy};
use dashmap::DashMap;
use ingress_service::batch_submit_client::BatchSubmitClient;
use scylla_kit::ShardStore;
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
/// - Projects recurring child jobs via [`BatchSubmitClient`] (HTTP to
///   `/v1/jobs/batchSubmit` in production; in-process `IngressService` in E2E tests)
pub struct RecurringEngine {
    pub(crate) schedules: DashMap<String, RecurringSchedule>,
    pub(crate) ingress: Arc<dyn BatchSubmitClient>,
    /// Optional durable store (`scheduler_strong.recurring_job_definitions`) so schedules survive pod restarts.
    pub(crate) store: Option<Arc<dyn ShardStore>>,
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
}
