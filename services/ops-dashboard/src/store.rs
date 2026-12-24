//! Decoupled read-path index for the Control Plane Dashboard and APIs.
//!
//! Materializes job timelines from Kafka `jobs.events.lifecycle` and dead-letter entries from
//! `jobs.dlq.<tier>` completely off the hot scheduling/dispatch path so dashboard queries and
//! analytics aggregations never contend with ScyllaDB writes or Scheduler Node timing wheels.

use common_types::{JobLifecycleState, LifecycleEvent, PriorityTier, TaskExecutionEnvelope};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Indexed job record built strictly from decoupled `jobs.events.lifecycle` events
/// (never touches Scheduler Node RAM or ScyllaDB's hot write path).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: String,
    pub tenant_id: String,
    pub priority_tier: PriorityTier,
    pub current_state: JobLifecycleState,
    pub last_updated_ms: i64,
    pub events: Vec<LifecycleEvent>,
}

/// Indexed DLQ entry consumed from `jobs.dlq.<tier>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqEntry {
    pub job_id: String,
    pub tenant_id: String,
    pub priority_tier: PriorityTier,
    pub error_fingerprint: String,
    pub error_message: String,
    pub envelope: TaskExecutionEnvelope,
    pub replayed: bool,
}

/// Aggregated job state counts, tier distribution, and un-replayed DLQ error-fingerprint breakdown.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AnalyticsSummary {
    pub total_jobs: usize,
    pub submitted: usize,
    pub completed: usize,
    pub failed: usize,
    pub dead_lettered: usize,
    pub cancelled: usize,
    pub replayed: usize,
    pub by_tier: HashMap<String, usize>,
    pub dlq_by_fingerprint: HashMap<String, usize>,
}

/// Decoupled read-path index (ClickHouse / Postgres abstraction) for the Control Plane Dashboard.
#[derive(Default)]
pub struct OpsDashboardStore {
    jobs: DashMap<String, JobRecord>,
    dlq: DashMap<String, DlqEntry>,
}

impl OpsDashboardStore {
    /// Creates an empty read-path index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a lifecycle event to the job's audit timeline and updates its latest observed state.
    pub fn ingest_lifecycle_event(&self, ev: LifecycleEvent) {
        // Upsert the job record in `DashMap`: append to existing audit history or insert on first sight.
        self.jobs
            .entry(ev.job_id.clone())
            .and_modify(|rec| {
                rec.current_state = ev.state;
                rec.last_updated_ms = ev.event_epoch_ms;
                rec.events.push(ev.clone());
            })
            .or_insert_with(|| JobRecord {
                job_id: ev.job_id.clone(),
                tenant_id: ev.tenant_id.clone(),
                priority_tier: ev.priority_tier,
                current_state: ev.state,
                last_updated_ms: ev.event_epoch_ms,
                events: vec![ev],
            });
    }

    /// Indexes a dead-lettered job envelope and its normalized error fingerprint for triage/replay.
    pub fn ingest_dlq_entry(&self, entry: DlqEntry) {
        self.dlq.insert(entry.job_id.clone(), entry);
    }

    /// Looks up a single job's current state and full lifecycle event history by `job_id`.
    pub fn get_job(&self, job_id: &str) -> Option<JobRecord> {
        self.jobs.get(job_id).map(|e| e.value().clone())
    }

    /// Filters indexed jobs by optional tenant, lifecycle state, and priority tier predicates.
    pub fn search_jobs(
        &self,
        tenant_id: Option<&str>,
        state: Option<JobLifecycleState>,
        tier: Option<PriorityTier>,
    ) -> Vec<JobRecord> {
        // Scan indexed jobs and apply optional tenant, lifecycle state, and priority tier predicates.
        self.jobs
            .iter()
            .filter(|e| tenant_id.map(|t| e.tenant_id == t).unwrap_or(true))
            .filter(|e| state.map(|s| e.current_state == s).unwrap_or(true))
            .filter(|e| tier.map(|t| e.priority_tier == t).unwrap_or(true))
            .map(|e| e.value().clone())
            .collect()
    }

    /// Lists indexed DLQ entries, optionally filtered to a specific `error_fingerprint` for bulk replay.
    pub fn list_dlq(&self, fingerprint: Option<&str>) -> Vec<DlqEntry> {
        // Scan indexed DLQ entries, optionally filtering to a single `error_fingerprint`.
        self.dlq
            .iter()
            .filter(|e| {
                fingerprint
                    .map(|fp| e.error_fingerprint == fp)
                    .unwrap_or(true)
            })
            .map(|e| e.value().clone())
            .collect()
    }

    /// Retrieves a single DLQ entry by `job_id`.
    pub fn get_dlq_entry(&self, job_id: &str) -> Option<DlqEntry> {
        self.dlq.get(job_id).map(|e| e.value().clone())
    }

    /// Marks a DLQ entry as replayed so it is excluded from active triage counts and duplicate bulk replays.
    pub fn mark_dlq_replayed(&self, job_id: &str) {
        if let Some(mut e) = self.dlq.get_mut(job_id) {
            e.replayed = true;
        }
    }

    /// Computes live operational analytics across all indexed jobs and un-replayed DLQ entries.
    pub fn analytics_summary(&self) -> AnalyticsSummary {
        // Aggregate per-tier and per-lifecycle-state job counts across the read-path index.
        let mut summary = AnalyticsSummary {
            total_jobs: self.jobs.len(),
            ..Default::default()
        };
        for entry in self.jobs.iter() {
            let rec = entry.value();
            *summary
                .by_tier
                .entry(rec.priority_tier.as_slug().to_string())
                .or_insert(0) += 1;
            match rec.current_state {
                JobLifecycleState::Submitted => summary.submitted += 1,
                JobLifecycleState::Completed => summary.completed += 1,
                JobLifecycleState::Failed => summary.failed += 1,
                JobLifecycleState::DeadLettered => summary.dead_lettered += 1,
                JobLifecycleState::Cancelled => summary.cancelled += 1,
                JobLifecycleState::Replayed => summary.replayed += 1,
                _ => {}
            }
        }
        // Tally remaining un-replayed DLQ entries by normalized error fingerprint for triage.
        for dlq in self.dlq.iter() {
            if !dlq.replayed {
                *summary
                    .dlq_by_fingerprint
                    .entry(dlq.error_fingerprint.clone())
                    .or_insert(0) += 1;
            }
        }
        summary
    }
}
