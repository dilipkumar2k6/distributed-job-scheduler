//! Unified Control Plane service coordinating Ingress submission/cancellation, Recurring Engine
//! schedule management, decoupled read-path queries, DLQ safe replay, SLO burn-rate evaluation,
//! and Envoy Delta-xDS topology inspection.

use crate::clickhouse_store::ClickHouseAnalyticsStore;
use crate::slo::{evaluate_slo_burn_rate, SloEvaluation};
use crate::store::{AnalyticsSummary, DlqEntry, JobRecord, OpsDashboardStore};
use anyhow::{anyhow, Result};
use chrono::Utc;
use common_types::{JobLifecycleState, LifecycleEvent, PriorityTier, TaskExecutionEnvelope};
use ingress_service::ingress::{CancelJobResult, IngressService, SubmitJobItem, SubmitJobResult};
use kafka_kit::producer::DispatchProducer;
use recurring_engine::engine::{RecurringEngine, RecurringSchedule};
use scheduler_coordinator::xds_server::{XdsControlPlane, XdsSnapshot};
use std::collections::HashMap;
use std::sync::Arc;

/// Unified Operational Control Plane backend serving all 7 Dashboard modules:
/// 1. Submit Job
/// 2. Cancel Job (4-Phase Protocol)
/// 3. Job Explorer & Live Progress
/// 4. Analytics & Multi-Window SLO Burn Rate
/// 5. DLQ Triage & Replay
/// 6. Recurring Schedules Manager
/// 7. Cluster Health & xDS Shard Topology
pub struct OpsDashboardService {
    pub store: Arc<OpsDashboardStore>,
    pub clickhouse: Option<Arc<ClickHouseAnalyticsStore>>,
    pub ingress: Arc<IngressService>,
    pub recurring: Arc<RecurringEngine>,
    pub xds: XdsControlPlane,
    pub producer: Arc<dyn DispatchProducer>,
}

impl OpsDashboardService {
    /// Constructs a `OpsDashboardService` wired to the read-path store, ingress, recurring engine,
    /// xDS control plane, and Kafka dispatch producer.
    pub fn new(
        store: Arc<OpsDashboardStore>,
        ingress: Arc<IngressService>,
        recurring: Arc<RecurringEngine>,
        xds: XdsControlPlane,
        producer: Arc<dyn DispatchProducer>,
    ) -> Self {
        Self {
            store,
            clickhouse: None,
            ingress,
            recurring,
            xds,
            producer,
        }
    }

    /// Attaches a durable ClickHouse analytics & lifecycle store for production OLAP queries.
    pub fn with_clickhouse(mut self, ch: Arc<ClickHouseAnalyticsStore>) -> Self {
        self.clickhouse = Some(ch);
        self
    }

    /// Persists a `LifecycleEvent` to both the local cache and ClickHouse (when configured).
    pub async fn record_lifecycle_event(&self, ev: LifecycleEvent) {
        if let Some(ref ch) = self.clickhouse {
            if let Err(err) = ch.insert_lifecycle_event(&ev).await {
                tracing::warn!(job_id = %ev.job_id, error = %err, "ClickHouse lifecycle insert failed");
            }
        }
        self.store.ingest_lifecycle_event(ev);
    }

    /// Persists a `DlqEntry` to both the local cache and ClickHouse (when configured).
    pub async fn record_dlq_entry(&self, entry: DlqEntry) {
        if let Some(ref ch) = self.clickhouse {
            if let Err(err) = ch.upsert_dlq_entry(&entry).await {
                tracing::warn!(job_id = %entry.job_id, error = %err, "ClickHouse DLQ upsert failed");
            }
        }
        self.store.ingest_dlq_entry(entry);
    }

    /// Module 1: Submit Job(s) through Ingress 4-band routing and index initial SUBMITTED state.
    pub async fn submit_jobs(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        // Route and persist the job batch through `IngressService` 4-band horizon classification.
        let results = self.ingress.submit_batch(items.clone(), now_ms).await?;
        // Synchronously index non-deduplicated SUBMITTED events into the read-path store so the
        // dashboard immediately reflects newly submitted jobs without waiting for Kafka lag.
        for (item, res) in items.iter().zip(results.iter()) {
            if !res.deduplicated {
                let ev = LifecycleEvent {
                    event_id: format!("ev-sub-{}", res.job_id),
                    job_id: res.job_id.clone(),
                    tenant_id: item.tenant_id.clone(),
                    idempotency_key: item.idempotency_key.clone(),
                    priority_tier: res.assigned_tier,
                    state: JobLifecycleState::Submitted,
                    event_epoch_ms: now_ms,
                    worker_id: "ingress-service".to_string(),
                    fencing_token: 0,
                    attempt: 0,
                    error_fingerprint: None,
                    error_message: None,
                    availability_zone: "local".to_string(),
                };
                self.record_lifecycle_event(ev).await;
            }
        }
        Ok(results)
    }

    /// Module 2: Trigger 4-Phase Distributed Job Cancellation and index CANCELLED state.
    pub async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        // Execute the 4-Phase Distributed Cancellation protocol via `IngressService`.
        let res = self.ingress.cancel_job(tenant_id, job_id).await?;
        // Resolve the job's priority tier (defaulting to Tier1) and record a `Cancelled` event locally.
        let tier = self
            .store
            .get_job(job_id)
            .map(|j| j.priority_tier)
            .unwrap_or(PriorityTier::Tier1);
        let ev = LifecycleEvent {
            event_id: format!("ev-cancel-{job_id}"),
            job_id: job_id.to_string(),
            tenant_id: tenant_id.to_string(),
            idempotency_key: format!("cancel:{job_id}"),
            priority_tier: tier,
            state: JobLifecycleState::Cancelled,
            event_epoch_ms: Utc::now().timestamp_millis(),
            worker_id: "ingress-cancel".to_string(),
            fencing_token: 0,
            attempt: 0,
            error_fingerprint: None,
            error_message: None,
            availability_zone: "local".to_string(),
        };
        self.record_lifecycle_event(ev).await;
        Ok(res)
    }

    /// Module 3: Inspect Job & Live Lifecycle Timeline (in-memory read-path store only).
    pub fn get_job(&self, job_id: &str) -> Option<JobRecord> {
        self.store.get_job(job_id)
    }

    /// Module 3 (Section 14.2): Multi-Storage-Layer `GetJobStatus` precedence waterfall
    /// (`scheduler-idemp-redis` > `scheduler-edge-redis` > `ScyllaDB job_lookup` > `ClickHouse` / `OpsDashboardStore`).
    pub async fn get_job_status(
        &self,
        tenant_id: Option<&str>,
        job_id: &str,
    ) -> Option<crate::get_job_status::JobStatusView> {
        crate::get_job_status::resolve_job_status(
            tenant_id,
            job_id,
            &self.ingress.lease_store(),
            &self.ingress.edge_store(),
            &self.ingress.shard_store(),
            &self.store,
            self.clickhouse.as_ref(),
        )
        .await
    }

    /// Module 4: In-memory analytics snapshot (used by sync unit tests).
    pub fn analytics(&self) -> AnalyticsSummary {
        self.store.analytics_summary()
    }

    /// Module 4 (Production): Queries ClickHouse OLAP aggregations when configured, falling back
    /// to the in-memory `OpsDashboardStore` when `CLICKHOUSE_URL` is unset or transiently unreachable.
    pub async fn analytics_live(&self) -> AnalyticsSummary {
        if let Some(ref ch) = self.clickhouse {
            match ch.query_analytics_summary().await {
                Ok(summary) => return summary,
                Err(err) => {
                    tracing::warn!(error = %err, "ClickHouse analytics query failed; falling back to local store");
                }
            }
        }
        self.store.analytics_summary()
    }

    /// Evaluates configured dispatch SLOs against the in-memory snapshot (sync unit tests).
    pub fn evaluate_slos(&self) -> Vec<SloEvaluation> {
        Self::slos_from_summary(&self.store.analytics_summary())
    }

    /// Evaluates configured dispatch SLOs directly from ClickHouse OLAP aggregations when configured.
    pub async fn evaluate_slos_live(&self) -> Vec<SloEvaluation> {
        let s = self.analytics_live().await;
        Self::slos_from_summary(&s)
    }

    fn slos_from_summary(s: &AnalyticsSummary) -> Vec<SloEvaluation> {
        // Exclude in-flight/submitted/cancelled jobs from the availability denominator so only
        // terminal execution outcomes (completed vs. failed/dead-lettered) drive burn-rate alerts.
        let total = (s.completed + s.failed + s.dead_lettered) as u64;
        let bad = (s.failed + s.dead_lettered) as u64;
        vec![evaluate_slo_burn_rate(
            "dispatch_execution_success_slo",
            0.999,
            total,
            bad,
            "RUNBOOK-01-DISPATCH-FAILURES",
        )]
    }

    /// Module 5: Replay a single DLQ job through standard `BatchSubmitJobs` ingress (Section 9.7):
    /// resets `retry_count = 0`, rotates `idempotency_key` (avoiding `SkipDuplicate` on the
    /// terminal `DEAD_LETTERED` Redis key), preserves `parent_job_id` for replay lineage,
    /// submits into Band 1 for immediate execution, and emits a `JobLifecycleState::Replayed` audit event.
    pub async fn replay_dlq_job(&self, job_id: &str) -> Result<TaskExecutionEnvelope> {
        // Look up the dead-lettered envelope from the read-path DLQ index.
        let entry: DlqEntry = self
            .store
            .get_dlq_entry(job_id)
            .ok_or_else(|| anyhow!("DLQ entry not found for {job_id}"))?;

        let now_ms = Utc::now().timestamp_millis();
        let replay_idem = format!("{}:replay:{}", entry.envelope.idempotency_key, now_ms);
        let orig_payload = entry
            .envelope
            .payload_descriptor
            .inline_payload
            .clone()
            .unwrap_or_default();

        // Re-submit through `IngressService::submit_batch` (Band 1 immediate execution) so the
        // replayed job passes sovereignty fencing, gets a fresh `job_id` & rotated `idempotency_key`,
        // and is not dropped as a duplicate by `dispatch-worker`'s Redis pre-flight barrier.
        let results = self
            .ingress
            .submit_batch(
                vec![SubmitJobItem {
                    tenant_id: entry.envelope.tenant_id.clone(),
                    idempotency_key: replay_idem.clone(),
                    requested_tier: entry.envelope.priority_tier,
                    scheduled_epoch_ms: now_ms,
                    deadline_epoch_ms: entry.envelope.deadline_epoch_ms,
                    execution_target: entry.envelope.execution_target.clone(),
                    payload_bytes: orig_payload,
                    retry_policy: entry.envelope.retry_policy.clone(),
                    is_recurring: false,
                    parent_job_id: Some(entry.envelope.job_id.clone()),
                    data_residency: Some(entry.envelope.data_residency),
                }],
                now_ms,
            )
            .await?;

        let mut env = entry.envelope.clone();
        if let Some(res) = results.first() {
            env.job_id = res.job_id.clone();
        }
        env.idempotency_key = replay_idem;
        env.parent_job_id = Some(entry.job_id.clone());
        env.retry_count = 0;
        env.scheduled_epoch_ms = now_ms;

        // Emit a `Replayed` lifecycle audit event on the original dead-lettered `job_id`,
        // index it locally, and mark the DLQ entry as replayed.
        let ev = LifecycleEvent::new(
            &entry.envelope,
            JobLifecycleState::Replayed,
            "ops-dashboard-replay",
            0,
            "regional",
            None,
            Some(format!("replayed as {}", env.job_id)),
        );
        self.producer
            .send(
                PriorityTier::lifecycle_topic(),
                &entry.job_id,
                &serde_json::to_vec(&ev)?,
                &HashMap::new(),
            )
            .await?;
        self.record_lifecycle_event(ev).await;
        self.store.mark_dlq_replayed(job_id);
        if let Some(updated) = self.store.get_dlq_entry(job_id) {
            if let Some(ref ch) = self.clickhouse {
                let _ = ch.upsert_dlq_entry(&updated).await;
            }
        }
        Ok(env)
    }

    /// Module 5b: Bulk replay all un-replayed DLQ entries matching an `error_fingerprint`.
    pub async fn bulk_replay_by_fingerprint(&self, fingerprint: &str) -> Result<usize> {
        // Fetch all DLQ entries matching the error fingerprint and replay each un-replayed entry.
        let matches = self.store.list_dlq(Some(fingerprint));
        let mut count = 0usize;
        for entry in matches {
            if !entry.replayed {
                self.replay_dlq_job(&entry.job_id).await?;
                count += 1;
            }
        }
        Ok(count)
    }

    /// Module 6: Recurring Schedules listing.
    pub fn list_schedules(&self) -> Vec<RecurringSchedule> {
        self.recurring.list_schedules()
    }

    /// Module 7: Cluster Health & Live Envoy Delta-xDS Shard Topology.
    pub fn cluster_topology(&self) -> XdsSnapshot {
        self.xds.snapshot()
    }
}
