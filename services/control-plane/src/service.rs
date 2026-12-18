use crate::slo::{evaluate_slo_burn_rate, SloEvaluation};
use crate::store::{AnalyticsSummary, ControlPlaneStore, DlqEntry, JobRecord};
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
pub struct ControlPlaneService {
    pub store: Arc<ControlPlaneStore>,
    pub ingress: Arc<IngressService>,
    pub recurring: Arc<RecurringEngine>,
    pub xds: XdsControlPlane,
    pub producer: Arc<dyn DispatchProducer>,
}

impl ControlPlaneService {
    pub fn new(
        store: Arc<ControlPlaneStore>,
        ingress: Arc<IngressService>,
        recurring: Arc<RecurringEngine>,
        xds: XdsControlPlane,
        producer: Arc<dyn DispatchProducer>,
    ) -> Self {
        Self {
            store,
            ingress,
            recurring,
            xds,
            producer,
        }
    }

    /// Module 1: Submit Job(s) through Ingress 4-band routing and index initial SUBMITTED state.
    pub async fn submit_jobs(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        let results = self.ingress.submit_batch(items.clone(), now_ms).await?;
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
                self.store.ingest_lifecycle_event(ev);
            }
        }
        Ok(results)
    }

    /// Module 2: Trigger 4-Phase Distributed Job Cancellation and index CANCELLED state.
    pub async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        let res = self.ingress.cancel_job(tenant_id, job_id).await?;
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
        self.store.ingest_lifecycle_event(ev);
        Ok(res)
    }

    /// Module 3: Inspect Job & Live Lifecycle Timeline.
    pub fn get_job(&self, job_id: &str) -> Option<JobRecord> {
        self.store.get_job(job_id)
    }

    /// Module 4: Analytics & SLO Burn-Rate Evaluation.
    pub fn analytics(&self) -> AnalyticsSummary {
        self.store.analytics_summary()
    }

    pub fn evaluate_slos(&self) -> Vec<SloEvaluation> {
        let s = self.store.analytics_summary();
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

    /// Module 5: Replay a single DLQ job back onto `jobs.dispatch.<tier>` with `retry_count = 0`
    /// and emit a `JobLifecycleState::Replayed` audit event.
    pub async fn replay_dlq_job(&self, job_id: &str) -> Result<TaskExecutionEnvelope> {
        let entry: DlqEntry = self
            .store
            .get_dlq_entry(job_id)
            .ok_or_else(|| anyhow!("DLQ entry not found for {job_id}"))?;

        let mut env = entry.envelope.clone();
        env.retry_count = 0;
        env.scheduled_epoch_ms = Utc::now().timestamp_millis();

        let payload = serde_json::to_vec(&env)?;
        self.producer
            .send(
                &env.priority_tier.dispatch_topic(),
                &env.tenant_id,
                &payload,
                &HashMap::new(),
            )
            .await?;

        let ev = LifecycleEvent::new(
            &env,
            JobLifecycleState::Replayed,
            "control-plane-replay",
            0,
            "regional",
            None,
            None,
        );
        self.producer
            .send(
                PriorityTier::lifecycle_topic(),
                &env.job_id,
                &serde_json::to_vec(&ev)?,
                &HashMap::new(),
            )
            .await?;
        self.store.ingest_lifecycle_event(ev);
        self.store.mark_dlq_replayed(job_id);
        Ok(env)
    }

    /// Module 5b: Bulk replay all un-replayed DLQ entries matching an `error_fingerprint`.
    pub async fn bulk_replay_by_fingerprint(&self, fingerprint: &str) -> Result<usize> {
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
