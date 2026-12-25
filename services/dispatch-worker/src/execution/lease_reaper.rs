//! Expired Worker Lease Reaper for `dispatch-worker` (Section 9.7).
//!
//! Tracks active Redis leases acquired by this worker and periodically scans for leases whose
//! `LeaseTTL` (5s) expired without terminal completion (e.g., hung adapter or stalled coroutine).
//! Before republishing, each candidate is verified against `LeaseStore::recovery_prefilter_status`
//! so completed, cancelled, or actively re-leased jobs are never double-dispatched.

use common_types::{
    compute_error_fingerprint, now_epoch_ms, JobLifecycleState, LifecycleEvent, PriorityTier,
    TaskExecutionEnvelope, HEADER_ERROR_FINGERPRINT,
};
use dashmap::DashMap;
use kafka_kit::producer::DispatchProducer;
use redis_kit::{LeaseStore, RecoveryPrefilterStatus};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::WorkerMetrics;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Tracked in-flight lease entry monitored by [`LeaseReaper`].
#[derive(Debug, Clone)]
struct TrackedLease {
    envelope: TaskExecutionEnvelope,
    fencing_token: u64,
    expires_at_ms: i64,
}

/// Summary returned by [`LeaseReaper::reap_expired`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReapReport {
    pub republished: usize,
    pub dead_lettered: usize,
    pub skipped_resolved: usize,
}

/// Monitors active worker leases and republishes expired, non-terminal jobs to Kafka (Section 9.7).
#[derive(Clone)]
pub struct LeaseReaper {
    tier: PriorityTier,
    worker_id: String,
    availability_zone: String,
    lease_store: Arc<dyn LeaseStore>,
    producer: Arc<dyn DispatchProducer>,
    metrics: Arc<WorkerMetrics>,
    active: Arc<DashMap<String, TrackedLease>>,
}

impl LeaseReaper {
    /// Creates a new `LeaseReaper` bound to the worker's Redis lease store and Kafka producer.
    pub fn new(
        tier: PriorityTier,
        worker_id: String,
        availability_zone: String,
        lease_store: Arc<dyn LeaseStore>,
        producer: Arc<dyn DispatchProducer>,
        metrics: Arc<WorkerMetrics>,
    ) -> Self {
        Self {
            tier,
            worker_id,
            availability_zone,
            lease_store,
            producer,
            metrics,
            active: Arc::new(DashMap::new()),
        }
    }

    /// Registers a newly acquired lease so the reaper can recover it if it expires silently.
    pub fn track(&self, envelope: TaskExecutionEnvelope, fencing_token: u64, expires_at_ms: i64) {
        self.active.insert(
            envelope.job_id.clone(),
            TrackedLease {
                envelope,
                fencing_token,
                expires_at_ms,
            },
        );
    }

    /// Extends the tracked expiration timestamp after a successful 1.5s CAS heartbeat renewal.
    pub fn renew(&self, job_id: &str, new_expires_at_ms: i64) {
        if let Some(mut entry) = self.active.get_mut(job_id) {
            entry.expires_at_ms = new_expires_at_ms;
        }
    }

    /// Removes a lease once execution finishes cleanly (completed, retried, or dead-lettered).
    pub fn untrack(&self, job_id: &str) {
        self.active.remove(job_id);
    }

    /// Scans tracked leases expired at or before `now_ms`, verifies Redis state, and either
    /// republishes to `jobs.dispatch.<tier>` or routes exhausted jobs to `jobs.dlq.<tier>`.
    pub async fn reap_expired(&self, now_ms: i64) -> ReapReport {
        let mut report = ReapReport::default();

        // Collect expired job IDs first so we never hold DashMap shard locks across `.await`.
        let expired_ids: Vec<String> = self
            .active
            .iter()
            .filter(|e| e.value().expires_at_ms <= now_ms)
            .map(|e| e.key().clone())
            .collect();

        for job_id in expired_ids {
            let Some((_, mut tracked)) = self.active.remove(&job_id) else {
                continue;
            };

            // Verify authoritative Redis state before republishing (prevents duplicate dispatch
            // if another worker already acquired the lease or finalized the job).
            let status = match self
                .lease_store
                .check_recovery_prefilter(
                    &tracked.envelope.job_id,
                    &tracked.envelope.tenant_id,
                    &tracked.envelope.idempotency_key,
                )
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    warn!(job_id = %job_id, error = %e, "lease reaper prefilter error; re-tracking");
                    self.active.insert(job_id, tracked);
                    continue;
                }
            };

            match status {
                RecoveryPrefilterStatus::Terminal
                | RecoveryPrefilterStatus::Cancelled
                | RecoveryPrefilterStatus::ActiveLease => {
                    report.skipped_resolved += 1;
                    continue;
                }
                RecoveryPrefilterStatus::Clear => {}
            }

            // Lease expired without terminal completion: either dead-letter or republish to Kafka.
            if tracked.envelope.retry_count + 1 >= tracked.envelope.retry_policy.max_attempts {
                let fp = compute_error_fingerprint("LEASE_EXPIRED_MAX_RETRIES", &tracked.envelope.tenant_id);
                let mut hdrs = HashMap::new();
                hdrs.insert(HEADER_ERROR_FINGERPRINT.to_string(), fp.clone());
                if let Ok(bytes) = serde_json::to_vec(&tracked.envelope) {
                    let _ = self
                        .producer
                        .send(&self.tier.dlq_topic(), &tracked.envelope.job_id, &bytes, &hdrs)
                        .await;
                }
                self.metrics
                    .dlq_routed_total
                    .with_label_values(&[self.tier.as_slug(), &tracked.envelope.tenant_id, &fp])
                    .inc();
                let ev = LifecycleEvent::new(
                    &tracked.envelope,
                    JobLifecycleState::DeadLettered,
                    &self.worker_id,
                    tracked.fencing_token,
                    &self.availability_zone,
                    Some(fp),
                    Some("worker lease expired and exhausted max_attempts".to_string()),
                );
                if let Ok(ev_bytes) = serde_json::to_vec(&ev) {
                    let _ = self
                        .producer
                        .send(
                            PriorityTier::lifecycle_topic(),
                            &tracked.envelope.job_id,
                            &ev_bytes,
                            &HashMap::new(),
                        )
                        .await;
                }
                report.dead_lettered += 1;
            } else {
                tracked.envelope.retry_count += 1;
                if let Ok(bytes) = serde_json::to_vec(&tracked.envelope) {
                    if let Err(e) = self
                        .producer
                        .send(
                            &self.tier.dispatch_topic(),
                            &tracked.envelope.job_id,
                            &bytes,
                            &HashMap::new(),
                        )
                        .await
                    {
                        warn!(job_id = %job_id, error = %e, "lease reaper republish failed");
                        self.active.insert(job_id, tracked);
                        continue;
                    }
                }
                report.republished += 1;
            }
        }

        report
    }

    /// Spawns a background 1-second ticker that continuously reaps expired leases until `shutdown`.
    pub fn spawn_loop(self, shutdown: CancellationToken) {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        info!("lease reaper shutting down cleanly");
                        break;
                    }
                    _ = ticker.tick() => {
                        let rep = self.reap_expired(now_epoch_ms()).await;
                        if rep.republished > 0 || rep.dead_lettered > 0 {
                            warn!(
                                republished = rep.republished,
                                dead_lettered = rep.dead_lettered,
                                "lease reaper recovered expired worker leases"
                            );
                        }
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{
        DataResidency, ExecutionTarget, InvocationType, PayloadDescriptor, RetryPolicy,
    };
    use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
    use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;

    fn mk_env(job_id: &str, retry_count: u32, max_attempts: u32) -> TaskExecutionEnvelope {
        TaskExecutionEnvelope {
            job_id: job_id.to_string(),
            tenant_id: "acme".to_string(),
            idempotency_key: format!("idem-{job_id}"),
            priority_tier: PriorityTier::Tier0,
            scheduled_epoch_ms: 1_700_000_000_000,
            deadline_epoch_ms: None,
            retry_count,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: "http://acme.internal/hook".to_string(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor::default(),
            retry_policy: RetryPolicy {
                max_attempts,
                ..RetryPolicy::default()
            },
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: DataResidency::Us,
        }
    }

    #[tokio::test]
    async fn reaps_expired_uncompleted_lease_and_skips_completed_or_active() {
        let lease_store = Arc::new(InMemoryTestLeaseStore::new());
        let producer = Arc::new(InMemoryTestDispatchProducer::new());
        let metrics = Arc::new(WorkerMetrics::new().unwrap());
        let reaper = LeaseReaper::new(
            PriorityTier::Tier0,
            "worker-1".to_string(),
            "us-central1-a".to_string(),
            lease_store.clone(),
            producer.clone(),
            metrics,
        );

        let now = 1_700_000_010_000_i64;
        // 1. Expired lease with no active Redis lock -> should be republished to jobs.dispatch.tier0.
        reaper.track(mk_env("job-expired", 0, 3), 1, now - 100);
        // 2. Expired lease that exhausted max_attempts -> should route to jobs.dlq.tier0.
        reaper.track(mk_env("job-exhausted", 2, 3), 2, now - 100);
        // 3. Expired locally, but cancelled in Redis -> should be skipped.
        lease_store
            .set_cancelled_tombstone("acme", "job-cancelled", 3600)
            .await
            .unwrap();
        reaper.track(mk_env("job-cancelled", 0, 3), 3, now - 100);

        let report = reaper.reap_expired(now).await;
        assert_eq!(report.republished, 1);
        assert_eq!(report.dead_lettered, 1);
        assert_eq!(report.skipped_resolved, 1);
        assert_eq!(producer.messages_for_topic("jobs.dispatch.tier0").len(), 1);
        assert_eq!(producer.messages_for_topic("jobs.dlq.tier0").len(), 1);
    }
}
