//! Lease-fenced task execution pipeline for `dispatch-worker`.
//!
//! Coordinates atomic Redis Lua pre-flight (cancellation, deduplication, lease + fencing
//! token acquisition), background CAS lease heartbeat renewal, claim-check payload resolution,
//! adapter execution, zombie-safe terminal finalization, retry deflection, and DLQ routing.

use crate::execution::adapters::{ExecutionAdapter, ExecutionOutcome};
use crate::execution::claim_check::PayloadResolver;
use crate::execution::lease_reaper::LeaseReaper;
use crate::isolation::circuit_breaker::TenantCircuitBreaker;
use crate::isolation::tenant_semaphore::ConcurrencyPermit;
use common_types::{
    compute_error_fingerprint, now_epoch_ms, DeferReason, JobLifecycleState, LifecycleEvent,
    PriorityTier, TaskExecutionEnvelope, HEADER_DEFER_COUNT, HEADER_DEFER_REASON,
    HEADER_DELIVER_AFTER_MS, HEADER_ERROR_FINGERPRINT,
};
use kafka_kit::producer::DispatchProducer;
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::job_scheduler_service_client::JobSchedulerServiceClient;
use proto_gen::{retry_to_proto, target_to_proto, tier_to_proto};
use redis_kit::{FinalizeOutcome, LeaseStore, PreflightOutcome};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::WorkerMetrics;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// Short retries (<= 10s) route through `.deferred`; longer retries (> 10s) call BatchSubmitJobs.
const SHORT_RETRY_THRESHOLD_MS: u64 = 10_000;
/// Lease TTL held in Redis; renewed periodically by the background CAS heartbeat task.
const LEASE_TTL_MS: u64 = 5_000;
/// Retention window for terminal idempotency keys (`COMPLETED` / `DEAD_LETTERED`) in Redis.
const TERMINAL_RETENTION_SECS: u64 = 86_400; // 24h default (configurable up to 7d)

/// Executes admitted tasks end-to-end with Redis fencing, heartbeats, retries, and DLQ routing.
#[derive(Clone)]
pub struct TaskExecutor {
    pub worker_id: String,
    pub availability_zone: String,
    pub tier: PriorityTier,
    pub lease_store: Arc<dyn LeaseStore>,
    pub producer: Arc<dyn DispatchProducer>,
    pub payload_resolver: PayloadResolver,
    pub adapter: Arc<dyn ExecutionAdapter>,
    pub circuit_breaker: TenantCircuitBreaker,
    pub metrics: Arc<WorkerMetrics>,
    pub ingress_resubmit_url: Option<String>,
    pub lease_reaper: Option<LeaseReaper>,
}

impl TaskExecutor {
    /// Constructs a new `TaskExecutor` wired to Redis fencing, Kafka producer, resolver, and adapters.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        worker_id: String,
        availability_zone: String,
        tier: PriorityTier,
        lease_store: Arc<dyn LeaseStore>,
        producer: Arc<dyn DispatchProducer>,
        payload_resolver: PayloadResolver,
        adapter: Arc<dyn ExecutionAdapter>,
        circuit_breaker: TenantCircuitBreaker,
        metrics: Arc<WorkerMetrics>,
        ingress_resubmit_url: Option<String>,
    ) -> Self {
        Self {
            worker_id,
            availability_zone,
            tier,
            lease_store,
            producer,
            payload_resolver,
            adapter,
            circuit_breaker,
            metrics,
            ingress_resubmit_url,
            lease_reaper: None,
        }
    }

    /// Attaches an active [`LeaseReaper`] to track acquired leases and recover silent expiries.
    pub fn with_lease_reaper(mut self, reaper: LeaseReaper) -> Self {
        self.lease_reaper = Some(reaper);
        self
    }

    /// Executes a single admitted task end-to-end (holding its `ConcurrencyPermit` until done).
    pub async fn execute_task(
        &self,
        mut env: TaskExecutionEnvelope,
        defer_count: u32,
        _permit: ConcurrencyPermit,
        shutdown_cancel: CancellationToken,
    ) {
        // Record end-to-end scheduling latency from scheduled_epoch_ms to worker pickup.
        let tier_slug = self.tier.as_slug();
        let e2e_ms = (now_epoch_ms() - env.scheduled_epoch_ms).max(0) as f64;
        self.metrics
            .dispatch_e2e_latency_ms
            .with_label_values(&[tier_slug, &self.availability_zone])
            .observe(e2e_ms);

        // 1. Atomic Redis pre-flight (cancelled? / terminal duplicate? / acquire lease + INCR fence)
        let preflight = match self
            .lease_store
            .preflight_and_acquire(
                &env.job_id,
                &env.tenant_id,
                &env.idempotency_key,
                &self.worker_id,
                LEASE_TTL_MS,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(e) => {
                warn!(job_id = %env.job_id, error = %e, "redis preflight error; deferring");
                self.deflect_to_deferred(&env, defer_count + 1, 500, DeferReason::LeaseContention)
                    .await;
                return;
            }
        };

        let fencing_token = match preflight {
            PreflightOutcome::SkipCancelled => {
                // Job was cancelled before execution: emit Cancelled lifecycle event and stop.
                self.metrics
                    .redis_preflight_outcome_total
                    .with_label_values(&[tier_slug, "cancelled"])
                    .inc();
                self.emit_lifecycle(&env, JobLifecycleState::Cancelled, 0, None, None)
                    .await;
                return;
            }
            PreflightOutcome::SkipDuplicate => {
                // Terminal idempotency key already present: drop duplicate delivery.
                self.metrics
                    .redis_preflight_outcome_total
                    .with_label_values(&[tier_slug, "duplicate"])
                    .inc();
                debug!(job_id = %env.job_id, "skipping already-terminal duplicate delivery");
                return;
            }
            PreflightOutcome::LeaseContention => {
                // Another worker holds the active lease: deflect to .deferred for retry.
                self.metrics
                    .redis_preflight_outcome_total
                    .with_label_values(&[tier_slug, "contention"])
                    .inc();
                self.metrics
                    .tenant_deflections_total
                    .with_label_values(&[tier_slug, &env.tenant_id, "lease_contention"])
                    .inc();
                self.deflect_to_deferred(&env, defer_count + 1, 500, DeferReason::LeaseContention)
                    .await;
                return;
            }
            PreflightOutcome::Acquired { fencing_token } => {
                // Lease acquired with monotonic fencing token; proceed to execution.
                self.metrics
                    .redis_preflight_outcome_total
                    .with_label_values(&[tier_slug, "acquired"])
                    .inc();
                fencing_token
            }
        };

        // 2. Register with LeaseReaper (if wired) and spawn 1.5s CAS heartbeat renewal task.
        // If the lease is lost (zombie), immediately cancel execution via the child token.
        if let Some(ref reaper) = self.lease_reaper {
            reaper.track(env.clone(), fencing_token, now_epoch_ms() + LEASE_TTL_MS as i64);
        }
        let exec_cancel = shutdown_cancel.child_token();
        let hb_cancel = exec_cancel.clone();
        let hb_done = CancellationToken::new();
        let hb_stop = hb_done.clone();
        let hb_store = self.lease_store.clone();
        let hb_reaper = self.lease_reaper.clone();
        let hb_tenant = env.tenant_id.clone();
        let hb_job = env.job_id.clone();
        let hb_worker = self.worker_id.clone();
        let hb_metrics = self.metrics.clone();
        // Clamp cadence to [200ms, 3000ms] so renewal always fires safely inside `LEASE_TTL_MS` (5s).
        let hb_cadence_ms = env.execution_target.heartbeat_cadence_ms.clamp(200, 3_000);

        let hb_handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(hb_cadence_ms));
            ticker.tick().await; // skip immediate tick (lease was just acquired)
            loop {
                tokio::select! {
                    _ = hb_stop.cancelled() => break,
                    _ = ticker.tick() => {
                        // Redis Lua CAS verifies `(worker_id, fencing_token)` still own the lease
                        // before extending TTL; a false result means another worker took over.
                        match hb_store.renew_lease_cas(&hb_tenant, &hb_job, &hb_worker, fencing_token, LEASE_TTL_MS).await {
                            Ok(true) => {
                                if let Some(ref reaper) = hb_reaper {
                                    reaper.renew(&hb_job, now_epoch_ms() + LEASE_TTL_MS as i64);
                                }
                            }
                            Ok(false) => {
                                warn!(job_id = %hb_job, token = fencing_token, "CAS heartbeat rejected — cancelling zombie execution");
                                hb_metrics.lease_fencing_rejections_total.with_label_values(&[tier_slug]).inc();
                                hb_cancel.cancel();
                                break;
                            }
                            Err(e) => {
                                // Keep retrying on transient Redis blips until lease actually expires or CAS fails.
                                warn!(job_id = %hb_job, error = %e, "heartbeat renewal transient error");
                            }
                        }
                    }
                }
            }
        });

        // 3. Resolve payload (<=2KB inline fast path or >2KB S3/MinIO Claim-Check + LRU)
        let payload = match self.payload_resolver.resolve(&env.payload_descriptor).await {
            Ok(p) => p,
            Err(e) => {
                // On claim-check resolution failure, stop heartbeats, untrack lease, and dead-letter.
                hb_done.cancel();
                let _ = hb_handle.await;
                if let Some(ref reaper) = self.lease_reaper {
                    reaper.untrack(&env.job_id);
                }
                let fp = compute_error_fingerprint("CLAIM_CHECK_ERROR", &e.to_string());
                self.route_to_dlq(&env, fencing_token, &fp, &e.to_string())
                    .await;
                return;
            }
        };

        // 4. Invoke pluggable execution adapter
        let outcome = self.adapter.execute(&env, payload, exec_cancel.clone()).await;

        // Stop background heartbeat task and untrack lease now that execution finished.
        hb_done.cancel();
        let _ = hb_handle.await;
        if let Some(ref reaper) = self.lease_reaper {
            reaper.untrack(&env.job_id);
        }

        // 5. Handle outcome + zombie-safe Redis finalization (zero ScyllaDB writes)
        match outcome {
            ExecutionOutcome::Success => {
                // Record success in circuit breaker and CAS-finalize COMPLETED state in Redis.
                self.circuit_breaker.record(&env.tenant_id, true);
                match self
                    .lease_store
                    .finalize_terminal_cas(
                        &env.job_id,
                        &env.tenant_id,
                        &env.idempotency_key,
                        &self.worker_id,
                        fencing_token,
                        "COMPLETED",
                        TERMINAL_RETENTION_SECS,
                    )
                    .await
                {
                    Ok(FinalizeOutcome::Committed) => {
                        self.emit_lifecycle(&env, JobLifecycleState::Completed, fencing_token, None, None)
                            .await;
                    }
                    Ok(FinalizeOutcome::FencingRejected) => {
                        self.metrics
                            .lease_fencing_rejections_total
                            .with_label_values(&[tier_slug])
                            .inc();
                        warn!(job_id = %env.job_id, token = fencing_token, "zombie finalization rejected by Redis fencing");
                    }
                    Err(e) => {
                        warn!(job_id = %env.job_id, error = %e, "failed to finalize COMPLETED in Redis");
                    }
                }
            }
            ExecutionOutcome::TransientError {
                reason,
                retry_after_ms,
            } => {
                // Feed transient failure into the per-tenant sliding-window circuit breaker.
                self.circuit_breaker.record(&env.tenant_id, false);

                if env.retry_count + 1 >= env.retry_policy.max_attempts {
                    // Exhausted max attempts: route directly to DLQ.
                    let fp = compute_error_fingerprint("MAX_RETRIES_EXCEEDED", &reason);
                    self.route_to_dlq(&env, fencing_token, &fp, &reason).await;
                } else {
                    // Explicitly release the Redis lease (CAS-checked) so the next retry attempt
                    // can acquire immediately without waiting for `LEASE_TTL_MS` to expire.
                    let _ = self
                        .lease_store
                        .release_lease_cas(&env.tenant_id, &env.job_id, &self.worker_id, fencing_token)
                        .await;
                    let backoff_ms = env
                        .retry_policy
                        .next_backoff_ms(env.retry_count, retry_after_ms);
                    env.retry_count += 1;
                    self.emit_lifecycle(
                        &env,
                        JobLifecycleState::Retrying,
                        fencing_token,
                        None,
                        Some(reason),
                    )
                    .await;

                    // Short retries stay inside Kafka via `.deferred` for low latency; longer
                    // backoffs (> 10s) are pushed back to Ingress/ScyllaDB so `.deferred` stays lean.
                    if backoff_ms <= SHORT_RETRY_THRESHOLD_MS || self.ingress_resubmit_url.is_none()
                    {
                        self.deflect_to_deferred(
                            &env,
                            defer_count + 1,
                            backoff_ms,
                            DeferReason::TransientRetry,
                        )
                        .await;
                    } else if let Some(ref url) = self.ingress_resubmit_url {
                        // Re-submit long backoffs (>10s) to `ingress-service` via pure `tonic` gRPC
                        // `BatchSubmitJobs`, falling back to `.deferred` if ingress is unreachable.
                        env.scheduled_epoch_ms = now_epoch_ms() + backoff_ms as i64;
                        if let Err(e) = self.resubmit_via_grpc(url, &env).await {
                            warn!(job_id = %env.job_id, error = %e, "gRPC BatchSubmitJobs retry failed; falling back to .deferred");
                            self.deflect_to_deferred(
                                &env,
                                defer_count + 1,
                                backoff_ms,
                                DeferReason::TransientRetry,
                            )
                            .await;
                        }
                    }
                }
            }
            ExecutionOutcome::NonRetryableError { category, reason } => {
                // Client/payload 4xx errors do not trip the tenant circuit breaker and go straight to DLQ.
                let fp = compute_error_fingerprint(&category, &reason);
                self.route_to_dlq(&env, fencing_token, &fp, &reason).await;
            }
        }
    }

    /// Resubmits a long-backoff retry (`> 10s`) to `ingress-service` over pure `tonic` gRPC
    /// (`scheduler.v1.JobSchedulerService/BatchSubmitJobs`) so `.deferred` stays lean.
    async fn resubmit_via_grpc(
        &self,
        ingress_url: &str,
        env: &TaskExecutionEnvelope,
    ) -> anyhow::Result<()> {
        let mut client =
            JobSchedulerServiceClient::connect(ingress_url.trim_end_matches('/').to_string())
                .await?;
        let item = pb::SubmitJobItem {
            idempotency_key: format!("{}:retry:{}", env.idempotency_key, env.retry_count),
            job_type: String::new(),
            scheduled_epoch_ms: env.scheduled_epoch_ms,
            deadline_epoch_ms: env.deadline_epoch_ms.unwrap_or(0),
            priority_tier: tier_to_proto(env.priority_tier),
            execution_target: Some(target_to_proto(&env.execution_target)),
            payload_descriptor: Some(pb::PayloadDescriptor {
                inline_payload: env
                    .payload_descriptor
                    .inline_payload
                    .clone()
                    .unwrap_or_default(),
                claim_check_uri: env
                    .payload_descriptor
                    .claim_check_uri
                    .clone()
                    .unwrap_or_default(),
                content_type: env.payload_descriptor.content_type.clone(),
            }),
            retry_policy: Some(retry_to_proto(&env.retry_policy)),
            is_recurring: env.parent_job_id.is_some(),
            parent_job_id: env
                .parent_job_id
                .clone()
                .unwrap_or_else(|| env.job_id.clone()),
        };
        client
            .batch_submit_jobs(pb::BatchSubmitJobsRequest {
                tenant_id: env.tenant_id.clone(),
                jobs: vec![item],
            })
            .await?;
        Ok(())
    }

    /// Deflects a task to the tier's `.deferred` Kafka topic with maturity timestamp and hop count headers.
    pub async fn deflect_to_deferred(
        &self,
        env: &TaskExecutionEnvelope,
        next_defer_count: u32,
        delay_ms: u64,
        reason: DeferReason,
    ) {
        // Stamp maturity timestamp, incremented hop counter, and deflection reason headers.
        let deliver_after = now_epoch_ms() + delay_ms as i64;
        let mut headers = HashMap::new();
        headers.insert(
            HEADER_DELIVER_AFTER_MS.to_string(),
            deliver_after.to_string(),
        );
        headers.insert(HEADER_DEFER_COUNT.to_string(), next_defer_count.to_string());
        headers.insert(
            HEADER_DEFER_REASON.to_string(),
            reason.as_str().to_string(),
        );
        // Serialize envelope and produce onto the tier's .deferred Kafka topic.
        if let Ok(bytes) = serde_json::to_vec(env) {
            if let Err(e) = self
                .producer
                .send(&self.tier.deferred_topic(), &env.job_id, &bytes, &headers)
                .await
            {
                warn!(job_id = %env.job_id, error = %e, "failed to produce to .deferred topic");
            }
        }
    }

    /// Finalizes the job as `DEAD_LETTERED` in Redis (fenced CAS), publishes to `jobs.dlq.<tier>`,
    /// and emits a terminal lifecycle event.
    pub async fn route_to_dlq(
        &self,
        env: &TaskExecutionEnvelope,
        fencing_token: u64,
        fingerprint: &str,
        error_msg: &str,
    ) {
        // CAS-finalize DEAD_LETTERED terminal state in Redis using the active fencing token.
        let _ = self
            .lease_store
            .finalize_terminal_cas(
                &env.job_id,
                &env.tenant_id,
                &env.idempotency_key,
                &self.worker_id,
                fencing_token,
                "DEAD_LETTERED",
                TERMINAL_RETENTION_SECS,
            )
            .await;

        // Attach error fingerprint header and publish envelope to the tier DLQ topic.
        let mut headers = HashMap::new();
        headers.insert(HEADER_ERROR_FINGERPRINT.to_string(), fingerprint.to_string());
        if let Ok(bytes) = serde_json::to_vec(env) {
            let _ = self
                .producer
                .send(&self.tier.dlq_topic(), &env.job_id, &bytes, &headers)
                .await;
        }
        // Increment DLQ counter metric and emit terminal DeadLettered lifecycle event.
        self.metrics
            .dlq_routed_total
            .with_label_values(&[self.tier.as_slug(), &env.tenant_id, fingerprint])
            .inc();
        self.emit_lifecycle(
            env,
            JobLifecycleState::DeadLettered,
            fencing_token,
            Some(fingerprint.to_string()),
            Some(error_msg.to_string()),
        )
        .await;
    }

    /// Publishes an asynchronous job state transition event to `jobs.events.lifecycle`
    /// (decoupling hot-path workers from ScyllaDB writes).
    pub async fn emit_lifecycle(
        &self,
        env: &TaskExecutionEnvelope,
        state: JobLifecycleState,
        fencing_token: u64,
        error_fingerprint: Option<String>,
        error_message: Option<String>,
    ) {
        // Build LifecycleEvent and publish asynchronously to jobs.events.lifecycle.
        let event = LifecycleEvent::new(
            env,
            state,
            &self.worker_id,
            fencing_token,
            &self.availability_zone,
            error_fingerprint,
            error_message,
        );
        if let Ok(bytes) = serde_json::to_vec(&event) {
            let _ = self
                .producer
                .send(
                    PriorityTier::lifecycle_topic(),
                    &env.job_id,
                    &bytes,
                    &HashMap::new(),
                )
                .await;
        }
    }
}
