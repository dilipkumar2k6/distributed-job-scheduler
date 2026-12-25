//! End-to-end integration tests for [`TaskExecutor`] using in-memory fakes.
//!
//! Verifies the full worker execution state machine without external Kafka/Redis containers:
//! terminal idempotency deduplication, cancellation tombstones, transient retry deflection to
//! `.deferred`, max-attempt DLQ escalation, and immediate DLQ routing for non-retryable 4xx errors.

use async_trait::async_trait;
use bytes::Bytes;
use common_types::{
    now_epoch_ms, ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier, RetryPolicy,
    TaskExecutionEnvelope,
};
use config_kit::DynamicConfigStore;
use dispatch_worker::execution::adapters::{ExecutionAdapter, ExecutionOutcome};
use dispatch_worker::execution::claim_check::PayloadResolver;
use dispatch_worker::execution::task_executor::TaskExecutor;
use dispatch_worker::isolation::circuit_breaker::TenantCircuitBreaker;
use dispatch_worker::isolation::tenant_semaphore::TenantSemaphoreManager;
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::DispatchProducer;
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::LeaseStore;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use telemetry_kit::WorkerMetrics;
use tokio_util::sync::CancellationToken;

/// Deterministic mock [`ExecutionAdapter`] that counts invocations and returns a fixed outcome.
struct ScriptedAdapter {
    outcome: ExecutionOutcome,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl ExecutionAdapter for ScriptedAdapter {
    async fn execute(
        &self,
        _env: &TaskExecutionEnvelope,
        _payload: Bytes,
        _cancel: CancellationToken,
    ) -> ExecutionOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.outcome.clone()
    }
}

/// Constructs a baseline Tier-0 HTTP webhook [`TaskExecutionEnvelope`] for test scenarios.
fn make_envelope(job_id: &str, tenant: &str, retry_count: u32) -> TaskExecutionEnvelope {
    TaskExecutionEnvelope {
        job_id: job_id.to_string(),
        tenant_id: tenant.to_string(),
        idempotency_key: format!("idem-{job_id}"),
        priority_tier: PriorityTier::Tier0,
        scheduled_epoch_ms: now_epoch_ms(),
        deadline_epoch_ms: Some(now_epoch_ms() + 60_000),
        retry_count,
        execution_target: ExecutionTarget {
            invocation_type: InvocationType::HttpWebhook,
            target_endpoint: "http://mock-target/execute".to_string(),
            http_method: "POST".to_string(),
            grpc_service: None,
            grpc_method: None,
            auth_provider: None,
            timeout_ms: 5_000,
            heartbeat_cadence_ms: 1_500,
            event_schema: None,
        },
        payload_descriptor: PayloadDescriptor {
            inline_payload: Some(b"{\"ok\":true}".to_vec()),
            claim_check_uri: None,
            content_type: "application/json".to_string(),
        },
        retry_policy: RetryPolicy {
            max_attempts: 3,
            initial_backoff_ms: 500,
            max_backoff_ms: 5_000,
            backoff_multiplier: 2.0,
        },
        traceparent: None,
        tracestate: None,
        parent_job_id: None,
        data_residency: Default::default(),
    }
}

/// Wires a [`TaskExecutor`] with [`InMemoryTestLeaseStore`], [`InMemoryTestDispatchProducer`], and [`ScriptedAdapter`].
fn build_executor(
    lease_store: Arc<InMemoryTestLeaseStore>,
    producer: Arc<InMemoryTestDispatchProducer>,
    outcome: ExecutionOutcome,
) -> (TaskExecutor, TenantSemaphoreManager, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let adapter: Arc<dyn ExecutionAdapter> = Arc::new(ScriptedAdapter {
        outcome,
        calls: calls.clone(),
    });
    let cfg = DynamicConfigStore::new(100, 500);
    let sem = TenantSemaphoreManager::new(500, cfg);
    let cb = TenantCircuitBreaker::new();
    let metrics = Arc::new(WorkerMetrics::new().unwrap());
    let lease_dyn: Arc<dyn LeaseStore> = lease_store;
    let prod_dyn: Arc<dyn DispatchProducer> = producer;
    let exec = TaskExecutor::new(
        "worker-az1-01".into(),
        "us-central1-a".into(),
        PriorityTier::Tier0,
        lease_dyn,
        prod_dyn,
        PayloadResolver::new("http://minio:9000", 64),
        adapter,
        cb,
        metrics,
        None,
    );
    (exec, sem, calls)
}

#[tokio::test]
async fn e2e_success_commits_redis_terminal_and_deduplicates_redelivery() {
    let lease = Arc::new(InMemoryTestLeaseStore::new());
    let prod = Arc::new(InMemoryTestDispatchProducer::new());
    let (exec, sem, calls) = build_executor(lease.clone(), prod.clone(), ExecutionOutcome::Success);

    let env = make_envelope("job_ok_1", "payments", 0);
    let permit1 = sem.try_acquire("payments").unwrap();
    exec.execute_task(env.clone(), 0, permit1, CancellationToken::new())
        .await;

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        lease.terminal_value("payments", "job_ok_1").as_deref(),
        Some("COMPLETED:1")
    );
    assert_eq!(prod.messages_for_topic("jobs.events.lifecycle").len(), 1);

    // Duplicate Kafka redelivery -> skipped by Redis barrier (zero re-execution!)
    let permit2 = sem.try_acquire("payments").unwrap();
    exec.execute_task(env, 0, permit2, CancellationToken::new())
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn e2e_cancelled_tombstone_skips_execution() {
    let lease = Arc::new(InMemoryTestLeaseStore::new());
    lease.mark_cancelled("payments", "job_cancelled_1");
    let prod = Arc::new(InMemoryTestDispatchProducer::new());
    let (exec, sem, calls) = build_executor(lease, prod.clone(), ExecutionOutcome::Success);

    let permit = sem.try_acquire("payments").unwrap();
    exec.execute_task(
        make_envelope("job_cancelled_1", "payments", 0),
        0,
        permit,
        CancellationToken::new(),
    )
    .await;

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(prod.messages_for_topic("jobs.events.lifecycle").len(), 1);
}

#[tokio::test]
async fn e2e_transient_retries_to_deferred_then_max_retries_routes_to_dlq() {
    let lease = Arc::new(InMemoryTestLeaseStore::new());
    let prod = Arc::new(InMemoryTestDispatchProducer::new());
    let (exec, sem, _) = build_executor(
        lease.clone(),
        prod.clone(),
        ExecutionOutcome::TransientError {
            reason: "http status 503".into(),
            retry_after_ms: Some(1_000),
        },
    );

    // Attempt 1 (retry_count=0 < max 3) -> routes to .deferred
    let p1 = sem.try_acquire("payments").unwrap();
    exec.execute_task(
        make_envelope("job_retry_1", "payments", 0),
        0,
        p1,
        CancellationToken::new(),
    )
    .await;
    assert_eq!(prod.messages_for_topic("jobs.dispatch.tier0.deferred").len(), 1);
    assert_eq!(prod.messages_for_topic("jobs.dlq.tier0").len(), 0);

    // Final attempt (retry_count=2, next=3 >= max 3) -> routes to jobs.dlq.tier0
    let p2 = sem.try_acquire("payments").unwrap();
    exec.execute_task(
        make_envelope("job_retry_1", "payments", 2),
        1,
        p2,
        CancellationToken::new(),
    )
    .await;
    assert_eq!(prod.messages_for_topic("jobs.dlq.tier0").len(), 1);
    assert!(lease
        .terminal_value("payments", "job_retry_1")
        .unwrap()
        .starts_with("DEAD_LETTERED:"));
}

#[tokio::test]
async fn e2e_non_retryable_400_routes_immediately_to_dlq() {
    let lease = Arc::new(InMemoryTestLeaseStore::new());
    let prod = Arc::new(InMemoryTestDispatchProducer::new());
    let (exec, sem, _) = build_executor(
        lease,
        prod.clone(),
        ExecutionOutcome::NonRetryableError {
            category: "HTTP_400".into(),
            reason: "malformed payload".into(),
        },
    );

    let p = sem.try_acquire("payments").unwrap();
    exec.execute_task(
        make_envelope("job_bad_400", "payments", 0),
        0,
        p,
        CancellationToken::new(),
    )
    .await;
    assert_eq!(prod.messages_for_topic("jobs.dlq.tier0").len(), 1);
    assert_eq!(prod.messages_for_topic("jobs.dispatch.tier0.deferred").len(), 0);
}
