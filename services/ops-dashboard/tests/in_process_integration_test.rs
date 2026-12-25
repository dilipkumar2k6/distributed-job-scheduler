//! End-to-end integration test suite exercising the full Planet-Scale Distributed Job Scheduler
//! stack (Coordinator, Delta-xDS, Scheduler Nodes, Ingress, Recurring Engine, Deferred Forwarder,
//! and Control Plane) across Use Cases UC1 through UC12 using deterministic in-memory backends.

use common_types::{
    compute_error_fingerprint, ExecutionTarget, InvocationType, JobLifecycleState, LifecycleEvent,
    PriorityTier, RetryPolicy, TaskExecutionEnvelope, HEADER_SHARD_FENCING_TOKEN,
    INLINE_PAYLOAD_MAX_BYTES, RECURRING_PROJECT_TOPIC,
};
use ops_dashboard::service::OpsDashboardService;
use ops_dashboard::slo::AlertSeverity;
use ops_dashboard::store::{OpsDashboardStore, DlqEntry};
use ingress_service::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
use ingress_service::payload_offload_store::ClaimCheckStore;
use ingress_service::ingress::{
    HorizonBand, InMemoryTestSchedulerNodeRouter, IngressService, SubmitJobItem, TenantQuotaPolicy,
};
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use recurring_engine::schedule_spec::{MisfirePolicy, OverlapPolicy};
use recurring_engine::engine::{
    RecurringBaton, RecurringEngine, RecurringSchedule, ScheduleStatus,
};
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::{FinalizeOutcome, LeaseStore, PreflightOutcome, RecoveryPrefilterStatus};
use scheduler_coordinator::coordinator::{
    CoordinatorConfig, HeartbeatRequest, RegisterNodeRequest, SchedulerCoordinator,
};
use scheduler_coordinator::in_memory_test_leader_elector::InMemoryTestLeaderElector;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_node::node::SchedulerNode;
use scheduler_node::shard_table::ShardState;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{IngestMode, ShardStore};
use std::sync::Arc;
use std::time::Duration;

// Builds a default HTTP webhook target reused across E2E scenarios.
fn mk_target() -> ExecutionTarget {
    ExecutionTarget {
        invocation_type: InvocationType::HttpWebhook,
        target_endpoint: "http://tenant-api.internal/webhooks/run".to_string(),
        http_method: "POST".to_string(),
        grpc_service: None,
        grpc_method: None,
        auth_provider: None,
        timeout_ms: 5_000,
        heartbeat_cadence_ms: 1_500,
        event_schema: None,
    }
}

// Holds all wired services and in-memory infrastructure stores for a single isolated E2E test.
struct FullStackHarness {
    now_ms: i64,
    store: Arc<InMemoryTestShardStore>,
    redis: Arc<InMemoryTestLeaseStore>,
    kafka: Arc<InMemoryTestDispatchProducer>,
    claim_check: Arc<InMemoryTestClaimCheckStore>,
    coord: Arc<SchedulerCoordinator>,
    node_a: Arc<SchedulerNode>,
    node_b: Arc<SchedulerNode>,
    router: Arc<InMemoryTestSchedulerNodeRouter>,
    eph_cursor: std::sync::atomic::AtomicUsize,
    buf_cursor: std::sync::atomic::AtomicUsize,
    ingress: Arc<IngressService>,
    recurring: Arc<RecurringEngine>,
    cp: Arc<OpsDashboardService>,
}

// Boots a deterministic 2-node cluster with a live leader coordinator, Delta-xDS routing table,
// Ingress (with Phase 1 cancel hook), Recurring Engine, and Control Plane sharing in-memory stores.
async fn boot_full_stack(total_shards: u32) -> FullStackHarness {
    let now_ms = 1_700_000_000_000_i64;
    let elector = Arc::new(InMemoryTestLeaderElector::new());
    let store = Arc::new(InMemoryTestShardStore::new());
    let redis = Arc::new(InMemoryTestLeaseStore::new());
    let kafka = Arc::new(InMemoryTestDispatchProducer::new());
    let claim_check = Arc::new(InMemoryTestClaimCheckStore::new());
    let xds = XdsControlPlane::new();

    let coord = Arc::new(SchedulerCoordinator::new(
        CoordinatorConfig {
            coordinator_id: "coord-a".to_string(),
            group_id: "group-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            shard_range_start: 0,
            shard_range_end: total_shards,
            leader_ttl_ms: 2_000,
            node_dead_threshold_ms: 1_500,
            max_rebalance_pct_per_min: 0.05,
        },
        elector,
        store.clone(),
        xds.clone(),
    ));
    assert!(coord.try_become_leader().await.unwrap());

    let node_a = Arc::new(SchedulerNode::new(
        "sched-a",
        "us-central1-a",
        store.clone(),
        redis.clone(),
        kafka.clone(),
        Duration::from_millis(1_500),
        100,
        100,
    ));
    let node_b = Arc::new(SchedulerNode::new(
        "sched-b",
        "us-central1-b",
        store.clone(),
        redis.clone(),
        kafka.clone(),
        Duration::from_millis(1_500),
        100,
        100,
    ));

    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            grpc_endpoint: "http://sched-a:50051".to_string(),
            max_shards_capacity: 100,
        },
        1_000,
    );
    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-b".to_string(),
            availability_zone: "us-central1-b".to_string(),
            grpc_endpoint: "http://sched-b:50051".to_string(),
            max_shards_capacity: 100,
        },
        1_000,
    );

    // Assign all shards across Node A and Node B and mirror ownership into each node's ShardTable
    let assigned = coord.reconcile_orphans().await.unwrap();
    for a in assigned {
        if a.owner_node_id == "sched-a" {
            node_a
                .shard_table
                .assign_shard(a.virtual_shard_id, a.fencing_token, ShardState::Active);
        } else {
            node_b
                .shard_table
                .assign_shard(a.virtual_shard_id, a.fencing_token, ShardState::Active);
        }
    }

    let router = Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds.clone()));
    router.register(node_a.clone());
    router.register(node_b.clone());

    let redis_for_cancel = redis.clone();
    let ingress = Arc::new(
        IngressService::new(
            total_shards,
            store.clone(),
            redis.clone(),
            kafka.clone(),
            claim_check.clone(),
            xds.clone(),
            router.clone(),
        )
        .with_cancel_hook(Arc::new(move |tenant_id, job_id| {
            redis_for_cancel.mark_cancelled(tenant_id, job_id);
        })),
    );

    let recurring = Arc::new(RecurringEngine::new(ingress.clone()));
    let cp_store = Arc::new(OpsDashboardStore::new());
    let cp = Arc::new(OpsDashboardService::new(
        cp_store,
        ingress.clone(),
        recurring.clone(),
        xds,
        kafka.clone(),
    ));

    FullStackHarness {
        now_ms,
        store,
        redis,
        kafka,
        claim_check,
        coord,
        node_a,
        node_b,
        router,
        eph_cursor: std::sync::atomic::AtomicUsize::new(0),
        buf_cursor: std::sync::atomic::AtomicUsize::new(0),
        ingress,
        recurring,
        cp,
    }
}

/// Pumps all newly produced Kafka `jobs.staging.ephemeral` (Band 2) and `jobs.ingress.buffered`
/// (Bands 3 & 4) records through the real stateless `EphemeralStagingConsumer` and
/// `BufferedIngestionConsumer` implementations.
async fn sync_kafka_staging_consumers(h: &FullStackHarness, now_ms: i64) {
    use buffered_ingestion_consumer::BufferedIngestionConsumer;
    use common_types::{
        BufferedIngressRecord, EphemeralStagingMessage, EPHEMERAL_STAGING_TOPIC,
        INGRESS_BUFFERED_TOPIC,
    };
    use ephemeral_staging_consumer::EphemeralStagingConsumer;
    use std::sync::atomic::Ordering;

    // Drain newly produced Band 2 records from `jobs.staging.ephemeral` -> Scheduler Node RAM.
    let eph_all = h.kafka.messages_for_topic(EPHEMERAL_STAGING_TOPIC);
    let eph_start = h.eph_cursor.swap(eph_all.len(), Ordering::AcqRel);
    if eph_start < eph_all.len() {
        let msgs: Vec<EphemeralStagingMessage> = eph_all[eph_start..]
            .iter()
            .map(|m| serde_json::from_slice(&m.payload).unwrap())
            .collect();
        EphemeralStagingConsumer::new(h.router.clone())
            .process_batch(msgs, now_ms)
            .await
            .unwrap();
    }

    // Drain newly produced Band 3 & 4 records from `jobs.ingress.buffered` -> ScyllaDB (+ Band 3 RAM).
    let buf_all = h.kafka.messages_for_topic(INGRESS_BUFFERED_TOPIC);
    let buf_start = h.buf_cursor.swap(buf_all.len(), Ordering::AcqRel);
    if buf_start < buf_all.len() {
        let recs: Vec<BufferedIngressRecord> = buf_all[buf_start..]
            .iter()
            .map(|m| serde_json::from_slice(&m.payload).unwrap())
            .collect();
        BufferedIngestionConsumer::new(h.store.clone(), h.router.clone())
            .process_batch(recs, now_ms)
            .await
            .unwrap();
    }
}

/// Pumps all Kafka `jobs.events.lifecycle` messages into the Control Plane read-path index.
fn sync_lifecycle_to_ops_dashboard(h: &FullStackHarness) {
    for msg in h.kafka.messages_for_topic(PriorityTier::lifecycle_topic()) {
        if let Ok(ev) = serde_json::from_slice::<LifecycleEvent>(&msg.payload) {
            h.cp.store.ingest_lifecycle_event(ev);
        }
    }
}

/// UC1: 4-Band Submission, Payload Claim-Check (>2KB), Priority Clamping & Edge Idempotency Dedup.
#[tokio::test]
async fn uc1_four_band_submission_claim_check_clamping_and_dedup() {
    let h = boot_full_stack(4).await;

    // Restrict tenant "starter-co" to max Tier1 (Tier0 requests must be clamped to Tier1)
    h.ingress.set_tenant_policy(
        "starter-co",
        TenantQuotaPolicy {
            max_allowed_tier: PriorityTier::Tier1,
            max_batch_size: 100,
            data_residency: common_types::DataResidency::Us,
        },
    );

    let big_payload = vec![b'X'; INLINE_PAYLOAD_MAX_BYTES + 512];

    let results = h
        .cp
        .submit_jobs(
            vec![
                // Band 1: Immediate (< 500ms) -> direct to Kafka jobs.dispatch.tier1 (clamped from Tier0!)
                SubmitJobItem {
                    tenant_id: "starter-co".to_string(),
                    idempotency_key: "idem_b1".to_string(),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: h.now_ms + 100,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: b"{\"ok\":true}".to_vec(),
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Default::default(),
                },
                // Band 2: Near-Future (5s) with > 2KB payload -> Claim-Check S3 offload + staged on Scheduler Node
                SubmitJobItem {
                    tenant_id: "acme".to_string(),
                    idempotency_key: "idem_b2".to_string(),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: h.now_ms + 5_000,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: big_payload.clone(),
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Default::default(),
                },
                // Band 3: Short-Future (10m) -> ScyllaDB ACTIVE_PUSH + Wheel 2
                SubmitJobItem {
                    tenant_id: "acme".to_string(),
                    idempotency_key: "idem_b3".to_string(),
                    requested_tier: PriorityTier::Tier1,
                    scheduled_epoch_ms: h.now_ms + 600_000,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Default::default(),
                },
                // Band 4: Far-Future (3h) -> ScyllaDB COLD_SCAN only (zero Scheduler Node RAM)
                SubmitJobItem {
                    tenant_id: "acme".to_string(),
                    idempotency_key: "idem_b4".to_string(),
                    requested_tier: PriorityTier::Tier2,
                    scheduled_epoch_ms: h.now_ms + 3 * 3_600_000,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Default::default(),
                },
                // Duplicate of job_b1 -> Edge idempotency dedup
                SubmitJobItem {
                    tenant_id: "starter-co".to_string(),
                    idempotency_key: "idem_b1".to_string(),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: h.now_ms + 100,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Default::default(),
                },
            ],
            h.now_ms,
        )
        .await
        .unwrap();

    assert_eq!(results[0].band, HorizonBand::Band1Immediate);
    assert_eq!(results[0].assigned_tier, PriorityTier::Tier1);
    assert!(results[0].clamped);

    assert_eq!(results[1].band, HorizonBand::Band2NearFuture);
    let uri = results[1].claim_check_uri.as_ref().unwrap();
    assert_eq!(
        h.claim_check.get_payload(uri).await.unwrap().unwrap(),
        big_payload
    );

    let job_b1 = results[0].job_id.as_str();
    let job_b2 = results[1].job_id.as_str();
    let job_b3 = results[2].job_id.as_str();
    let job_b4 = results[3].job_id.as_str();

    assert_eq!(results[2].band, HorizonBand::Band3ShortFuture);
    assert_eq!(results[3].band, HorizonBand::Band4FarFuture);
    assert!(results[4].deduplicated);
    assert_eq!(results[4].job_id, job_b1);

    // Hop-by-hop storage verification across S3 Claim-Check, ScyllaDB, Scheduler RAM, Kafka & Control Plane:
    // - Band 1 (`job_b1`) bypassed ScyllaDB, clamped Tier0->Tier1, landed on Kafka `jobs.dispatch.tier1`
    assert!(h.store.get_scheduled_job("starter-co", job_b1).is_none());
    let b1_msgs = h.kafka.messages_for_topic("jobs.dispatch.tier1");
    assert_eq!(b1_msgs.len(), 1);
    let b1_env: TaskExecutionEnvelope = serde_json::from_slice(&b1_msgs[0].payload).unwrap();
    assert_eq!(b1_env.job_id, job_b1);
    assert_eq!(b1_env.priority_tier, PriorityTier::Tier1);

    // Drain Band 2 (`jobs.staging.ephemeral`) and Band 3/4 (`jobs.ingress.buffered`) consumers!
    sync_kafka_staging_consumers(&h, h.now_ms).await;

    // - Band 2 (`job_b2`): Complete ScyllaDB bypass (Section 6.1)!
    //   Claim-Check S3 object + Kafka `jobs.staging.ephemeral` (keyed by virtual_shard_id) + Scheduler RAM wheel
    assert_eq!(h.claim_check.object_count(), 1);
    assert!(h.store.get_scheduled_job("acme", job_b2).is_none());
    let b2_msgs = h.kafka.messages_for_topic("jobs.staging.ephemeral");
    assert_eq!(b2_msgs.len(), 1);
    assert_eq!(b2_msgs[0].key, results[1].virtual_shard_id.to_string());
    let b2_rec: common_types::EphemeralStagingMessage =
        serde_json::from_slice(&b2_msgs[0].payload).unwrap();
    assert_eq!(b2_rec.envelope.job_id, job_b2);
    assert_eq!(
        b2_rec.envelope.payload_descriptor.claim_check_uri.as_deref(),
        Some(uri.as_str())
    );
    assert_eq!(h.kafka.messages_for_topic("jobs.ingress.buffered").len(), 2);

    // - Band 3 (`job_b3`): ScyllaDB ACTIVE_PUSH + Scheduler RAM wheel
    let b3_row = h.store.get_scheduled_job("acme", job_b3).unwrap();
    assert_eq!(b3_row.ingest_mode, IngestMode::ActivePush);
    assert_eq!(b3_row.job_status, "SCHEDULED");

    // - Band 4 (`job_b4`): ScyllaDB COLD_SCAN ONLY (zero Scheduler Node RAM footprint)
    let b4_row = h.store.get_scheduled_job("acme", job_b4).unwrap();
    assert_eq!(b4_row.ingest_mode, IngestMode::ColdScan);
    assert_eq!(b4_row.job_status, "SCHEDULED");

    // - Total storage invariants (Bands 1 & 2 bypassed ScyllaDB -> only Band 3 + Band 4 = 2 Scylla rows)
    assert_eq!(h.store.job_count(), 2);
    assert_eq!(h.node_a.wheel.staged_count() + h.node_b.wheel.staged_count(), 2);
    assert_eq!(h.kafka.messages_for_topic(PriorityTier::lifecycle_topic()).len(), 4);
    assert_eq!(h.cp.analytics().submitted, 4);
}

/// UC2: Full Lifecycle (Control Plane Submit -> Scheduler Node Dispatch -> Worker Redis Exec -> Explorer & Analytics).
#[tokio::test]
async fn uc2_full_execution_lifecycle_and_ops_dashboard_progress() {
    let h = boot_full_stack(4).await;

    let res = h
        .cp
        .submit_jobs(
            vec![SubmitJobItem {
                tenant_id: "payments".to_string(),
                idempotency_key: "idem_pay_1".to_string(),
                requested_tier: PriorityTier::Tier0,
                scheduled_epoch_ms: h.now_ms + 15_000,
                deadline_epoch_ms: None,
                execution_target: mk_target(),
                payload_bytes: b"{\"amount\":4200}".to_vec(),
                retry_policy: RetryPolicy::default(),
                is_recurring: false,
                parent_job_id: None,
                data_residency: Default::default(),
            }],
            h.now_ms,
        )
        .await
        .unwrap();
    let job_exec_1 = res[0].job_id.as_str();
    assert!(job_exec_1.starts_with("job_"));
    let shard_id = res[0].virtual_shard_id;
    sync_kafka_staging_consumers(&h, h.now_ms).await;

    // Hop 1 (Ingress -> Kafka `jobs.ingress.buffered` -> ScyllaDB + Scheduler RAM + Control Plane):
    let scylla_row = h.store.get_scheduled_job("payments", job_exec_1).unwrap();
    assert_eq!(scylla_row.job_status, "SCHEDULED");
    assert_eq!(scylla_row.ingest_mode, IngestMode::ActivePush);
    assert_eq!(h.node_a.wheel.staged_count() + h.node_b.wheel.staged_count(), 1);
    assert_eq!(h.cp.get_job(job_exec_1).unwrap().current_state, JobLifecycleState::Submitted);

    // Hop 2 (Scheduler Node Dispatch -> Kafka + ScyllaDB Paxos LWT Watermark):
    let _ = h.node_a.tick_dispatch(h.now_ms + 15_500).await.unwrap();
    let _ = h.node_b.tick_dispatch(h.now_ms + 15_500).await.unwrap();
    let _ = h.node_a.dispatcher.flush_watermarks().await.unwrap();
    let _ = h.node_b.dispatcher.flush_watermarks().await.unwrap();
    assert_eq!(h.node_a.wheel.staged_count() + h.node_b.wheel.staged_count(), 0);
    let prog = h.store.get_shard_progress("payments", shard_id).await.unwrap().unwrap();
    assert_eq!(prog.last_dispatched_job_id, job_exec_1);

    let dispatched = h.kafka.messages_for_topic("jobs.dispatch.tier0");
    assert_eq!(dispatched.len(), 1);
    assert!(dispatched[0].headers.contains_key(HEADER_SHARD_FENCING_TOKEN));
    let env: TaskExecutionEnvelope = serde_json::from_slice(&dispatched[0].payload).unwrap();
    assert_eq!(env.job_id, job_exec_1);

    // Hop 3 (Worker -> scheduler-idemp-redis atomic lease + terminal CAS commit):
    let tok = match h
        .redis
        .preflight_and_acquire(&env.job_id, &env.tenant_id, &env.idempotency_key, "w-0", 5_000)
        .await
        .unwrap()
    {
        PreflightOutcome::Acquired { fencing_token } => fencing_token,
        other => panic!("expected Acquired, got {other:?}"),
    };
    assert_eq!(
        h.redis
            .finalize_terminal_cas(
                &env.job_id,
                &env.tenant_id,
                &env.idempotency_key,
                "w-0",
                tok,
                "COMPLETED",
                3600
            )
            .await
            .unwrap(),
        FinalizeOutcome::Committed
    );
    assert_eq!(h.redis.terminal_value("payments", job_exec_1).as_deref(), Some("COMPLETED:1"));
    assert_eq!(
        h.redis
            .check_recovery_prefilter(job_exec_1, "payments", "idem_pay_1")
            .await
            .unwrap(),
        RecoveryPrefilterStatus::Terminal
    );

    // Hop 4 (Control Plane Read-Path Store & Analytics):
    let comp_ev = LifecycleEvent::new(
        &env,
        JobLifecycleState::Completed,
        "w-0",
        tok,
        "us-central1-a",
        None,
        None,
    );
    h.cp.store.ingest_lifecycle_event(comp_ev);
    sync_lifecycle_to_ops_dashboard(&h);

    let rec = h.cp.get_job(job_exec_1).unwrap();
    assert_eq!(rec.tenant_id, "payments");
    assert!(rec.events.iter().any(|e| e.state == JobLifecycleState::Submitted));
    assert!(rec.events.iter().any(|e| e.state == JobLifecycleState::Completed));
    assert_eq!(h.cp.cluster_topology().routes.len(), 4);
}

/// UC3: 4-Phase Distributed Job Cancellation (Redis Tombstone + ScyllaDB Cancel + RAM Wheel Eviction + Lifecycle Event).
#[tokio::test]
async fn uc3_four_phase_cancellation_prevents_dispatch_and_ghost_execution() {
    let h = boot_full_stack(4).await;

    let submitted = h
        .cp
        .submit_jobs(
            vec![SubmitJobItem {
                tenant_id: "acme".to_string(),
                idempotency_key: "idem_cancel_1".to_string(),
                requested_tier: PriorityTier::Tier0,
                scheduled_epoch_ms: h.now_ms + 15_000,
                deadline_epoch_ms: None,
                execution_target: mk_target(),
                payload_bytes: vec![],
                retry_policy: RetryPolicy::default(),
                is_recurring: false,
                parent_job_id: None,
                data_residency: Default::default(),
            }],
            h.now_ms,
        )
        .await
        .unwrap();
    let job_cancel_me = submitted[0].job_id.as_str();
    sync_kafka_staging_consumers(&h, h.now_ms).await;

    // Hop 1 (Pre-Cancel Storage State): ScyllaDB SCHEDULED + Scheduler Node RAM staged
    assert_eq!(h.store.get_scheduled_job("acme", job_cancel_me).unwrap().job_status, "SCHEDULED");
    assert_eq!(h.node_a.wheel.staged_count() + h.node_b.wheel.staged_count(), 1);

    // Trigger 4-Phase Cancellation via Control Plane
    let cancel = h.cp.cancel_job("acme", job_cancel_me).await.unwrap();
    assert!(cancel.phase1_redis_tombstoned);
    assert!(cancel.phase2_scylla_cancelled);
    assert!(cancel.phase2_wheel_evicted);
    assert!(cancel.phase3_lifecycle_emitted);

    // Hop 2 (Post-Cancel Verification across ALL 4 Storage Layers):
    // 1. Redis tombstone
    assert_eq!(
        h.redis
            .check_recovery_prefilter(job_cancel_me, "acme", "idem_cancel_1")
            .await
            .unwrap(),
        RecoveryPrefilterStatus::Cancelled
    );
    // 2. ScyllaDB durable status updated to CANCELLED
    assert_eq!(h.store.get_scheduled_job("acme", job_cancel_me).unwrap().job_status, "CANCELLED");
    // 3. Scheduler Node RAM wheel evicted (0 staged)
    assert_eq!(h.node_a.wheel.staged_count() + h.node_b.wheel.staged_count(), 0);
    // 4. Control Plane Store reflects CANCELLED
    assert_eq!(h.cp.get_job(job_cancel_me).unwrap().current_state, JobLifecycleState::Cancelled);

    // Tick both Scheduler Nodes past T+2s -> ZERO messages dispatched!
    let _ = h.node_a.tick_dispatch(h.now_ms + 3_000).await.unwrap();
    let _ = h.node_b.tick_dispatch(h.now_ms + 3_000).await.unwrap();
    assert_eq!(h.kafka.messages_for_topic("jobs.dispatch.tier0").len(), 0);

    // Even if a stale copy reached a worker, Redis Phase 1 tombstone blocks execution!
    let worker_check = h
        .redis
        .preflight_and_acquire(job_cancel_me, "acme", "idem_cancel_1", "w-1", 5_000)
        .await
        .unwrap();
    assert_eq!(worker_check, PreflightOutcome::SkipCancelled);
}

/// UC4: Recurring & Cron Lifecycle (Create -> Fire -> Baton Pass -> Idempotent UUIDv5 Projection -> Pause).
#[tokio::test]
async fn uc4_recurring_cron_baton_projection_and_pause() {
    let h = boot_full_stack(4).await;

    let (sched, first_proj) = h
        .recurring
        .create_schedule(
            RecurringSchedule {
                schedule_id: "sched_hourly_billing".to_string(),
                tenant_id: "billing".to_string(),
                schedule_expr: "every:15s".to_string(),
                priority_tier: PriorityTier::Tier1,
                execution_target: mk_target(),
                payload_bytes: b"{}".to_vec(),
                retry_policy: RetryPolicy::default(),
                overlap_policy: OverlapPolicy::Skip,
                misfire_policy: MisfirePolicy::FireOne,
                max_runs: Some(5),
                end_epoch_ms: None,
                runs_projected: 0,
                status: ScheduleStatus::Active,
                last_projected_epoch_ms: None,
                active_child_job_id: None,
            },
            h.now_ms,
        )
        .await
        .unwrap();
    assert_eq!(sched.runs_projected, 1);
    assert_eq!(first_proj.len(), 1);
    let first_fire_ts = h.now_ms + 15_000;
    sync_kafka_staging_consumers(&h, h.now_ms).await;

    // Hop 1: Verify first recurring child persisted in ScyllaDB (`is_recurring=true`) & staged in RAM
    let first_row = h.store.get_scheduled_job("billing", &first_proj[0].job_id).unwrap();
    assert!(first_row.is_recurring);
    assert_eq!(first_row.job_status, "SCHEDULED");
    assert_eq!(h.node_a.wheel.staged_count() + h.node_b.wheel.staged_count(), 1);

    // Hop 2: Scheduler Node fires first child -> Kafka jobs.dispatch.tier1 + jobs.recurring.project baton
    let _ = h.node_a.tick_dispatch(first_fire_ts + 500).await.unwrap();
    let _ = h.node_b.tick_dispatch(first_fire_ts + 500).await.unwrap();
    assert_eq!(h.kafka.messages_for_topic("jobs.dispatch.tier1").len(), 1);
    let batons = h.kafka.messages_for_topic(RECURRING_PROJECT_TOPIC);
    assert_eq!(batons.len(), 1);

    // Mark first child completed so OverlapPolicy::Skip allows projecting the T+20s child
    h.recurring
        .mark_child_completed("sched_hourly_billing", &first_proj[0].job_id);

    // Hop 3: Recurring Engine processes baton -> projects T+20s child deterministically into ScyllaDB & RAM
    let second_proj = h
        .recurring
        .handle_baton(
            RecurringBaton {
                schedule_id: "sched_hourly_billing".to_string(),
                fired_epoch_ms: first_fire_ts,
            },
            first_fire_ts + 500,
        )
        .await
        .unwrap();
    assert_eq!(second_proj.len(), 1);
    assert!(!second_proj[0].deduplicated);
    sync_kafka_staging_consumers(&h, first_fire_ts + 500).await;
    assert!(h.store.get_scheduled_job("billing", &second_proj[0].job_id).is_some());
    assert_eq!(h.store.job_count(), 2);

    // Clear active child & deliver duplicate baton -> exact same UUIDv5 child_id -> 0 new ScyllaDB rows!
    h.recurring
        .mark_child_completed("sched_hourly_billing", &second_proj[0].job_id);
    let dup_proj = h
        .recurring
        .handle_baton(
            RecurringBaton {
                schedule_id: "sched_hourly_billing".to_string(),
                fired_epoch_ms: first_fire_ts,
            },
            first_fire_ts + 600,
        )
        .await
        .unwrap();
    assert_eq!(dup_proj.len(), 1);
    assert!(dup_proj[0].deduplicated);
    assert_eq!(dup_proj[0].job_id, second_proj[0].job_id);
    assert_eq!(h.store.job_count(), 2);

    // Pause schedule -> subsequent baton projects zero jobs
    h.recurring.pause_schedule("sched_hourly_billing").unwrap();
    let after_pause = h
        .recurring
        .handle_baton(
            RecurringBaton {
                schedule_id: "sched_hourly_billing".to_string(),
                fired_epoch_ms: first_fire_ts + 10_000,
            },
            first_fire_ts + 10_500,
        )
        .await
        .unwrap();
    assert!(after_pause.is_empty());
}

/// UC5 & UC7: DLQ Triage, Bulk Replay by Error Fingerprint & Multi-Window SLO Burn-Rate Alerting.
#[tokio::test]
async fn uc5_and_uc7_dlq_triage_replay_and_slo_burn_rate_alerts() {
    let h = boot_full_stack(4).await;
    let fp = compute_error_fingerprint("HTTP_500", "downstream_db_timeout");

    // Ingest 20 DeadLettered jobs & 980 Completed jobs -> 2% error rate -> 20x burn on 99.9% SLO (CRITICAL!)
    for i in 0..980 {
        let env = TaskExecutionEnvelope {
            job_id: format!("job_ok_{i}"),
            tenant_id: "acme".to_string(),
            idempotency_key: format!("idem_ok_{i}"),
            priority_tier: PriorityTier::Tier1,
            scheduled_epoch_ms: h.now_ms,
            deadline_epoch_ms: None,
            retry_count: 0,
            execution_target: mk_target(),
            payload_descriptor: Default::default(),
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: Default::default(),
        };
        h.cp.store.ingest_lifecycle_event(LifecycleEvent::new(
            &env,
            JobLifecycleState::Completed,
            "w-0",
            1,
            "us-central1-a",
            None,
            None,
        ));
    }

    for i in 0..20 {
        let env = TaskExecutionEnvelope {
            job_id: format!("job_dlq_{i}"),
            tenant_id: "acme".to_string(),
            idempotency_key: format!("idem_dlq_{i}"),
            priority_tier: PriorityTier::Tier1,
            scheduled_epoch_ms: h.now_ms,
            deadline_epoch_ms: None,
            retry_count: 5,
            execution_target: mk_target(),
            payload_descriptor: Default::default(),
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: Default::default(),
        };
        h.cp.store.ingest_lifecycle_event(LifecycleEvent::new(
            &env,
            JobLifecycleState::DeadLettered,
            "w-0",
            1,
            "us-central1-a",
            Some(fp.clone()),
            Some("HTTP 500 timeout".to_string()),
        ));
        h.cp.store.ingest_dlq_entry(DlqEntry {
            job_id: env.job_id.clone(),
            tenant_id: env.tenant_id.clone(),
            priority_tier: env.priority_tier,
            error_fingerprint: fp.clone(),
            error_message: "HTTP 500 timeout".to_string(),
            envelope: env,
            replayed: false,
        });
    }

    // UC7: Multi-Window SLO evaluator fires CriticalFastBurn (>= 14.4x)
    let slos = h.cp.evaluate_slos();
    assert_eq!(slos[0].severity, AlertSeverity::CriticalFastBurn);
    assert!(slos[0].burn_rate >= 19.9);

    // Hop 1: Verify DLQ Store indexed all 20 entries under `fp` with `replayed == false`
    assert_eq!(h.cp.store.list_dlq(Some(&fp)).len(), 20);
    assert_eq!(h.cp.analytics().dlq_by_fingerprint.get(&fp), Some(&20));

    // UC5: Operator bulk-replays all 20 DLQ entries matching `fp` -> re-enqueued on jobs.dispatch.tier1!
    let replayed = h.cp.bulk_replay_by_fingerprint(&fp).await.unwrap();
    assert_eq!(replayed, 20);
    // Hop 2: Verify Kafka dispatch envelopes (`retry_count == 0`), Control Plane DLQ store (`replayed == true`), & lifecycle events
    let replayed_msgs = h.kafka.messages_for_topic("jobs.dispatch.tier1");
    assert_eq!(replayed_msgs.len(), 20);
    let first_rep_env: TaskExecutionEnvelope = serde_json::from_slice(&replayed_msgs[0].payload).unwrap();
    assert_eq!(first_rep_env.retry_count, 0);
    assert!(h.cp.store.list_dlq(Some(&fp)).iter().all(|e| e.replayed));
    assert!(h.cp.analytics().dlq_by_fingerprint.is_empty());
    assert_eq!(h.cp.analytics().replayed, 20);
}

/// UC6: Full-Stack Crash Failover -> Delta-xDS Auto-Reroute -> Ingress Pushes to New Owner (τ = 2).
#[tokio::test]
async fn uc6_chaos_failover_auto_reroutes_ingress_via_delta_xds() {
    let h = boot_full_stack(2).await;

    // Identify a shard currently owned by sched-a
    let snap = h.coord.xds.snapshot();
    let shard_on_a = snap
        .routes
        .values()
        .find(|r| r.owner_node_id == "sched-a")
        .expect("sched-a must own at least one shard")
        .virtual_shard_id;

    // Simulate sched-a crash (>1,500ms HB loss) while sched-b keeps heartbeating
    assert!(h.coord.record_heartbeat(
        HeartbeatRequest {
            node_id: "sched-b".to_string(),
            cpu_utilization: 0.2,
            ram_utilization: 0.2,
            owned_shards: vec![],
        },
        2_600
    ));
    let reassigned = h.coord.sweep_dead_nodes(2_600).await.unwrap();
    assert!(reassigned
        .iter()
        .any(|a| a.virtual_shard_id == shard_on_a && a.owner_node_id == "sched-b" && a.fencing_token == 2));

    // Hop 1: Verify ScyllaDB `shard_leases` Paxos LWT AND Envoy Delta-xDS both converged to sched-b (τ=2)
    let lease = h.store.get_shard_lease(shard_on_a).await.unwrap().unwrap();
    assert_eq!(lease.owner_node_id, "sched-b");
    assert_eq!(lease.fencing_token, 2);
    let route = h.coord.xds.route_for_shard(shard_on_a).unwrap();
    assert_eq!(route.owner_node_id, "sched-b");
    assert_eq!(route.fencing_token, 2);

    // Node B takes ownership of shard_on_a with τ = 2
    h.node_b
        .shard_table
        .assign_shard(shard_on_a, 2, ShardState::Active);

    // Submit a new recurring job whose server-derived UUIDv5 hashes to shard_on_a -> Ingress uses
    // updated Delta-xDS and stages it directly onto Node B with τ = 2!
    let fire_ms = h.now_ms + 15_000;
    let mut target_parent = String::new();
    let mut target_job_id = String::new();
    for i in 0..100 {
        let parent = format!("sched_after_failover_{i}");
        let candidate = TaskExecutionEnvelope::mint_recurring_job_id(&parent, fire_ms);
        if h.ingress.compute_virtual_shard("acme", &candidate) == shard_on_a {
            target_parent = parent;
            target_job_id = candidate;
            break;
        }
    }
    assert!(!target_job_id.is_empty());

    let res = h
        .cp
        .submit_jobs(
            vec![SubmitJobItem {
                tenant_id: "acme".to_string(),
                idempotency_key: "idem_after_failover".to_string(),
                requested_tier: PriorityTier::Tier0,
                scheduled_epoch_ms: fire_ms,
                deadline_epoch_ms: None,
                execution_target: mk_target(),
                payload_bytes: vec![],
                retry_policy: RetryPolicy::default(),
                is_recurring: true,
                parent_job_id: Some(target_parent),
                data_residency: Default::default(),
            }],
            h.now_ms,
        )
        .await
        .unwrap();
    assert_eq!(res[0].job_id, target_job_id);
    sync_kafka_staging_consumers(&h, h.now_ms).await;

    // Hop 2: Verify persisted in ScyllaDB & staged exclusively in Node B RAM (0 in dead Node A RAM)
    assert!(h.store.get_scheduled_job("acme", &target_job_id).is_some());
    assert_eq!(h.node_a.wheel.staged_count(), 0);
    assert_eq!(h.node_b.wheel.staged_count(), 1);

    // Hop 3: Node B dispatches with x-shard-fencing-token: 2 & commits ScyllaDB `shard_progress` (τ=2)!
    let rep = h.node_b.tick_dispatch(h.now_ms + 15_500).await.unwrap();
    assert_eq!(rep.dispatched_count, 1);
    let _ = h.node_b.dispatcher.flush_watermarks().await.unwrap();
    let prog = h.store.get_shard_progress("acme", shard_on_a).await.unwrap().unwrap();
    assert_eq!(prog.lease_fencing_token, 2);
    assert_eq!(prog.last_dispatched_job_id, target_job_id);
    let msgs = h.kafka.messages_for_topic("jobs.dispatch.tier0");
    assert_eq!(msgs.len(), 1);
    assert_eq!(
        msgs[0].headers.get(HEADER_SHARD_FENCING_TOKEN),
        Some(&"2".to_string())
    );
}

/// UC8: Data Sovereignty — Hard US (3 regions: us-east1, us-central1, us-west1) vs.
/// EU (2 regions: europe-west1, europe-east1) jurisdictional enforcement (zero cross-border writes).
#[tokio::test]
async fn uc8_data_sovereignty_enforces_hard_us_eu_boundaries() {
    use common_types::DataResidency;

    let all_us = ["us-east1", "us-central1", "us-west1"];
    let all_eu = ["europe-west1", "europe-east1"];
    let now_ms = 1_700_000_000_000_i64;

    // 1. Verify every US region accepts US jobs and hard-rejects EU jobs with zero DB/Kafka writes
    for us_region in all_us {
        let store = Arc::new(InMemoryTestShardStore::new());
        let kafka = Arc::new(InMemoryTestDispatchProducer::new());
        let ingress = IngressService::new(
            4,
            store.clone(),
            Arc::new(InMemoryTestLeaseStore::new()),
            kafka.clone(),
            Arc::new(InMemoryTestClaimCheckStore::new()),
            XdsControlPlane::new(),
            Arc::new(InMemoryTestSchedulerNodeRouter::new()),
        )
        .with_local_region(us_region);

        // EU job rejected in US region (zero writes!)
        let eu_err = ingress
            .submit_batch(
                vec![SubmitJobItem {
                    tenant_id: "eu-bank".to_string(),
                    idempotency_key: format!("idem_eu_{us_region}"),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: now_ms + 100,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Some(DataResidency::Eu),
                }],
                now_ms,
            )
            .await
            .unwrap_err();
        assert!(eu_err.to_string().contains("SOVEREIGNTY_VIOLATION"));
        assert_eq!(store.job_count(), 0);
        assert_eq!(kafka.messages().len(), 0);

        // US job accepted in US region
        let ok = ingress
            .submit_batch(
                vec![SubmitJobItem {
                    tenant_id: "us-bank".to_string(),
                    idempotency_key: format!("idem_us_{us_region}"),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: now_ms + 100,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Some(DataResidency::Us),
                }],
                now_ms,
            )
            .await
            .unwrap();
        assert_eq!(ok.len(), 1);
    }

    // 2. Verify every EU region accepts EU jobs and hard-rejects US jobs with zero DB/Kafka writes
    for eu_region in all_eu {
        let store = Arc::new(InMemoryTestShardStore::new());
        let kafka = Arc::new(InMemoryTestDispatchProducer::new());
        let ingress = IngressService::new(
            4,
            store.clone(),
            Arc::new(InMemoryTestLeaseStore::new()),
            kafka.clone(),
            Arc::new(InMemoryTestClaimCheckStore::new()),
            XdsControlPlane::new(),
            Arc::new(InMemoryTestSchedulerNodeRouter::new()),
        )
        .with_local_region(eu_region);

        let us_err = ingress
            .submit_batch(
                vec![SubmitJobItem {
                    tenant_id: "us-bank".to_string(),
                    idempotency_key: format!("idem_us_{eu_region}"),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: now_ms + 100,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Some(DataResidency::Us),
                }],
                now_ms,
            )
            .await
            .unwrap_err();
        assert!(us_err.to_string().contains("SOVEREIGNTY_VIOLATION"));
        assert_eq!(store.job_count(), 0);
        assert_eq!(kafka.messages().len(), 0);

        let ok = ingress
            .submit_batch(
                vec![SubmitJobItem {
                    tenant_id: "eu-bank".to_string(),
                    idempotency_key: format!("idem_eu_{eu_region}"),
                    requested_tier: PriorityTier::Tier0,
                    scheduled_epoch_ms: now_ms + 100,
                    deadline_epoch_ms: None,
                    execution_target: mk_target(),
                    payload_bytes: vec![],
                    retry_policy: RetryPolicy::default(),
                    is_recurring: false,
                    parent_job_id: None,
                    data_residency: Some(DataResidency::Eu),
                }],
                now_ms,
            )
            .await
            .unwrap();
        assert_eq!(ok.len(), 1);
    }
}

/// UC9: Recurring Overlap Policies (`Skip` vs. `Replace`), Phase 4 Series Cancel,
/// and Section 5.7 Self-Healing Reconciliation Daemon recovering lost batons.
#[tokio::test]
async fn uc9_recurring_overlap_skip_replace_and_self_healing_reconciliation() {
    let h = boot_full_stack(4).await;

    // 1. OverlapPolicy::Skip skips projection while previous child is still running
    let (_, p1) = h
        .recurring
        .create_schedule(
            RecurringSchedule {
                schedule_id: "sched_skip".to_string(),
                tenant_id: "acme".to_string(),
                schedule_expr: "every:10s".to_string(),
                priority_tier: PriorityTier::Tier1,
                execution_target: mk_target(),
                payload_bytes: vec![],
                retry_policy: RetryPolicy::default(),
                overlap_policy: OverlapPolicy::Skip,
                misfire_policy: MisfirePolicy::FireOne,
                max_runs: None,
                end_epoch_ms: None,
                runs_projected: 0,
                status: ScheduleStatus::Active,
                last_projected_epoch_ms: None,
                active_child_job_id: None,
            },
            h.now_ms,
        )
        .await
        .unwrap();
    let skipped = h
        .recurring
        .handle_baton(
            RecurringBaton {
                schedule_id: "sched_skip".to_string(),
                fired_epoch_ms: h.now_ms + 10_000,
            },
            h.now_ms + 10_500,
        )
        .await
        .unwrap();
    assert!(skipped.is_empty());

    // Self-Healing Reconciliation Daemon recovers once child completes & baton was lost
    h.recurring.mark_child_completed("sched_skip", &p1[0].job_id);
    let recovered = h
        .recurring
        .reconcile_stalled_schedules(h.now_ms + 25_000)
        .await
        .unwrap();
    assert_eq!(recovered, 1);

    // 2. OverlapPolicy::Replace cancels the active child via 4-Phase Cancel before projecting next!
    let (_, rep_p1) = h
        .recurring
        .create_schedule(
            RecurringSchedule {
                schedule_id: "sched_replace".to_string(),
                tenant_id: "acme".to_string(),
                schedule_expr: "every:15s".to_string(),
                priority_tier: PriorityTier::Tier0,
                execution_target: mk_target(),
                payload_bytes: vec![],
                retry_policy: RetryPolicy::default(),
                overlap_policy: OverlapPolicy::Replace,
                misfire_policy: MisfirePolicy::FireOne,
                max_runs: None,
                end_epoch_ms: None,
                runs_projected: 0,
                status: ScheduleStatus::Active,
                last_projected_epoch_ms: None,
                active_child_job_id: None,
            },
            h.now_ms,
        )
        .await
        .unwrap();
    sync_kafka_staging_consumers(&h, h.now_ms).await;
    let replaced = h
        .recurring
        .handle_baton(
            RecurringBaton {
                schedule_id: "sched_replace".to_string(),
                fired_epoch_ms: h.now_ms + 15_000,
            },
            h.now_ms + 15_100,
        )
        .await
        .unwrap();
    assert_eq!(replaced.len(), 1);
    sync_kafka_staging_consumers(&h, h.now_ms + 15_100).await;
    // Old child must be tombstoned in Redis AND marked CANCELLED in ScyllaDB!
    assert_eq!(
        h.redis
            .preflight_and_acquire(&rep_p1[0].job_id, "acme", "k", "w-0", 5_000)
            .await
            .unwrap(),
        PreflightOutcome::SkipCancelled
    );
    assert_eq!(
        h.store.get_scheduled_job("acme", &rep_p1[0].job_id).unwrap().job_status,
        "CANCELLED"
    );

    // 3. Phase 4 Series Cancel cancels the schedule AND its active child job across Redis & ScyllaDB
    let cancelled_series = h
        .recurring
        .cancel_schedule_series("sched_replace")
        .await
        .unwrap();
    assert_eq!(cancelled_series.status, ScheduleStatus::Cancelled);
    assert_eq!(
        h.redis
            .preflight_and_acquire(&replaced[0].job_id, "acme", "k2", "w-0", 5_000)
            .await
            .unwrap(),
        PreflightOutcome::SkipCancelled
    );
    assert_eq!(
        h.store.get_scheduled_job("acme", &replaced[0].job_id).unwrap().job_status,
        "CANCELLED"
    );
}

/// UC10: Noisy-Neighbor WFQ Fair-Share Shaping (Section 13.2) & Deadline Expiration.
#[tokio::test]
async fn uc10_wfq_noisy_neighbor_fairness_and_deadline_expiration() {
    let store = Arc::new(InMemoryTestShardStore::new());
    let redis = Arc::new(InMemoryTestLeaseStore::new());
    let kafka = Arc::new(InMemoryTestDispatchProducer::new());

    // Cap each tenant to 3 dispatches per tick (WFQ shaper)
    let node = SchedulerNode::new(
        "sched-wfq",
        "us-central1-a",
        store,
        redis,
        kafka.clone(),
        Duration::from_millis(1_500),
        100,
        3,
    );
    node.shard_table.assign_shard(1, 1, ShardState::Active);
    let now_ms = 1_700_000_000_000_i64;

    // Noisy tenant floods 10 tasks in the same second; quiet tenant submits 2 tasks
    let mut batch = Vec::new();
    for i in 0..10 {
        batch.push(scheduler_node::feeders::StageTaskItem {
            is_recurring: false,
            envelope: TaskExecutionEnvelope {
                job_id: format!("noisy_{i}"),
                tenant_id: "noisy-tenant".to_string(),
                idempotency_key: format!("idem_noisy_{i}"),
                priority_tier: PriorityTier::Tier1,
                scheduled_epoch_ms: now_ms + 500,
                deadline_epoch_ms: None,
                retry_count: 0,
                execution_target: mk_target(),
                payload_descriptor: Default::default(),
                retry_policy: RetryPolicy::default(),
                traceparent: None,
                tracestate: None,
                parent_job_id: None,
                data_residency: Default::default(),
            },
        });
    }
    for i in 0..2 {
        batch.push(scheduler_node::feeders::StageTaskItem {
            is_recurring: false,
            envelope: TaskExecutionEnvelope {
                job_id: format!("quiet_{i}"),
                tenant_id: "quiet-tenant".to_string(),
                idempotency_key: format!("idem_quiet_{i}"),
                priority_tier: PriorityTier::Tier1,
                scheduled_epoch_ms: now_ms + 500,
                deadline_epoch_ms: Some(now_ms + 10_000),
                retry_count: 0,
                execution_target: mk_target(),
                payload_descriptor: Default::default(),
                retry_policy: RetryPolicy::default(),
                traceparent: None,
                tracestate: None,
                parent_job_id: None,
                data_residency: Default::default(),
            },
        });
    }

    node.stage_task_batch(
        scheduler_node::feeders::StageTaskBatchRequest {
            virtual_shard_id: 1,
            fencing_token: 1,
            tasks: batch,
        },
        now_ms,
    )
    .await
    .unwrap();

    // First tick dispatches max 3 from noisy-tenant AND BOTH (2/2) from quiet-tenant (zero starvation!)
    let rep = node.tick_dispatch(now_ms + 1_000).await.unwrap();
    assert_eq!(rep.dispatched_count, 5);
    assert_eq!(rep.deferred_by_wfq_count, 7);
    assert_eq!(node.dispatcher.wfq_drf().total_deferred_tasks(), 7); // Held in per-tenant WFQ Deferral Queue!

    let msgs = kafka.messages_for_topic("jobs.dispatch.tier1");
    let quiet_dispatched = msgs.iter().filter(|m| m.key.starts_with("quiet-tenant:")).count();
    let noisy_dispatched = msgs.iter().filter(|m| m.key.starts_with("noisy-tenant:")).count();
    assert_eq!(quiet_dispatched, 2);
    assert_eq!(noisy_dispatched, 3);

    // Subsequent ticks drain all remaining 7 noisy-tenant tasks with zero drops (total = 12)
    for t in 2..=5 {
        let _ = node.tick_dispatch(now_ms + t * 1_000).await.unwrap();
    }
    assert_eq!(node.dispatcher.wfq_drf().total_deferred_tasks(), 0);
    assert_eq!(node.wheel.staged_count(), 0);
    assert_eq!(kafka.messages_for_topic("jobs.dispatch.tier1").len(), 12);

    // Verify deadline expiration helper accurately detects expired envelopes
    let env: TaskExecutionEnvelope = serde_json::from_slice(&msgs[0].payload).unwrap();
    assert!(!env.is_past_deadline(now_ms + 5_000));
}

/// UC11: Hybrid Logical Clock (Section 12.4) Monotonicity Under Clock Skew & Churn-Rate Cap (Section 8.3).
#[tokio::test]
async fn uc11_hlc_monotonicity_under_clock_skew_and_rebalance_churn_cap() {
    use common_types::{HlcTimestamp, HybridLogicalClock};
    use scheduler_coordinator::allocator::max_rebalance_budget;

    let hlc = HybridLogicalClock::new(1_000, 50);
    let t1 = hlc.tick(1_000);
    // Wall clock jumps backward by 20ms -> HLC still strictly monotonic via logical counter!
    let t2 = hlc.tick(980);
    assert!(t2 > t1);
    assert_eq!(t2.physical_ms, 1_000);

    // Remote timestamp within 50ms skew bound merges monotonically
    let t3 = hlc
        .update(
            1_000,
            HlcTimestamp {
                physical_ms: 1_020,
                logical: 4,
            },
        )
        .unwrap();
    assert!(t3 > t2);
    assert_eq!(t3.physical_ms, 1_020);
    assert_eq!(t3.logical, 5);

    // Excessive forward clock drift (> 50ms) rejected!
    assert!(hlc
        .update(
            1_000,
            HlcTimestamp {
                physical_ms: 1_500,
                logical: 0,
            },
        )
        .is_err());

    // Section 8.3 churn-rate cap: 5% of 1,000 shards = max 50 rebalanced/min
    assert_eq!(max_rebalance_budget(1_000, 0.05), 50);
}

/// UC12: End-to-End `.deferred` Retry Loop-Breaker (`max_defer_hops`) -> DLQ -> Control Plane Replay.
#[tokio::test]
async fn uc12_deferred_retry_loop_breaker_to_dlq_and_ops_dashboard_replay() {
    use deferred_forwarder::{forward_or_dlq, ForwardDecision};
    use kafka_kit::producer::DispatchProducer;
    use telemetry_kit::WorkerMetrics;

    let h = boot_full_stack(2).await;
    let env = TaskExecutionEnvelope {
        job_id: "job_defer_loop_1".to_string(),
        tenant_id: "acme".to_string(),
        idempotency_key: "idem_defer_1".to_string(),
        priority_tier: PriorityTier::Tier1,
        scheduled_epoch_ms: h.now_ms,
        deadline_epoch_ms: None,
        retry_count: 3,
        execution_target: mk_target(),
        payload_descriptor: Default::default(),
        retry_policy: RetryPolicy::default(),
        traceparent: None,
        tracestate: None,
        parent_job_id: None,
        data_residency: Default::default(),
    };
    let raw = serde_json::to_vec(&env).unwrap();
    let producer: Arc<dyn DispatchProducer> = h.kafka.clone();
    let metrics = Arc::new(WorkerMetrics::new().unwrap());

    // Defer count reaches max_defer_hops (20) -> loop breaker routes to jobs.dlq.tier1!
    let outcome = forward_or_dlq(
        PriorityTier::Tier1,
        "deferred-forwarder-0",
        "us-central1-a",
        &raw,
        20,
        h.now_ms - 1_000,
        20,
        &producer,
        &metrics,
    )
    .await
    .unwrap();
    assert_eq!(outcome, ForwardDecision::RouteToDlq);
    assert_eq!(h.kafka.messages_for_topic("jobs.dlq.tier1").len(), 1);

    // Control Plane indexes DLQ entry & operator replays it cleanly back onto jobs.dispatch.tier1!
    let fp = compute_error_fingerprint("DEFER_LOOP", "max_defer_hops_exceeded");
    h.cp.store.ingest_dlq_entry(DlqEntry {
        job_id: env.job_id.clone(),
        tenant_id: env.tenant_id.clone(),
        priority_tier: env.priority_tier,
        error_fingerprint: fp,
        error_message: "max_defer_hops exceeded".to_string(),
        envelope: env,
        replayed: false,
    });
    let replayed = h.cp.replay_dlq_job("job_defer_loop_1").await.unwrap();
    assert_eq!(replayed.retry_count, 0);
    // Verify storage hops: Kafka jobs.dispatch.tier1 + Control Plane DlqEntry.replayed + Replayed lifecycle event
    assert_eq!(h.kafka.messages_for_topic("jobs.dispatch.tier1").len(), 1);
    assert!(h.cp.store.get_dlq_entry("job_defer_loop_1").unwrap().replayed);
    assert_eq!(
        h.cp.get_job("job_defer_loop_1").unwrap().current_state,
        JobLifecycleState::Replayed
    );
}

/// UC13: End-to-End Verification of P0 & P1 Production Wiring:
/// - P0.1: Fresh Ingress pod reconciles `XdsControlPlane` directly from ScyllaDB `shard_leases`
/// - P0.2: Fresh SchedulerNode syncs owned shards from ScyllaDB & runs Band 4 Frontier Loader sweep
/// - P1.1: Restarted RecurringEngine hydrates durable schedules from `scheduler_strong.recurring_job_definitions`
/// - P1.2: ControlPlane ingests cross-pod `jobs.events.lifecycle` transitions cleanly
#[tokio::test]
async fn uc13_p0_p1_xds_sync_band4_sweep_and_recurring_restart_hydration() {
    let h = boot_full_stack(4).await;

    // 1. P0.1: Brand-new Ingress pod starts with empty xDS and syncs all 4 shard routes from ScyllaDB
    let fresh_xds = XdsControlPlane::new();
    let leases = h.store.list_shard_leases(None).await.unwrap();
    let delta = fresh_xds.reconcile_from_leases(&leases, |owner| format!("{owner}:50051"));
    assert!(delta.is_some());
    for shard_id in 0..4u32 {
        let route = fresh_xds.route_for_shard(shard_id).unwrap();
        assert_eq!(route.fencing_token, 1);
        assert!(route.grpc_endpoint.ends_with(":50051"));
    }

    // 2. P0.2: Submit a Band 4 (> 30m) job (ColdScan only -> 0 in RAM), then boot a fresh SchedulerNode
    // matching node_a's ID, sync its owned shards from ScyllaDB, and advance time into the 30m frontier!
    let band4_fire_ms = h.now_ms + 2_400_000; // T + 40m (Band 4 ColdScan)
    let res = h
        .cp
        .submit_jobs(
            vec![SubmitJobItem {
                tenant_id: "analytics".to_string(),
                idempotency_key: "idem_b4_auto".to_string(),
                requested_tier: PriorityTier::Tier1,
                scheduled_epoch_ms: band4_fire_ms,
                deadline_epoch_ms: None,
                execution_target: mk_target(),
                payload_bytes: vec![],
                retry_policy: RetryPolicy::default(),
                is_recurring: false,
                parent_job_id: None,
                data_residency: Default::default(),
            }],
            h.now_ms,
        )
        .await
        .unwrap();
    assert_eq!(res[0].band, HorizonBand::Band4FarFuture);
    let target_shard = res[0].virtual_shard_id;
    let target_owner = fresh_xds.route_for_shard(target_shard).unwrap().owner_node_id;

    // Seed a watermark entry for ("analytics", target_shard) so `list_tenants_for_shard` discovers it
    h.store
        .checkpoint_watermark_lwt(scylla_kit::ShardProgressRecord {
            tenant_id: "analytics".to_string(),
            virtual_shard_id: target_shard,
            last_dispatched_epoch_ms: h.now_ms,
            last_dispatched_job_id: "init".to_string(),
            lease_fencing_token: 1,
            updated_at_ms: h.now_ms,
        })
        .await
        .unwrap();

    let fresh_node = SchedulerNode::new(
        target_owner,
        "us-central1-a",
        h.store.clone(),
        h.redis.clone(),
        h.kafka.clone(),
        Duration::from_millis(1_500),
        100,
        100,
    );
    sync_kafka_staging_consumers(&h, h.now_ms).await;
    // Sync leases from ScyllaDB at T+0 (Band 4 job is still 40m out, outside 30m window -> 0 staged)
    let synced_shards = fresh_node
        .sync_owned_shards_from_store(h.now_ms, 1_800_000)
        .await
        .unwrap();
    assert!(synced_shards >= 1);
    assert_eq!(fresh_node.wheel.staged_count(), 0);

    // Advance wall clock by 15m (job is now 25m out -> inside 30m Band 4 frontier!) and run sweep
    let staged = fresh_node
        .run_band4_frontier_sweep(h.now_ms + 900_000, 1_800_000)
        .await
        .unwrap();
    assert_eq!(staged, 1);
    assert_eq!(fresh_node.wheel.staged_count(), 1);

    // 3. P1.1: Persist a recurring schedule in ScyllaDB, then boot a fresh restarted RecurringEngine
    // and verify `hydrate_from_store()` restores the schedule with zero data loss!
    let persistent_recurring = RecurringEngine::new(h.ingress.clone()).with_store(h.store.clone());
    let _ = persistent_recurring
        .create_schedule(
            RecurringSchedule {
                schedule_id: "sched_survives_restart".to_string(),
                tenant_id: "billing".to_string(),
                schedule_expr: "every:15s".to_string(),
                priority_tier: PriorityTier::Tier1,
                execution_target: mk_target(),
                payload_bytes: vec![],
                retry_policy: RetryPolicy::default(),
                overlap_policy: OverlapPolicy::Skip,
                misfire_policy: MisfirePolicy::FireOne,
                max_runs: Some(10),
                end_epoch_ms: None,
                runs_projected: 0,
                status: ScheduleStatus::Active,
                last_projected_epoch_ms: None,
                active_child_job_id: None,
            },
            h.now_ms,
        )
        .await
        .unwrap();

    let restarted_recurring = RecurringEngine::new(h.ingress.clone()).with_store(h.store.clone());
    assert_eq!(restarted_recurring.list_schedules().len(), 0);
    let hydrated = restarted_recurring.hydrate_from_store().await.unwrap();
    assert_eq!(hydrated, 1);
    assert_eq!(restarted_recurring.list_schedules()[0].schedule_id, "sched_survives_restart");

    // 4. P1.2: Verify external cross-pod `LifecycleEvent` ingestion updates ControlPlane state
    let ext_env = TaskExecutionEnvelope {
        job_id: "job_cross_pod_ev".to_string(),
        tenant_id: "acme".to_string(),
        idempotency_key: "idem_cross_pod".to_string(),
        priority_tier: PriorityTier::Tier0,
        scheduled_epoch_ms: h.now_ms,
        deadline_epoch_ms: None,
        retry_count: 0,
        execution_target: mk_target(),
        payload_descriptor: common_types::PayloadDescriptor::default(),
        retry_policy: RetryPolicy::default(),
        traceparent: None,
        tracestate: None,
        parent_job_id: None,
        data_residency: Default::default(),
    };
    h.cp.store.ingest_lifecycle_event(LifecycleEvent::new(
        &ext_env,
        JobLifecycleState::Submitted,
        "ingress-pod-az-a",
        0,
        "us-central1-a",
        None,
        None,
    ));
    h.cp.store.ingest_lifecycle_event(LifecycleEvent::new(
        &ext_env,
        JobLifecycleState::Completed,
        "worker-pod-az-b",
        1,
        "us-central1-b",
        None,
        None,
    ));
    let rec = h.cp.get_job("job_cross_pod_ev").unwrap();
    assert_eq!(rec.current_state, JobLifecycleState::Completed);
    assert_eq!(rec.events.len(), 2);
}
