//! End-to-end 6-stage integration test exercising the full Coordinator + Scheduler Node
//! + ScyllaDB + Redis + Kafka lifecycle: election, Band 2/3 push, Band 4 frontier scan,
//! Wheel 0/1 dispatch, crash failover with Redis pre-filtering & zombie fencing, and
//! graceful cross-AZ maintenance handoff.

use common_types::{
    ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier, RetryPolicy,
    TaskExecutionEnvelope, HEADER_SHARD_FENCING_TOKEN, RECURRING_PROJECT_TOPIC,
};
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::{FinalizeOutcome, LeaseStore, PreflightOutcome};
use scheduler_coordinator::coordinator::{
    CoordinatorConfig, HeartbeatRequest, RegisterNodeRequest, SchedulerCoordinator,
};
use scheduler_coordinator::in_memory_test_leader_elector::InMemoryTestLeaderElector;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_node::feeders::{StageError, StageTaskBatchRequest, StageTaskItem};
use scheduler_node::node::SchedulerNode;
use scheduler_node::shard_table::ShardState;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{IngestMode, ScheduledJobRow, ShardStore};
use std::sync::Arc;
use std::time::Duration;

/// Builds a synthetic `TaskExecutionEnvelope` for test staging and dispatch assertions.
fn mk_envelope(
    job_id: &str,
    tenant_id: &str,
    tier: PriorityTier,
    scheduled_epoch_ms: i64,
) -> TaskExecutionEnvelope {
    TaskExecutionEnvelope {
        job_id: job_id.to_string(),
        tenant_id: tenant_id.to_string(),
        idempotency_key: format!("idem_{job_id}"),
        priority_tier: tier,
        scheduled_epoch_ms,
        deadline_epoch_ms: None,
        retry_count: 0,
        execution_target: ExecutionTarget {
            invocation_type: InvocationType::HttpWebhook,
            target_endpoint: "http://tenant-svc.local/execute".to_string(),
            http_method: "POST".to_string(),
            grpc_service: None,
            grpc_method: None,
            auth_provider: None,
            timeout_ms: 5_000,
            heartbeat_cadence_ms: 1_500,
            event_schema: None,
        },
        payload_descriptor: PayloadDescriptor::default(),
        retry_policy: RetryPolicy::default(),
        traceparent: None,
        tracestate: None,
        parent_job_id: None,
        data_residency: Default::default(),
    }
}

/// Builds a ScyllaDB `ScheduledJobRow` aligned to the hourly `time_bucket` of `scheduled_epoch_ms`.
fn mk_row(
    shard_id: u32,
    job_id: &str,
    tenant_id: &str,
    tier: PriorityTier,
    scheduled_epoch_ms: i64,
    ingest_mode: IngestMode,
    job_status: &str,
    is_recurring: bool,
) -> ScheduledJobRow {
    let env = mk_envelope(job_id, tenant_id, tier, scheduled_epoch_ms);
    ScheduledJobRow {
        tenant_id: tenant_id.to_string(),
        time_bucket: ScheduledJobRow::time_bucket_for_ms(scheduled_epoch_ms),
        virtual_shard_id: shard_id as i32,
        scheduled_time: scheduled_epoch_ms,
        job_id: job_id.to_string(),
        idempotency_key: env.idempotency_key.clone(),
        priority_tier: tier,
        ingest_mode,
        job_status: job_status.to_string(),
        is_recurring,
        envelope: env,
    }
}

/// Full 6-stage End-to-End verification covering:
/// - Stage 1: Coordinator leader election, shard assignment (`τ=1`), ScyllaDB Paxos LWT, Delta-xDS push
/// - Stage 2: Band 2/3 `StageTaskBatch` push, dedup, stale token fencing, wrong-owner hint, Phase 2 eviction
/// - Stage 3: Band 4 paginated frontier loader (`ACTIVE_PUSH` & `CANCELLED` skip) + Wheel 2->1 cascade
/// - Stage 4: Wheel 0 (10ms Tier 0) & Wheel 1 (1s) dispatch, recurring baton, Worker Redis lease execution,
///            and ScyllaDB Paxos LWT watermark checkpoint
/// - Stage 5: Node A crash (`>1.5s` HB loss) -> Coordinator failover (`τ: 1->2`, cross-AZ) ->
///            Node B `<2s` rehydration + Redis pre-filter (`Terminal`/`Cancelled`/`ActiveLease` skipped) +
///            Overdue catch-up dispatch + Zombie Node A LWT rejection & `1.5s` watchdog self-revocation
/// - Stage 6: Graceful `PrepareHandoff` + `drain_node` (`τ: 2->3`) migration to Node C with 0 dropped jobs
#[tokio::test]
async fn e2e_all_six_stages_coordinator_scheduler_redis_kafka_worker() {
    let base_now_ms: i64 = 1_700_000_000_000;
    let shard_id: u32 = 42;

    // Shared regional infrastructure (ScyllaDB, Redis, Kafka, etcd)
    let elector = Arc::new(InMemoryTestLeaderElector::new());
    let store = Arc::new(InMemoryTestShardStore::new());
    let redis = Arc::new(InMemoryTestLeaseStore::new());
    let kafka = Arc::new(InMemoryTestDispatchProducer::new());

    // -------------------------------------------------------------------------
    // STAGE 1: Boot Coordinator, Register 2 Nodes, Assign Shard 42 (τ = 1)
    // -------------------------------------------------------------------------
    let coord = SchedulerCoordinator::new(
        CoordinatorConfig {
            coordinator_id: "coord-group-a-az-a".to_string(),
            group_id: "group-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            shard_range_start: 0,
            shard_range_end: 100,
            leader_ttl_ms: 2_000,
            node_dead_threshold_ms: 1_500,
            max_rebalance_pct_per_min: 0.05,
        },
        elector.clone(),
        store.clone(),
        XdsControlPlane::new(),
    );
    assert!(coord.try_become_leader().await.unwrap());
    let mut xds_rx = coord.xds.subscribe_deltas();

    let node_a = SchedulerNode::new(
        "sched-a",
        "us-central1-a",
        store.clone(),
        redis.clone(),
        kafka.clone(),
        Duration::from_millis(1_500),
        2, // small page_limit to exercise multi-page cursor pagination
        10,
    );
    let node_b = SchedulerNode::new(
        "sched-b",
        "us-central1-b",
        store.clone(),
        redis.clone(),
        kafka.clone(),
        Duration::from_millis(1_500),
        2,
        10,
    );

    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            grpc_endpoint: "http://sched-a:50051".to_string(),
            max_shards_capacity: 50,
        },
        1_000,
    );
    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-b".to_string(),
            availability_zone: "us-central1-b".to_string(),
            grpc_endpoint: "http://sched-b:50051".to_string(),
            max_shards_capacity: 50,
        },
        1_000,
    );

    let assign_1 = coord
        .assign_shard(shard_id, Some("sched-b"), None)
        .await
        .unwrap();
    assert_eq!(assign_1.owner_node_id, "sched-a");
    assert_eq!(assign_1.fencing_token, 1);

    let xds_d1 = xds_rx.recv().await.unwrap();
    assert_eq!(xds_d1.upserted[0].owner_node_id, "sched-a");
    assert_eq!(xds_d1.upserted[0].fencing_token, 1);

    node_a
        .shard_table
        .assign_shard(shard_id, assign_1.fencing_token, ShardState::Active);

    // -------------------------------------------------------------------------
    // STAGE 2: Band 2/3 Hot Push, Dedup, Fencing, Wrong-Owner Hint & Eviction
    // -------------------------------------------------------------------------
    let t0_job = mk_envelope("job_t0_hot", "acme", PriorityTier::Tier0, base_now_ms + 200);
    let rec_job = mk_envelope("job_rec_hot", "acme", PriorityTier::Tier1, base_now_ms + 2_000);
    let cancel_me = mk_envelope(
        "job_evict_hot",
        "acme",
        PriorityTier::Tier0,
        base_now_ms + 150,
    );

    // Wrong node (sched-b) returns NotOwner with hint pointing to sched-a (token 1)
    let wrong_node = node_b
        .stage_task_batch(
            StageTaskBatchRequest {
                virtual_shard_id: shard_id,
                fencing_token: 1,
                tasks: vec![StageTaskItem {
                    is_recurring: false,
                    envelope: t0_job.clone(),
                }],
            },
            base_now_ms,
        )
        .await
        .unwrap_err();
    assert_eq!(
        wrong_node,
        StageError::NotOwner {
            virtual_shard_id: shard_id,
            current_owner_hint: Some("sched-a".to_string()),
            current_token_hint: Some(1),
        }
    );

    // Stale fencing token (0 < 1) rejected on sched-a
    let stale_err = node_a
        .stage_task_batch(
            StageTaskBatchRequest {
                virtual_shard_id: shard_id,
                fencing_token: 0,
                tasks: vec![StageTaskItem {
                    is_recurring: false,
                    envelope: t0_job.clone(),
                }],
            },
            base_now_ms,
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_err, StageError::StaleFencingToken { .. }));

    // Valid push with duplicate job_t0_hot -> staged=3, deduplicated=1
    let resp = node_a
        .stage_task_batch(
            StageTaskBatchRequest {
                virtual_shard_id: shard_id,
                fencing_token: 1,
                tasks: vec![
                    StageTaskItem {
                        is_recurring: false,
                        envelope: t0_job.clone(),
                    },
                    StageTaskItem {
                        is_recurring: false,
                        envelope: t0_job.clone(),
                    },
                    StageTaskItem {
                        is_recurring: true,
                        envelope: rec_job.clone(),
                    },
                    StageTaskItem {
                        is_recurring: false,
                        envelope: cancel_me.clone(),
                    },
                ],
            },
            base_now_ms,
        )
        .await
        .unwrap();
    assert_eq!(resp.staged_count, 3);
    assert_eq!(resp.deduplicated_count, 1);

    // Phase 2 Cancellation: evict job_evict_hot from RAM wheel before it fires
    assert!(node_a.wheel.evict_job("job_evict_hot"));

    // -------------------------------------------------------------------------
    // STAGE 3: Band 4 Sliding Frontier Pagination + ACTIVE_PUSH Skip + Cascade
    // -------------------------------------------------------------------------
    let frontier_start = base_now_ms + 60_000;
    let frontier_end = base_now_ms + 120_000;
    for i in 0..5 {
        store
            .upsert_scheduled_job(mk_row(
                shard_id,
                &format!("job_band4_cold_{i}"),
                "acme",
                PriorityTier::Tier1,
                frontier_start + (i as i64) * 1_000,
                IngestMode::ColdScan,
                "SCHEDULED",
                false,
            ))
            .await
            .unwrap();
    }
    // 2 ACTIVE_PUSH rows (must be skipped in steady-state) + 1 CANCELLED row
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_band3_already_pushed_1",
            "acme",
            PriorityTier::Tier1,
            frontier_start + 10_000,
            IngestMode::ActivePush,
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_band3_already_pushed_2",
            "acme",
            PriorityTier::Tier1,
            frontier_start + 11_000,
            IngestMode::ActivePush,
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_band4_cancelled",
            "acme",
            PriorityTier::Tier1,
            frontier_start + 12_000,
            IngestMode::ColdScan,
            "CANCELLED",
            false,
        ))
        .await
        .unwrap();

    let scan_rep = node_a
        .scan_steady_state_frontier("acme", shard_id, frontier_start, frontier_end, base_now_ms)
        .await
        .unwrap();
    assert_eq!(scan_rep.scanned_rows, 8);
    assert_eq!(scan_rep.loaded_into_wheel, 5);
    assert_eq!(scan_rep.skipped_active_push, 2);
    assert_eq!(scan_rep.skipped_cancelled, 1);
    assert!(scan_rep.pages_fetched >= 4); // page_limit=2 across 8 rows

    // Cascade Wheel 2 minute bucket into Wheel 1 cleanly
    let w2_slot = (frontier_start.div_euclid(60_000)).rem_euclid(60) as usize;
    let cascaded = node_a
        .wheel
        .cascade_wheel2_bucket(w2_slot, frontier_start - 5_000, 1_000);
    assert_eq!(cascaded, 5);

    // -------------------------------------------------------------------------
    // STAGE 4: Wheel 0/1 Dispatch + Recurring Baton + Worker Redis Exec + LWT Watermark
    // -------------------------------------------------------------------------
    let disp_t0 = node_a.tick_dispatch(base_now_ms + 300).await.unwrap();
    assert_eq!(disp_t0.dispatched_count, 1); // job_t0_hot only (job_evict_hot was evicted!)

    let disp_rec = node_a.tick_dispatch(base_now_ms + 2_500).await.unwrap();
    assert_eq!(disp_rec.dispatched_count, 1);
    assert_eq!(disp_rec.recurring_batons_emitted, 1);

    // Verify Kafka received Tier 0 envelope with x-shard-fencing-token: 1 and recurring baton
    let tier0_msgs = kafka.messages_for_topic("jobs.dispatch.tier0");
    assert_eq!(tier0_msgs.len(), 1);
    assert_eq!(
        tier0_msgs[0].headers.get(HEADER_SHARD_FENCING_TOKEN),
        Some(&"1".to_string())
    );
    let baton_msgs = kafka.messages_for_topic(RECURRING_PROJECT_TOPIC);
    assert_eq!(baton_msgs.len(), 1);

    // Worker executes job_t0_hot using scheduler-idemp-redis atomic lease + terminal commit
    let worker_acq = redis
        .preflight_and_acquire("job_t0_hot", "acme", "idem_job_t0_hot", "worker-0", 5_000)
        .await
        .unwrap();
    let worker_tok = match worker_acq {
        PreflightOutcome::Acquired { fencing_token } => fencing_token,
        other => panic!("expected worker lease acquire, got {other:?}"),
    };
    assert_eq!(
        redis
            .finalize_terminal_cas(
                "job_t0_hot",
                "acme",
                "idem_job_t0_hot",
                "worker-0",
                worker_tok,
                "COMPLETED",
                3600
            )
            .await
            .unwrap(),
        FinalizeOutcome::Committed
    );

    // Node A commits 500ms Paxos LWT watermark to ScyllaDB shard_progress (token = 1)
    let (committed, rejected) = node_a.dispatcher.flush_watermarks().await.unwrap();
    assert_eq!(committed, 1);
    assert_eq!(rejected, 0);
    let prog = store.get_shard_progress("acme", shard_id).await.unwrap().unwrap();
    assert_eq!(prog.lease_fencing_token, 1);
    assert_eq!(prog.last_dispatched_job_id, "job_rec_hot");

    // -------------------------------------------------------------------------
    // STAGE 5: Node A Crash (>1.5s HB) -> Failover (τ: 1->2) -> Rehydration +
    //          Redis Pre-Filter + Overdue Catch-Up + Zombie Fencing
    // -------------------------------------------------------------------------
    let crash_now_ms = base_now_ms + 10_000;

    // Populate ScyllaDB with Vulnerability Window & Future Zone rows after Node A's watermark:
    // 1. Already completed in Redis -> must be SKIPPED by pre-filter
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_vuln_done",
            "acme",
            PriorityTier::Tier1,
            base_now_ms + 5_000,
            IngestMode::ActivePush,
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();
    let done_tok = match redis
        .preflight_and_acquire("job_vuln_done", "acme", "idem_job_vuln_done", "w-1", 5_000)
        .await
        .unwrap()
    {
        PreflightOutcome::Acquired { fencing_token } => fencing_token,
        _ => panic!("expected acquire"),
    };
    redis
        .finalize_terminal_cas(
            "job_vuln_done",
            "acme",
            "idem_job_vuln_done",
            "w-1",
            done_tok,
            "COMPLETED",
            3600,
        )
        .await
        .unwrap();

    // 2. Cancelled tombstone in Redis -> must be SKIPPED by pre-filter
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_vuln_cancelled",
            "acme",
            PriorityTier::Tier1,
            base_now_ms + 6_000,
            IngestMode::ActivePush,
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();
    redis.mark_cancelled("acme", "job_vuln_cancelled");

    // 3. Active Worker Lease in Redis -> must be SKIPPED by pre-filter
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_vuln_active_lease",
            "acme",
            PriorityTier::Tier1,
            base_now_ms + 7_000,
            IngestMode::ActivePush,
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();
    let _ = redis
        .preflight_and_acquire(
            "job_vuln_active_lease",
            "acme",
            "idem_job_vuln_active_lease",
            "w-2",
            5_000,
        )
        .await
        .unwrap();

    // 4. Missed Overdue job (Clear in Redis, scheduled <= crash_now_ms) -> IMMEDIATE CATCH-UP!
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_vuln_overdue",
            "acme",
            PriorityTier::Tier0,
            base_now_ms + 8_000,
            IngestMode::ActivePush, // Note: Recovery MUST reload ACTIVE_PUSH rows!
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();

    // 5. Future Zone job (> crash_now_ms + 10s) -> loaded directly into Wheel
    let future_job_ts = crash_now_ms + 30_000;
    store
        .upsert_scheduled_job(mk_row(
            shard_id,
            "job_future_zone",
            "acme",
            PriorityTier::Tier1,
            future_job_ts,
            IngestMode::ColdScan,
            "SCHEDULED",
            false,
        ))
        .await
        .unwrap();

    // Node B keeps heartbeating while Node A misses > 1,500ms -> Coordinator fails over Shard 42!
    assert!(coord.record_heartbeat(
        HeartbeatRequest {
            node_id: "sched-b".to_string(),
            cpu_utilization: 0.2,
            ram_utilization: 0.2,
            owned_shards: vec![],
        },
        2_600
    ));
    let failed_over = coord.sweep_dead_nodes(2_600).await.unwrap();
    assert_eq!(failed_over.len(), 1);
    assert_eq!(failed_over[0].owner_node_id, "sched-b");
    assert_eq!(failed_over[0].owner_az, "us-central1-b");
    assert_eq!(failed_over[0].fencing_token, 2);

    // Delta-xDS pushed immediately to Envoy
    let xds_d2 = xds_rx.recv().await.unwrap();
    assert_eq!(xds_d2.upserted[0].owner_node_id, "sched-b");
    assert_eq!(xds_d2.upserted[0].fencing_token, 2);

    // Node B runs <2s crash-recovery rehydration
    let rehyd = node_b
        .rehydrate_shard_after_failover(shard_id, 2, crash_now_ms, 3_600_000)
        .await
        .unwrap();
    assert_eq!(rehyd.skipped_terminal_or_active_lease, 2); // job_vuln_done + job_vuln_active_lease
    assert_eq!(rehyd.skipped_cancelled, 2); // job_vuln_cancelled + job_band4_cancelled
    assert_eq!(rehyd.overdue_dispatched, 1); // job_vuln_overdue fired immediately!

    // Confirm overdue catch-up message carried fencing token = 2
    let tier0_after = kafka.messages_for_topic("jobs.dispatch.tier0");
    assert_eq!(tier0_after.len(), 2);
    assert_eq!(
        tier0_after[1].headers.get(HEADER_SHARD_FENCING_TOKEN),
        Some(&"2".to_string())
    );

    // Node B commits watermark with token = 2
    let (b_comm, b_rej) = node_b.dispatcher.flush_watermarks().await.unwrap();
    assert_eq!(b_comm, 1);
    assert_eq!(b_rej, 0);

    // ZOMBIE DEFENSE 1: Zombie Node A attempts stale LWT watermark with token = 1 -> REJECTED & self-revoked!
    node_a
        .dispatcher
        .dispatch_single(
            &scheduler_node::wheel::StagedTask {
                virtual_shard_id: shard_id,
                is_recurring: false,
                envelope: mk_envelope("job_zombie_attempt", "acme", PriorityTier::Tier2, crash_now_ms),
            },
            1,
        )
        .await
        .unwrap();
    let (z_comm, z_rej) = node_a.dispatcher.flush_watermarks().await.unwrap();
    assert_eq!(z_comm, 0);
    assert_eq!(z_rej, 1);
    assert_eq!(
        node_a.shard_table.get(shard_id).unwrap().state,
        ShardState::Revoked
    );

    // ZOMBIE DEFENSE 2: Monotonic 1,500ms watchdog self-revokes any remaining shards on partition
    node_a
        .shard_table
        .assign_shard(99, 1, ShardState::Active);
    node_a
        .shard_table
        .backdate_heartbeat_ack_for_test(Duration::from_millis(2_000));
    assert_eq!(node_a.shard_table.enforce_watchdog(), vec![99]);

    // -------------------------------------------------------------------------
    // STAGE 6: Graceful Maintenance Handoff (PrepareHandoff + drain_node -> τ = 3)
    // -------------------------------------------------------------------------
    let node_c = SchedulerNode::new(
        "sched-c",
        "us-central1-c",
        store.clone(),
        redis.clone(),
        kafka.clone(),
        Duration::from_millis(1_500),
        10,
        10,
    );
    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-c".to_string(),
            availability_zone: "us-central1-c".to_string(),
            grpc_endpoint: "http://sched-c:50051".to_string(),
            max_shards_capacity: 50,
        },
        3_000,
    );

    // Node B gracefully drains Shard 42, then Coordinator migrates to Node C (τ = 3)
    let _ = node_b.prepare_handoff(shard_id, crash_now_ms + 1_000).await.unwrap();
    assert_eq!(
        node_b.shard_table.get(shard_id).unwrap().state,
        ShardState::Revoked
    );

    let migrated = coord.drain_node("sched-b").await.unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(migrated[0].owner_node_id, "sched-c");
    assert_eq!(migrated[0].fencing_token, 3);

    // Node C rehydrates Shard 42 with τ = 3 and fires job_future_zone on schedule!
    let _ = node_c
        .rehydrate_shard_after_failover(shard_id, 3, crash_now_ms + 2_000, 3_600_000)
        .await
        .unwrap();
    let final_tick = node_c.tick_dispatch(future_job_ts + 500).await.unwrap();
    assert!(final_tick.dispatched_count >= 1);

    let tier1_msgs = kafka.messages_for_topic("jobs.dispatch.tier1");
    assert!(tier1_msgs.iter().any(|m| {
        m.headers.get(HEADER_SHARD_FENCING_TOKEN) == Some(&"3".to_string())
            && String::from_utf8_lossy(&m.payload).contains("job_future_zone")
    }));
}
