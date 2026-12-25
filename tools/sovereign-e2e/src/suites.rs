//! Live 5-Region (3 US + 2 EU) Sovereign End-to-End Functional Test Suites.
//!
//! Runs against real Kubernetes pods over native `tonic` gRPC (`ingress-service:50050`,
//! `scheduler-node:50051`, `scheduler-coordinator:50052` + `:18000` Delta-xDS,
//! `recurring-engine:50053`), real Envoy Geo-LB (`:8088`), real regional Envoy v3
//! Shard-Routers (`:15001`), real ScyllaDB 2026.2, real Redis 7.4 Clusters, real Dual Kafka
//! 3.8 KRaft, and real MinIO/S3 — with zero `InMemoryTest*` doubles.

use crate::topology::{RegionEndpoints, SovereignTopology};
use anyhow::{bail, Context, Result};
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::job_scheduler_service_client::JobSchedulerServiceClient;
use proto_gen::scheduler::v1::recurring_schedule_service_client::RecurringScheduleServiceClient;
use proto_gen::scheduler::v1::xds_inspection_service_client::XdsInspectionServiceClient;
use redis_kit::{EdgeStore, LeaseStore, RecoveryPrefilterStatus, RedisEdgeStore, RedisLeaseStore};
use scylla_kit::{ScheduledJobRow, ScyllaShardStore, ShardStore};
use serde_json::Value;
use std::time::Duration;
use tonic::metadata::MetadataValue;
use tonic::Request;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;
use tracing::info;
use uuid::Uuid;

/// Shared HTTP (for `ops-dashboard` / Envoy admin) + topology context for all live E2E suites.
pub struct E2eContext {
    pub topo: SovereignTopology,
    pub http: reqwest::Client,
    pub run_id: String,
}

impl E2eContext {
    pub fn new(topo: SovereignTopology) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            topo,
            http,
            run_id: Uuid::now_v7().to_string()[..8].to_string(),
        })
    }

    /// Helper: builds a protobuf `SubmitJobItem` for gRPC `JobSchedulerService/BatchSubmitJobs`.
    pub fn sample_grpc_job(
        idempotency_key: &str,
        tier: pb::PriorityTier,
        scheduled_epoch_ms: i64,
        payload_bytes: Vec<u8>,
    ) -> pb::SubmitJobItem {
        pb::SubmitJobItem {
            idempotency_key: idempotency_key.to_string(),
            job_type: "e2e_webhook".to_string(),
            scheduled_epoch_ms,
            deadline_epoch_ms: 0,
            priority_tier: tier as i32,
            execution_target: Some(pb::ExecutionTarget {
                invocation_type: pb::InvocationType::HttpWebhook as i32,
                target_endpoint: "http://httpbin.org/post".to_string(),
                http_method: "POST".to_string(),
                grpc_service: String::new(),
                grpc_method: String::new(),
                auth_provider: String::new(),
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: String::new(),
            }),
            payload_descriptor: Some(pb::PayloadDescriptor {
                inline_payload: payload_bytes,
                claim_check_uri: String::new(),
                content_type: "application/json".to_string(),
            }),
            retry_policy: None,
            is_recurring: false,
            parent_job_id: String::new(),
        }
    }

    async fn check_grpc_health(name: &str, region: &str, url: &str) -> Result<()> {
        let channel = tonic::transport::Endpoint::from_shared(url.to_string())?
            .connect()
            .await
            .with_context(|| format!("gRPC connect failed for {name} in {region} ({url})"))?;
        let mut client = HealthClient::new(channel);
        let resp = client
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .with_context(|| format!("gRPC health check failed for {name} in {region} ({url})"))?
            .into_inner();
        if resp.status != 1 {
            bail!("{name} in {region} gRPC health status={} (expected SERVING=1)", resp.status);
        }
        Ok(())
    }
}

/// E2E-1: Verifies all 5 regional stacks (3 US + 2 EU) + Envoy Geo-LB are healthy over native gRPC,
/// routes US & EU traffic strictly inside their jurisdictions, and proves zero cross-border ScyllaDB leakage.
pub async fn e2e_1_five_region_health_and_sovereignty(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-1: 5-Region Health & Hard Data Sovereignty (gRPC) ===");

    for r in ctx.topo.all_regions() {
        for (name, url) in [
            ("ingress-service", &r.ingress_url),
            ("scheduler-coordinator", &r.coordinator_control_url),
            ("scheduler-node", &r.scheduler_node_url),
            ("recurring-engine", &r.recurring_engine_url),
        ] {
            E2eContext::check_grpc_health(name, &r.region, url).await?;
        }
        for (name, url) in [
            ("ops-dashboard", format!("{}/healthz", r.ops_dashboard_url)),
            ("envoy-shard-router", format!("{}/ready", r.envoy_shard_router_admin_url)),
        ] {
            let resp = ctx
                .http
                .get(&url)
                .send()
                .await
                .with_context(|| format!("HTTP health check failed for {name} in {}", r.region))?;
            if !resp.status().is_success() {
                bail!("{name} in {} returned HTTP {}", r.region, resp.status());
            }
        }
        info!(region = %r.region, jurisdiction = %r.jurisdiction, "all 6 regional services healthy");
    }

    // Submit a US Band-3 job through Sovereign Envoy Geo-LB over gRPC.
    let now_ms = Utc::now().timestamp_millis();
    let mut geo_client = JobSchedulerServiceClient::connect(ctx.topo.geo_lb_url.clone()).await?;

    let mut us_req = Request::new(pb::BatchSubmitJobsRequest {
        tenant_id: "us-fintech".to_string(),
        jobs: vec![E2eContext::sample_grpc_job(
            &format!("e2e1-us-{}", ctx.run_id),
            pb::PriorityTier::PriorityTier1,
            now_ms + 30_000,
            b"us-payload".to_vec(),
        )],
    });
    us_req
        .metadata_mut()
        .insert("x-client-jurisdiction", MetadataValue::from_static("us"));
    let us_resp = geo_client.batch_submit_jobs(us_req).await?;
    let us_hdr = us_resp
        .metadata()
        .get("x-sovereign-jurisdiction")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if us_hdr != "US" {
        bail!("expected x-sovereign-jurisdiction=US, got '{us_hdr}'");
    }
    let us_res = &us_resp.into_inner().results[0];
    let us_job_id = us_res.job_id.clone();
    let us_shard = us_res.virtual_shard_id;

    // Submit an EU Band-3 job through Sovereign Envoy Geo-LB over gRPC.
    let mut eu_req = Request::new(pb::BatchSubmitJobsRequest {
        tenant_id: "eu-bank".to_string(),
        jobs: vec![E2eContext::sample_grpc_job(
            &format!("e2e1-eu-{}", ctx.run_id),
            pb::PriorityTier::PriorityTier1,
            now_ms + 30_000,
            b"eu-gdpr-payload".to_vec(),
        )],
    });
    eu_req
        .metadata_mut()
        .insert("x-client-jurisdiction", MetadataValue::from_static("eu"));
    let eu_resp = geo_client.batch_submit_jobs(eu_req).await?;
    let eu_hdr = eu_resp
        .metadata()
        .get("x-sovereign-jurisdiction")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if eu_hdr != "EU" {
        bail!("expected x-sovereign-jurisdiction=EU, got '{eu_hdr}'");
    }
    let eu_res = &eu_resp.into_inner().results[0];
    let eu_job_id = eu_res.job_id.clone();
    let eu_shard = eu_res.virtual_shard_id;

    // Verify zero cross-border ScyllaDB leakage across all 5 regions.
    let bucket = ScheduledJobRow::time_bucket_for_ms(now_ms + 30_000);
    for us_r in &ctx.topo.us_regions {
        let store = ScyllaShardStore::connect(&[us_r.scylla_contact_point.clone()]).await?;
        let page = store
            .scan_frontier_page("eu-bank", bucket, eu_shard, now_ms, now_ms + 120_000, 100, None)
            .await?;
        if page.rows.iter().any(|r| r.job_id == eu_job_id) {
            bail!("SOVEREIGNTY BREACH: EU job {eu_job_id} found in US region {}", us_r.region);
        }
    }
    for eu_r in &ctx.topo.eu_regions {
        let store = ScyllaShardStore::connect(&[eu_r.scylla_contact_point.clone()]).await?;
        let page = store
            .scan_frontier_page("us-fintech", bucket, us_shard, now_ms, now_ms + 120_000, 100, None)
            .await?;
        if page.rows.iter().any(|r| r.job_id == us_job_id) {
            bail!("SOVEREIGNTY BREACH: US job {us_job_id} found in EU region {}", eu_r.region);
        }
    }

    info!(%us_job_id, %eu_job_id, "E2E-1 passed");
    Ok(())
}

/// E2E-2: Verifies Coordinator's gRPC Delta-xDS (`:18000`) and real Envoy v3 Shard-Router (`:15001`)
/// convergence in both US and EU.
pub async fn e2e_2_envoy_v3_xds_shard_router(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-2: Live Envoy v3 gRPC Delta-xDS Shard-Router ===");

    for region in [&ctx.topo.us_regions[0], &ctx.topo.eu_regions[0]] {
        let mut xds_client =
            XdsInspectionServiceClient::connect(region.coordinator_xds_url.clone()).await?;
        let snap = xds_client
            .get_snapshot(pb::GetXdsSnapshotRequest {})
            .await?
            .into_inner();
        info!(region = %region.region, version = snap.version, routes = snap.routes.len(), "gRPC xDS snapshot fetched");

        let dump = ctx
            .http
            .get(format!("{}/config_dump", region.envoy_shard_router_admin_url))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        if !dump.contains("scheduler_shard_routes") {
            bail!(
                "envoy-shard-router in {} did not converge on gRPC Delta-xDS scheduler_shard_routes",
                region.region
            );
        }
    }

    info!("E2E-2 passed");
    Ok(())
}

/// E2E-3: Verifies 4-Band Routing, >2KB S3 Claim-Check, Edge Redis Dedup, and ScyllaDB bypass for Band 1/2.
pub async fn e2e_3_four_band_storage_hops_claim_check_security_and_dedup(
    ctx: &E2eContext,
) -> Result<()> {
    info!("=== E2E-3: 4-Band Routing, S3 Claim-Check & Edge Redis Dedup (gRPC) ===");

    for region in [&ctx.topo.us_regions[0], &ctx.topo.eu_regions[0]] {
        verify_four_bands_in_region(ctx, region).await?;
    }

    info!("E2E-3 passed");
    Ok(())
}

async fn verify_four_bands_in_region(ctx: &E2eContext, region: &RegionEndpoints) -> Result<()> {
    let now_ms = Utc::now().timestamp_millis();
    let tenant = format!("tenant-{}", region.jurisdiction);
    let large_payload = vec![b'X'; 3_072]; // > 2KB -> S3/MinIO Claim-Check

    let idemp_b1 = format!("e2e3-b1-{}-{}", region.region, ctx.run_id);
    let idemp_b2 = format!("e2e3-b2-{}-{}", region.region, ctx.run_id);
    let idemp_b3 = format!("e2e3-b3-{}-{}", region.region, ctx.run_id);
    let idemp_b4 = format!("e2e3-b4-{}-{}", region.region, ctx.run_id);

    let batch = vec![
        E2eContext::sample_grpc_job(&idemp_b1, pb::PriorityTier::PriorityTier0, now_ms + 200, b"b1".to_vec()),
        E2eContext::sample_grpc_job(&idemp_b2, pb::PriorityTier::PriorityTier1, now_ms + 5_000, b"b2".to_vec()),
        E2eContext::sample_grpc_job(&idemp_b3, pb::PriorityTier::PriorityTier1, now_ms + 20_000, large_payload),
        E2eContext::sample_grpc_job(&idemp_b4, pb::PriorityTier::PriorityTier2, now_ms + 2_700_000, b"b4".to_vec()),
    ];

    let mut client = JobSchedulerServiceClient::connect(region.ingress_url.clone()).await?;
    let resp = client
        .batch_submit_jobs(pb::BatchSubmitJobsRequest {
            tenant_id: tenant.clone(),
            jobs: batch,
        })
        .await?
        .into_inner();
    if resp.results.len() != 4 {
        bail!("expected 4 results, got {}", resp.results.len());
    }

    let b1 = &resp.results[0];
    let b2 = &resp.results[1];
    let b3 = &resp.results[2];
    let b4 = &resp.results[3];

    if !b1.job_id.starts_with("job_") {
        bail!("expected server-minted job_ UUIDv7, got '{}'", b1.job_id);
    }
    if b3.claim_check_uri.is_empty() {
        bail!("expected >2KB Band 3 job to offload to S3/MinIO Claim-Check");
    }

    // Replay Band 1 item -> Edge Redis idempotency must deduplicate to exact same job_id.
    let replay = client
        .batch_submit_jobs(pb::BatchSubmitJobsRequest {
            tenant_id: tenant.clone(),
            jobs: vec![E2eContext::sample_grpc_job(
                &idemp_b1,
                pb::PriorityTier::PriorityTier0,
                now_ms + 200,
                b"b1".to_vec(),
            )],
        })
        .await?
        .into_inner();
    if !replay.results[0].deduplicated || replay.results[0].job_id != b1.job_id {
        bail!("Edge Redis idempotency failed on replay in {}", region.region);
    }

    // Verify Edge Redis contains Band 1 raw status.
    let edge_redis = RedisEdgeStore::connect(&region.edge_redis_url).await?;
    let (_, was_dup) = edge_redis
        .claim_or_get_idempotency(&tenant, &idemp_b1, "probe", 60)
        .await?;
    if !was_dup {
        bail!("expected Edge Redis idempotency key to exist in {}", region.region);
    }

    // Verify ScyllaDB (polling briefly for async `buffered-ingestion-consumer` drain from `jobs.ingress.buffered`):
    // Band 3 & Band 4 persisted, while Band 1 & Band 2 bypassed ScyllaDB completely.
    let store = ScyllaShardStore::connect(&[region.scylla_contact_point.clone()]).await?;
    let bucket_now = ScheduledJobRow::time_bucket_for_ms(now_ms + 20_000);
    let bucket_b4 = ScheduledJobRow::time_bucket_for_ms(now_ms + 2_700_000);
    let mut b3_found = false;
    let mut b4_found = false;
    for _ in 0..25 {
        if !b3_found {
            let page_b3 = store
                .scan_frontier_page(&tenant, bucket_now, b3.virtual_shard_id, now_ms, now_ms + 120_000, 100, None)
                .await?;
            b3_found = page_b3.rows.iter().any(|r| r.job_id == b3.job_id);
        }
        if !b4_found {
            let page_b4 = store
                .scan_frontier_page(&tenant, bucket_b4, b4.virtual_shard_id, now_ms + 2_600_000, now_ms + 2_800_000, 100, None)
                .await?;
            b4_found = page_b4.rows.iter().any(|r| r.job_id == b4.job_id);
        }
        if b3_found && b4_found {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    if !b3_found {
        bail!("Band 3 job {} missing from ScyllaDB in {}", b3.job_id, region.region);
    }
    if !b4_found {
        bail!("Band 4 job {} missing from ScyllaDB in {}", b4.job_id, region.region);
    }
    let page_b1 = store
        .scan_frontier_page(&tenant, bucket_now, b1.virtual_shard_id, now_ms - 5_000, now_ms + 60_000, 100, None)
        .await?;
    if page_b1.rows.iter().any(|r| r.job_id == b1.job_id) {
        bail!("Band 1 job {} should have bypassed ScyllaDB!", b1.job_id);
    }
    let page_b2 = store
        .scan_frontier_page(&tenant, bucket_now, b2.virtual_shard_id, now_ms - 5_000, now_ms + 60_000, 100, None)
        .await?;
    if page_b2.rows.iter().any(|r| r.job_id == b2.job_id) {
        bail!("Band 2 job {} should have bypassed ScyllaDB!", b2.job_id);
    }

    // Verify gRPC `JobSchedulerService/GetJobStatus` (Section 14.2 3-tier waterfall on ingress-service)
    // across Band 1 (Edge/Idemp Redis) and Band 4 (Edge Redis / ScyllaDB job_lookup).
    for jid in [&b1.job_id, &b3.job_id, &b4.job_id] {
        let gs = client
            .get_job_status(pb::GetJobStatusRequest {
                tenant_id: tenant.clone(),
                job_id: jid.clone(),
            })
            .await?
            .into_inner();
        if gs.job_id != *jid {
            bail!("gRPC GetJobStatus job_id mismatch: expected {jid}, got {}", gs.job_id);
        }
    }

    // Verify `ops-dashboard` 4-tier waterfall endpoint (`GET /api/v1/jobs/:tenant_id/:job_id`).
    let dash_url = format!("{}/api/v1/jobs/{}/{}", region.ops_dashboard_url, tenant, b4.job_id);
    let dash_resp = ctx.http.get(&dash_url).send().await?;
    if !dash_resp.status().is_success() {
        bail!("ops-dashboard GetJobStatus {dash_url} returned HTTP {}", dash_resp.status());
    }
    let dash_json: Value = dash_resp.json().await?;
    let resolved_from = dash_json["resolved_from"].as_str().unwrap_or("");
    if !matches!(
        resolved_from,
        "scheduler-idemp-redis" | "scheduler-edge-redis" | "scylla-job-lookup"
    ) {
        bail!("expected live storage tier in resolved_from for {}, got '{resolved_from}'", b4.job_id);
    }

    Ok(())
}

/// E2E-4: Verifies 4-Phase Distributed Cancellation over gRPC (Redis tombstone + ScyllaDB CANCELLED).
pub async fn e2e_4_four_phase_cancellation(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-4: 4-Phase Distributed Cancellation (gRPC) ===");

    let region = &ctx.topo.us_regions[0];
    let now_ms = Utc::now().timestamp_millis();
    let tenant = "us-cancel-test";
    let idemp = format!("e2e4-cancel-{}", ctx.run_id);

    let mut client = JobSchedulerServiceClient::connect(region.ingress_url.clone()).await?;
    let sub = client
        .batch_submit_jobs(pb::BatchSubmitJobsRequest {
            tenant_id: tenant.to_string(),
            jobs: vec![E2eContext::sample_grpc_job(
                &idemp,
                pb::PriorityTier::PriorityTier1,
                now_ms + 45_000,
                b"cancel-me".to_vec(),
            )],
        })
        .await?
        .into_inner();
    let job_id = sub.results[0].job_id.clone();
    let shard = sub.results[0].virtual_shard_id;

    // Wait briefly for `buffered-ingestion-consumer` to persist the Band 3 row to ScyllaDB before cancelling.
    let store = ScyllaShardStore::connect(&[region.scylla_contact_point.clone()]).await?;
    for _ in 0..25 {
        if store.lookup_job(tenant, &job_id).await?.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let cancel = client
        .cancel_job(pb::CancelJobRequest {
            tenant_id: tenant.to_string(),
            job_id: job_id.clone(),
        })
        .await?
        .into_inner();
    if !cancel.phase1_redis_tombstoned || !cancel.phase2_scylla_cancelled {
        bail!("expected Phase 1 & Phase 2 cancellation to succeed: {cancel:?}");
    }

    // Verify real Redis tombstone.
    let redis = RedisLeaseStore::connect(&region.idemp_redis_url).await?;
    let status = redis.check_recovery_prefilter(&job_id, tenant, &idemp).await?;
    if status != RecoveryPrefilterStatus::Cancelled {
        bail!("expected Redis Cancelled tombstone, got {status:?}");
    }

    // Verify real ScyllaDB status == CANCELLED.
    let bucket = ScheduledJobRow::time_bucket_for_ms(now_ms + 45_000);
    let page = store
        .scan_frontier_page(tenant, bucket, shard, now_ms, now_ms + 120_000, 100, None)
        .await?;
    let row = page
        .rows
        .iter()
        .find(|r| r.job_id == job_id)
        .context("cancelled job not found in ScyllaDB")?;
    if row.job_status != "CANCELLED" {
        bail!("expected ScyllaDB job_status=CANCELLED, got {}", row.job_status);
    }

    // Verify both gRPC `GetJobStatus` and `ops-dashboard` 4-tier waterfall resolve Tier 1 CANCELLED.
    let gs = client
        .get_job_status(pb::GetJobStatusRequest {
            tenant_id: tenant.to_string(),
            job_id: job_id.clone(),
        })
        .await?
        .into_inner();
    if gs.state != pb::JobLifecycleState::Cancelled as i32 {
        bail!("expected gRPC GetJobStatus CANCELLED, got state={}", gs.state);
    }
    let dash_url = format!("{}/api/v1/jobs/{}/{}", region.ops_dashboard_url, tenant, job_id);
    let dash_json: Value = ctx.http.get(&dash_url).send().await?.json().await?;
    if dash_json["current_state"].as_str() != Some("CANCELLED")
        || dash_json["resolved_from"].as_str() != Some("scheduler-idemp-redis")
    {
        bail!("expected ops-dashboard Tier 1 CANCELLED from scheduler-idemp-redis, got {dash_json}");
    }

    info!(%job_id, "E2E-4 passed");
    Ok(())
}

/// E2E-5: Verifies Recurring Engine gRPC lifecycle, ScyllaDB persistence, and server-side UUIDv5 projection.
pub async fn e2e_5_recurring_engine_uuidv5_and_persistence(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-5: Recurring Engine UUIDv5 Projection & ScyllaDB Persistence (gRPC) ===");

    let region = &ctx.topo.eu_regions[0];
    let sched_id = format!("sched-e2e5-{}", ctx.run_id);

    let mut rec_client =
        RecurringScheduleServiceClient::connect(region.recurring_engine_url.clone()).await?;
    let created = rec_client
        .create_schedule(pb::CreateScheduleRequest {
            schedule: Some(pb::RecurringSchedule {
                schedule_id: sched_id.clone(),
                tenant_id: "eu-cron".to_string(),
                schedule_expr: "every:60s".to_string(),
                priority_tier: pb::PriorityTier::PriorityTier1 as i32,
                execution_target: Some(pb::ExecutionTarget {
                    invocation_type: pb::InvocationType::HttpWebhook as i32,
                    target_endpoint: "http://httpbin.org/post".to_string(),
                    http_method: "POST".to_string(),
                    grpc_service: String::new(),
                    grpc_method: String::new(),
                    auth_provider: String::new(),
                    timeout_ms: 5_000,
                    heartbeat_cadence_ms: 1_500,
                    event_schema: String::new(),
                }),
                payload_bytes: b"cron-tick".to_vec(),
                retry_policy: None,
                overlap_policy: "SKIP".to_string(),
                misfire_policy: "FIRE_ONE".to_string(),
                max_runs: 10,
                end_epoch_ms: 0,
                runs_projected: 0,
                status: "ACTIVE".to_string(),
                last_projected_epoch_ms: 0,
                active_child_job_id: String::new(),
            }),
        })
        .await?
        .into_inner();

    if created.projected.is_empty() || !created.projected[0].job_id.starts_with("job_rec_") {
        bail!("expected deterministic job_rec_<uuidv5> child projection: {:?}", created.projected);
    }

    // Verify durable persistence in real ScyllaDB `scheduler_strong.recurring_job_definitions`.
    let store = ScyllaShardStore::connect(&[region.scylla_contact_point.clone()]).await?;
    let defs = store.list_recurring_definitions().await?;
    if !defs.iter().any(|d| d.schedule_id == sched_id) {
        bail!("schedule {sched_id} missing from ScyllaDB recurring_job_definitions");
    }

    // Pause & cancel series via gRPC.
    let paused = rec_client
        .pause_schedule(pb::ScheduleIdRequest {
            schedule_id: sched_id.clone(),
        })
        .await?
        .into_inner();
    if paused.schedule.as_ref().map(|s| s.status.as_str()) != Some("PAUSED") {
        bail!("expected PAUSED status");
    }
    let _ = rec_client
        .cancel_schedule_series(pb::ScheduleIdRequest {
            schedule_id: sched_id.clone(),
        })
        .await?;

    info!(%sched_id, "E2E-5 passed");
    Ok(())
}

/// E2E-6: Verifies decoupled `ops-dashboard` browser/JSON read APIs across US and EU regions.
pub async fn e2e_6_ops_dashboard_apis_and_regional_isolation(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-6: Ops Dashboard Read APIs & Regional Isolation ===");

    for region in [&ctx.topo.us_regions[0], &ctx.topo.eu_regions[0]] {
        for path in [
            "/api/v1/jobs",
            "/api/v1/jobs?tenant_id=us-cancel-test&tier=tier1",
            "/api/v1/analytics/summary",
            "/api/v1/analytics/slos",
            "/api/v1/cluster/topology",
            "/api/v1/dlq",
            "/api/v1/dlq?fingerprint=HTTP_400",
        ] {
            let url = format!("{}{path}", region.ops_dashboard_url);
            let resp = ctx.http.get(&url).send().await?;
            if !resp.status().is_success() {
                bail!("ops-dashboard {url} returned HTTP {}", resp.status());
            }
            let _: Value = resp.json().await?;
        }
    }

    // Verify DLQ simulate -> filtered list -> BatchSubmitJobs replay with rotated idempotency_key.
    let us = &ctx.topo.us_regions[0];
    let sim_resp = ctx
        .http
        .post(format!("{}/api/v1/dlq/simulate", us.ops_dashboard_url))
        .send()
        .await?;
    if !sim_resp.status().is_success() {
        bail!("ops-dashboard DLQ simulate returned HTTP {}", sim_resp.status());
    }
    let sim_json: Value = sim_resp.json().await?;
    if let Some(dlq_job_id) = sim_json["job_id"].as_str() {
        let rep_resp = ctx
            .http
            .post(format!("{}/api/v1/dlq/{dlq_job_id}/replay", us.ops_dashboard_url))
            .send()
            .await?;
        if !rep_resp.status().is_success() {
            bail!("ops-dashboard DLQ replay for {dlq_job_id} returned HTTP {}", rep_resp.status());
        }
        let rep_json: Value = rep_resp.json().await?;
        let replayed = &rep_json["replayed"];
        if replayed["retry_count"].as_u64() != Some(0)
            || !replayed["idempotency_key"]
                .as_str()
                .unwrap_or("")
                .contains(":replay:")
            || replayed["parent_job_id"].as_str() != Some(dlq_job_id)
        {
            bail!("unexpected DLQ replay payload: {rep_json}");
        }
    }

    info!("E2E-6 passed");
    Ok(())
}

/// E2E-7: Sovereign Geo-LB Failover probe (--chaos).
pub async fn e2e_7_sovereign_regional_failover_check(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-7: Sovereign Geo-LB Failover Probe ===");

    for (jur, expected) in [("us", "US"), ("eu", "EU")] {
        let resp = ctx
            .http
            .get(format!("{}/api/v1/analytics/summary", ctx.topo.geo_lb_url))
            .header("x-client-jurisdiction", jur)
            .send()
            .await?;
        if !resp.status().is_success() {
            bail!("Geo-LB failover probe for {jur} returned HTTP {}", resp.status());
        }
        let hdr = resp
            .headers()
            .get("x-sovereign-jurisdiction")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if hdr != expected {
            bail!("expected x-sovereign-jurisdiction={expected}, got '{hdr}'");
        }
    }

    info!("E2E-7 passed");
    Ok(())
}
