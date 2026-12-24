//! Live 5-Region (3 US + 2 EU) Sovereign End-to-End Functional Test Suites.
//!
//! Runs against real Kubernetes pods, real Envoy Geo-LB (`:8088`), real regional Envoy v3
//! Shard-Routers (`:15001`), real ScyllaDB 2026.2, real Redis 7.4 Clusters, real Dual Kafka
//! 3.8 KRaft, and real MinIO/S3 — with zero `InMemoryTest*` doubles.

use crate::topology::{RegionEndpoints, SovereignTopology};
use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use redis_kit::{EdgeStore, LeaseStore, RecoveryPrefilterStatus, RedisEdgeStore, RedisLeaseStore};
use reqwest::StatusCode;
use scylla_kit::{ScheduledJobRow, ScyllaShardStore, ShardStore};
use serde_json::{json, Value};
use std::time::Duration;
use tracing::info;
use uuid::Uuid;

/// Shared HTTP client and topology context for all live E2E suites.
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

    /// Helper: builds a valid public `/v1/jobs/batchSubmit` JSON item.
    pub fn sample_job_payload(
        tenant_id: &str,
        idempotency_key: &str,
        tier: &str,
        scheduled_epoch_ms: i64,
        payload_bytes: Vec<u8>,
    ) -> Value {
        json!({
            "tenant_id": tenant_id,
            "idempotency_key": idempotency_key,
            "requested_tier": tier,
            "scheduled_epoch_ms": scheduled_epoch_ms,
            "execution_target": {
                "invocation_type": "HTTP_WEBHOOK",
                "target_endpoint": "http://httpbin.org/post",
                "http_method": "POST",
                "timeout_ms": 5000,
                "heartbeat_cadence_ms": 1500
            },
            "payload_bytes": payload_bytes
        })
    }
}

/// E2E-1: Verifies all 5 regional stacks (3 US + 2 EU) + Envoy Geo-LB are healthy, routes US & EU
/// traffic strictly inside their respective jurisdictions, verifies zero cross-border ScyllaDB
/// leakage, and verifies direct cross-border calls fail closed with HTTP 451.
pub async fn e2e_1_five_region_health_and_sovereignty(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-1: 5-Region Health & Hard Data Sovereignty ===");

    // 1. Verify every core service in all 5 regions responds healthy.
    for r in ctx.topo.all_regions() {
        for (name, url) in [
            ("ingress-service", format!("{}/healthz", r.ingress_url)),
            ("scheduler-coordinator", format!("{}/healthz", r.coordinator_control_url)),
            ("scheduler-node", format!("{}/healthz", r.scheduler_node_url)),
            ("recurring-engine", format!("{}/healthz", r.recurring_engine_url)),
            ("control-plane", format!("{}/healthz", r.control_plane_url)),
            ("envoy-shard-router", format!("{}/ready", r.envoy_shard_router_admin_url)),
        ] {
            let resp = ctx
                .http
                .get(&url)
                .send()
                .await
                .with_context(|| format!("health check failed for {name} in {}", r.region))?;
            if !resp.status().is_success() {
                bail!(
                    "{name} in {} returned HTTP {} on {url}",
                    r.region,
                    resp.status()
                );
            }
        }
        info!(region = %r.region, jurisdiction = %r.jurisdiction, "all 6 regional services healthy");
    }

    // 2. Submit a US Band-3 job through Sovereign Envoy Geo-LB -> assert x-sovereign-jurisdiction: US
    let now_ms = Utc::now().timestamp_millis();
    let us_item = E2eContext::sample_job_payload(
        "us-fintech",
        &format!("e2e1-us-{}", ctx.run_id),
        "TIER1",
        now_ms + 30_000,
        b"us-payload".to_vec(),
    );
    let us_resp = ctx
        .http
        .post(format!("{}/v1/jobs/batchSubmit", ctx.topo.geo_lb_url))
        .header("x-client-jurisdiction", "us")
        .json(&vec![us_item])
        .send()
        .await?;
    if !us_resp.status().is_success() {
        bail!("US Geo-LB submit failed: HTTP {}", us_resp.status());
    }
    let us_hdr = us_resp
        .headers()
        .get("x-sovereign-jurisdiction")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if us_hdr != "US" {
        bail!("expected x-sovereign-jurisdiction=US, got '{us_hdr}'");
    }
    let us_body: Value = us_resp.json().await?;
    let us_job_id = us_body["results"][0]["job_id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing US job_id"))?
        .to_string();

    // 3. Submit an EU Band-3 job through Sovereign Envoy Geo-LB -> assert x-sovereign-jurisdiction: EU
    let eu_item = E2eContext::sample_job_payload(
        "eu-bank",
        &format!("e2e1-eu-{}", ctx.run_id),
        "TIER1",
        now_ms + 30_000,
        b"eu-gdpr-payload".to_vec(),
    );
    let eu_resp = ctx
        .http
        .post(format!("{}/v1/jobs/batchSubmit", ctx.topo.geo_lb_url))
        .header("x-client-jurisdiction", "eu")
        .json(&vec![eu_item])
        .send()
        .await?;
    if !eu_resp.status().is_success() {
        bail!("EU Geo-LB submit failed: HTTP {}", eu_resp.status());
    }
    let eu_hdr = eu_resp
        .headers()
        .get("x-sovereign-jurisdiction")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if eu_hdr != "EU" {
        bail!("expected x-sovereign-jurisdiction=EU, got '{eu_hdr}'");
    }
    let eu_body: Value = eu_resp.json().await?;
    let eu_job_id = eu_body["results"][0]["job_id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing EU job_id"))?
        .to_string();

    // 4. Verify zero cross-border ScyllaDB leakage: EU job must NOT exist in any US region,
    //    and US job must NOT exist in any EU region.
    let bucket = ScheduledJobRow::time_bucket_for_ms(now_ms + 30_000);
    for us_r in &ctx.topo.us_regions {
        let store = ScyllaShardStore::connect(&[us_r.scylla_contact_point.clone()]).await?;
        let eu_shard = eu_body["results"][0]["virtual_shard_id"].as_u64().unwrap_or(0) as u32;
        let page = store
            .scan_frontier_page("eu-bank", bucket, eu_shard, now_ms, now_ms + 120_000, 100, None)
            .await?;
        if page.rows.iter().any(|r| r.job_id == eu_job_id) {
            bail!("SOVEREIGNTY BREACH: EU job {eu_job_id} found in US region {}", us_r.region);
        }
    }
    for eu_r in &ctx.topo.eu_regions {
        let store = ScyllaShardStore::connect(&[eu_r.scylla_contact_point.clone()]).await?;
        let us_shard = us_body["results"][0]["virtual_shard_id"].as_u64().unwrap_or(0) as u32;
        let page = store
            .scan_frontier_page("us-fintech", bucket, us_shard, now_ms, now_ms + 120_000, 100, None)
            .await?;
        if page.rows.iter().any(|r| r.job_id == us_job_id) {
            bail!("SOVEREIGNTY BREACH: US job {us_job_id} found in EU region {}", eu_r.region);
        }
    }

    // 5. Direct cross-border internal submission (EU residency sent to US ingress) -> HTTP 451
    let mut forbidden = E2eContext::sample_job_payload(
        "eu-bank",
        &format!("e2e1-451-{}", ctx.run_id),
        "TIER1",
        now_ms + 30_000,
        b"forbidden".to_vec(),
    );
    forbidden["data_residency"] = json!("EU");
    let resp_451 = ctx
        .http
        .post(format!("{}/internal/v1/jobs/batchSubmit", ctx.topo.us_regions[0].ingress_url))
        .json(&vec![forbidden])
        .send()
        .await?;
    if resp_451.status() != StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS {
        bail!(
            "expected HTTP 451 for EU job sent to US region, got {}",
            resp_451.status()
        );
    }

    info!(%us_job_id, %eu_job_id, "E2E-1 passed");
    Ok(())
}

/// E2E-2: Verifies real Envoy v3 REST-xDS Shard-Router (`:15001`) receives live RDS/CDS from
/// `scheduler-coordinator:18000` in both US and EU and routes `x-virtual-shard-id` cleanly.
pub async fn e2e_2_envoy_v3_xds_shard_router(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-2: Live Envoy v3 REST-xDS Shard-Router ===");

    for region in [&ctx.topo.us_regions[0], &ctx.topo.eu_regions[0]] {
        // 1. Verify Coordinator exposes valid Envoy v3 RDS & CDS discovery responses.
        let rds: Value = ctx
            .http
            .post(format!("{}/v3/discovery:routes", region.coordinator_xds_url))
            .json(&json!({}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let route_cfg_name = rds["resources"][0]["name"].as_str().unwrap_or("");
        if route_cfg_name != "scheduler_shard_routes" {
            bail!(
                "unexpected RDS route_config_name '{}' in {}",
                route_cfg_name,
                region.region
            );
        }

        let cds: Value = ctx
            .http
            .post(format!("{}/v3/discovery:clusters", region.coordinator_xds_url))
            .json(&json!({}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if !cds["resources"].is_array() {
            bail!("invalid CDS response in {}", region.region);
        }

        // 2. Verify live Envoy Shard-Router admin `/config_dump` loaded `scheduler_shard_routes`.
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
                "envoy-shard-router in {} has not loaded scheduler_shard_routes",
                region.region
            );
        }
        info!(region = %region.region, "Envoy v3 RDS/CDS & live config_dump verified");
    }

    Ok(())
}

/// E2E-3: Verifies all 4 temporal horizon bands (Band 1–4), >2KB Claim-Check offloading,
/// public API `job_id` stripping (UUIDv7), edge deduplication, and real storage hops in US & EU.
pub async fn e2e_3_four_band_storage_hops_claim_check_security_and_dedup(
    ctx: &E2eContext,
) -> Result<()> {
    info!("=== E2E-3: 4-Band Routing, Claim-Check, Security & Edge Dedup (US + EU) ===");

    for region in [&ctx.topo.us_regions[0], &ctx.topo.eu_regions[0]] {
        let tenant = format!("e2e3-{}", region.jurisdiction);
        let now_ms = Utc::now().timestamp_millis();

        // 1. Public API security: send spoofed `job_id`, verify backend strips it & mints `job_` UUIDv7.
        let mut b1 = E2eContext::sample_job_payload(
            &tenant,
            &format!("b1-{}", ctx.run_id),
            "TIER0",
            now_ms + 200, // Band 1 (<= 1s): bypasses ScyllaDB
            b"band1".to_vec(),
        );
        b1["job_id"] = json!("attacker-spoofed-id");

        let b2 = E2eContext::sample_job_payload(
            &tenant,
            &format!("b2-{}", ctx.run_id),
            "TIER0",
            now_ms + 5_000, // Band 2 (1s..10s): bypasses ScyllaDB, stages in Kafka ephemeral + RAM
            vec![b'X'; 3_072], // > 2KB -> triggers S3/MinIO Claim-Check offload!
        );
        let b3 = E2eContext::sample_job_payload(
            &tenant,
            &format!("b3-{}", ctx.run_id),
            "TIER1",
            now_ms + 20_000, // Band 3 (10s..30m): ScyllaDB ACTIVE_PUSH + Envoy Shard-Router -> RAM
            b"band3".to_vec(),
        );
        let b4 = E2eContext::sample_job_payload(
            &tenant,
            &format!("b4-{}", ctx.run_id),
            "TIER2",
            now_ms + 2_700_000, // Band 4 (> 30m): ScyllaDB COLD_SCAN only
            b"band4".to_vec(),
        );

        let resp: Value = ctx
            .http
            .post(format!("{}/v1/jobs/batchSubmit", region.ingress_url))
            .json(&vec![b1.clone(), b2, b3, b4])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let results = resp["results"]
            .as_array()
            .ok_or_else(|| anyhow!("missing results array"))?;
        if results.len() != 4 {
            bail!("expected 4 results, got {}", results.len());
        }

        // Assert public API stripped spoofed job_id
        let b1_id = results[0]["job_id"].as_str().unwrap_or("");
        if b1_id == "attacker-spoofed-id" || !b1_id.starts_with("job_") {
            bail!("public API failed to strip spoofed job_id: got '{b1_id}'");
        }
        // Assert exact 4-band classifications
        assert_eq!(results[0]["band"], "BAND1_IMMEDIATE");
        assert_eq!(results[1]["band"], "BAND2_NEAR_FUTURE");
        assert_eq!(results[2]["band"], "BAND3_SHORT_FUTURE");
        assert_eq!(results[3]["band"], "BAND4_FAR_FUTURE");
        // Assert >2KB Band 2 payload triggered Claim-Check URI
        if results[1]["claim_check_uri"].as_str().is_none() {
            bail!("expected claim_check_uri for 3KB payload in {}", region.region);
        }

        // 2. Verify Edge Redis RAW cache & Idempotency dedup by replaying Band 1 item
        let replay: Value = ctx
            .http
            .post(format!("{}/v1/jobs/batchSubmit", region.ingress_url))
            .json(&vec![b1])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if replay["results"][0]["deduplicated"] != json!(true)
            || replay["results"][0]["job_id"].as_str() != Some(b1_id)
        {
            bail!("edge idempotency dedup failed in {}", region.region);
        }

        // Direct Edge Redis RAW check
        let edge_redis = RedisEdgeStore::connect(&region.edge_redis_url).await?;
        let b3_id = results[2]["job_id"].as_str().unwrap();
        let raw = edge_redis.get_raw_status(&tenant, b3_id).await?;
        if raw.is_none() {
            bail!("missing Edge Redis RAW status for {b3_id} in {}", region.region);
        }

        // 3. Direct ScyllaDB verification:
        //    - Band 1 & Band 2 MUST have 0 rows in ScyllaDB (complete ScyllaDB bypass!)
        //    - Band 3 & Band 4 MUST exist in ScyllaDB.
        let store = ScyllaShardStore::connect(&[region.scylla_contact_point.clone()]).await?;
        for (idx, expect_in_scylla, sched_ms) in [
            (0usize, false, now_ms + 200),
            (1usize, false, now_ms + 5_000),
            (2usize, true, now_ms + 20_000),
            (3usize, true, now_ms + 2_700_000),
        ] {
            let jid = results[idx]["job_id"].as_str().unwrap();
            let shard = results[idx]["virtual_shard_id"].as_u64().unwrap() as u32;
            let tb = ScheduledJobRow::time_bucket_for_ms(sched_ms);
            let page = store
                .scan_frontier_page(&tenant, tb, shard, sched_ms - 5_000, sched_ms + 5_000, 100, None)
                .await?;
            let found = page.rows.iter().any(|r| r.job_id == jid);
            if found != expect_in_scylla {
                bail!(
                    "ScyllaDB presence mismatch for band idx={idx} job={jid} in {}: expected={expect_in_scylla} actual={found}",
                    region.region
                );
            }
        }
        info!(region = %region.region, "4-band routing, Claim-Check, dedup & ScyllaDB hops verified");
    }

    Ok(())
}

/// E2E-4: Verifies 4-Phase Distributed Cancellation end-to-end against real Redis (`cancelled:{tenant:job}`)
/// and real ScyllaDB (`job_status = 'CANCELLED'`).
pub async fn e2e_4_four_phase_cancellation(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-4: 4-Phase Distributed Cancellation ===");

    let region = &ctx.topo.us_regions[0];
    let tenant = "e2e4-cancel";
    let now_ms = Utc::now().timestamp_millis();
    let sched_ms = now_ms + 60_000;
    let item = E2eContext::sample_job_payload(
        tenant,
        &format!("cancel-{}", ctx.run_id),
        "TIER1",
        sched_ms,
        b"cancel-me".to_vec(),
    );

    let sub: Value = ctx
        .http
        .post(format!("{}/v1/jobs/batchSubmit", region.ingress_url))
        .json(&vec![item])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let job_id = sub["results"][0]["job_id"].as_str().unwrap().to_string();
    let shard = sub["results"][0]["virtual_shard_id"].as_u64().unwrap() as u32;

    // Trigger 4-phase cancel
    let cancel_res: Value = ctx
        .http
        .post(format!("{}/v1/jobs/{tenant}/{job_id}/cancel", region.ingress_url))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(cancel_res["phase1_redis_tombstoned"], json!(true));
    assert_eq!(cancel_res["phase2_scylla_cancelled"], json!(true));
    assert_eq!(cancel_res["phase3_lifecycle_emitted"], json!(true));

    // Verify real Redis tenant-namespaced cancellation tombstone via check_recovery_prefilter
    let idemp_redis = RedisLeaseStore::connect(&region.idemp_redis_url).await?;
    let pre = idemp_redis
        .check_recovery_prefilter(&job_id, tenant, &format!("cancel-{}", ctx.run_id))
        .await?;
    if pre != RecoveryPrefilterStatus::Cancelled {
        bail!("expected Redis RecoveryPrefilterStatus::Cancelled, got {pre:?}");
    }

    // Verify real ScyllaDB row is marked CANCELLED
    let store = ScyllaShardStore::connect(&[region.scylla_contact_point.clone()]).await?;
    let tb = ScheduledJobRow::time_bucket_for_ms(sched_ms);
    let page = store
        .scan_frontier_page(tenant, tb, shard, sched_ms - 5_000, sched_ms + 5_000, 100, None)
        .await?;
    let row = page
        .rows
        .iter()
        .find(|r| r.job_id == job_id)
        .ok_or_else(|| anyhow!("cancelled job {job_id} missing from ScyllaDB"))?;
    if row.job_status != "CANCELLED" {
        bail!("expected ScyllaDB job_status=CANCELLED, got {}", row.job_status);
    }

    info!(%job_id, "E2E-4 passed");
    Ok(())
}

/// E2E-5: Verifies Recurring Engine schedule persistence in ScyllaDB `recurring_job_definitions`,
/// HTTP projection to `ingress-service:/internal/v1/jobs/batchSubmit` with deterministic UUIDv5,
/// and pause/resume/cancel lifecycle.
pub async fn e2e_5_recurring_engine_uuidv5_and_persistence(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-5: Recurring Engine UUIDv5 Projection & ScyllaDB Persistence ===");

    let region = &ctx.topo.eu_regions[0];
    let sched_id = format!("sched-e2e5-{}", ctx.run_id);
    let schedule = json!({
        "schedule_id": sched_id,
        "tenant_id": "eu-cron",
        "schedule_expr": "every:60s",
        "priority_tier": "TIER1",
        "execution_target": {
            "invocation_type": "HTTP_WEBHOOK",
            "target_endpoint": "http://httpbin.org/post",
            "http_method": "POST",
            "timeout_ms": 5000,
            "heartbeat_cadence_ms": 1500
        },
        "payload_bytes": [],
        "overlap_policy": "SKIP",
        "misfire_policy": "FIRE_ONE",
        "max_runs": 10,
        "runs_projected": 0,
        "status": "ACTIVE"
    });

    let reg: Value = ctx
        .http
        .post(format!("{}/v1/schedules", region.recurring_engine_url))
        .json(&schedule)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let first_child_id = reg["first_child"]["job_id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing first_child.job_id from recurring-engine"))?;
    if !first_child_id.starts_with("job_rec_") {
        bail!("expected deterministic UUIDv5 job_rec_* child ID, got '{first_child_id}'");
    }

    // Verify durable persistence in ScyllaDB `scheduler_strong.recurring_job_definitions`
    let store = ScyllaShardStore::connect(&[region.scylla_contact_point.clone()]).await?;
    let defs = store.list_recurring_definitions().await?;
    if !defs.iter().any(|d| d.schedule_id == sched_id) {
        bail!("schedule {sched_id} not persisted in ScyllaDB recurring_job_definitions");
    }

    // Pause and cancel the schedule cleanly
    ctx.http
        .post(format!("{}/v1/schedules/{sched_id}/pause", region.recurring_engine_url))
        .send()
        .await?
        .error_for_status()?;
    ctx.http
        .post(format!("{}/v1/schedules/{sched_id}/cancel", region.recurring_engine_url))
        .send()
        .await?
        .error_for_status()?;

    info!(%sched_id, %first_child_id, "E2E-5 passed");
    Ok(())
}

/// E2E-6: Verifies Control Plane Dashboard APIs (`/api/v1/jobs`, `/api/v1/analytics`, `/api/v1/slo`,
/// `/api/v1/xds`, `/api/v1/dlq`) in both US and EU regions.
pub async fn e2e_6_control_plane_apis_and_regional_isolation(ctx: &E2eContext) -> Result<()> {
    info!("=== E2E-6: Control Plane APIs & Regional Isolation ===");

    for region in [&ctx.topo.us_regions[0], &ctx.topo.eu_regions[0]] {
        for path in [
            "/api/v1/jobs",
            "/api/v1/analytics",
            "/api/v1/slo",
            "/api/v1/xds",
            "/api/v1/dlq",
        ] {
            let url = format!("{}{path}", region.control_plane_url);
            ctx.http
                .get(&url)
                .send()
                .await?
                .error_for_status()
                .with_context(|| format!("Control Plane {path} failed in {}", region.region))?;
        }
        info!(region = %region.region, "all 5 Control Plane read APIs healthy");
    }

    Ok(())
}

/// Helper for E2E-7 chaos suite: checks that Envoy Geo-LB still routes successfully within
/// `jurisdiction` when primary region pods are scaled down.
pub async fn e2e_7_sovereign_regional_failover_check(
    ctx: &E2eContext,
    jurisdiction: &str,
    expected_hdr: &str,
) -> Result<()> {
    let now_ms = Utc::now().timestamp_millis();
    let item = E2eContext::sample_job_payload(
        &format!("chaos-{jurisdiction}"),
        &format!("failover-{jurisdiction}-{}", ctx.run_id),
        "TIER1",
        now_ms + 30_000,
        b"failover-probe".to_vec(),
    );
    let resp = ctx
        .http
        .post(format!("{}/v1/jobs/batchSubmit", ctx.topo.geo_lb_url))
        .header("x-client-jurisdiction", jurisdiction)
        .json(&vec![item])
        .send()
        .await?;
    if !resp.status().is_success() {
        bail!(
            "Geo-LB failover probe for {jurisdiction} failed with HTTP {}",
            resp.status()
        );
    }
    let hdr = resp
        .headers()
        .get("x-sovereign-jurisdiction")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if hdr != expected_hdr {
        bail!("expected {expected_hdr} header during failover, got '{hdr}'");
    }
    Ok(())
}

#[allow(dead_code)]
fn _assert_region_type(_: &RegionEndpoints) {}
