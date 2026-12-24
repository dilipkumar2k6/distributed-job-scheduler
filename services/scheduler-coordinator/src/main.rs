//! Binary entrypoint for `scheduler-coordinator`.
//!
//! Boots a stateless Coordinator replica participating in a 3-AZ `etcd` Raft group,
//! exposes the Scheduler Node control API (`:50052`), the Envoy Delta-xDS HTTP/JSON
//! control plane (`:18000`), and Prometheus `/metrics` (`:9094`).

use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use clap::Parser;
use scheduler_coordinator::coordinator::{
    CoordinatorConfig, HeartbeatRequest, RegisterNodeRequest, SchedulerCoordinator,
};
use scheduler_coordinator::election::{EtcdLeaderElector, LeaderElector};
use scheduler_coordinator::in_memory_test_leader_elector::InMemoryTestLeaderElector;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use serde::Deserialize;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tracing::{info, warn};

/// CLI and environment configuration for a Zonal Coordinator replica.
#[derive(Parser, Debug)]
#[command(name = "scheduler-coordinator")]
struct Args {
    #[arg(long, env = "COORDINATOR_ID", default_value = "coord-group-a-0")]
    coordinator_id: String,
    #[arg(long, env = "COORDINATOR_GROUP", default_value = "group-a")]
    group_id: String,
    #[arg(long, env = "AVAILABILITY_ZONE", default_value = "us-central1-a")]
    availability_zone: String,
    #[arg(long, env = "SHARD_RANGE_START", default_value_t = 0)]
    shard_range_start: u32,
    #[arg(long, env = "SHARD_RANGE_END", default_value_t = 64)]
    shard_range_end: u32,
    #[arg(long, env = "ETCD_ENDPOINT", default_value = "")]
    etcd_endpoint: String,
    #[arg(long, env = "SCYLLA_CONTACT_POINTS", default_value = "")]
    scylla_contact_points: String,
    #[arg(long, env = "CONTROL_ADDR", default_value = "0.0.0.0:50052")]
    control_addr: SocketAddr,
    #[arg(long, env = "XDS_ADDR", default_value = "0.0.0.0:18000")]
    xds_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9094")]
    metrics_addr: SocketAddr,
}

/// Request body sent by Envoy proxies to ACK or NACK a pushed Delta-xDS version.
#[derive(Deserialize)]
struct XdsAckBody {
    envoy_id: String,
    version: u64,
    #[serde(default)]
    nack_reason: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Fall back to in-memory implementations when external cluster endpoints are omitted
    // so local dev and integration tests can boot without etcd or ScyllaDB.
    let elector: Arc<dyn LeaderElector> = if args.etcd_endpoint.trim().is_empty() {
        Arc::new(InMemoryTestLeaderElector::new())
    } else {
        Arc::new(EtcdLeaderElector::new(&args.etcd_endpoint))
    };

    let store: Arc<dyn ShardStore> = if args.scylla_contact_points.trim().is_empty() {
        Arc::new(InMemoryTestShardStore::new())
    } else {
        let cps: Vec<String> = args
            .scylla_contact_points
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        let scylla = ScyllaShardStore::connect(&cps).await?;
        scylla.ensure_schema().await?;
        Arc::new(scylla)
    };

    let cfg = CoordinatorConfig {
        coordinator_id: args.coordinator_id,
        group_id: args.group_id,
        availability_zone: args.availability_zone,
        shard_range_start: args.shard_range_start,
        shard_range_end: args.shard_range_end,
        ..Default::default()
    };

    let coord = Arc::new(SchedulerCoordinator::new(
        cfg,
        elector,
        store,
        XdsControlPlane::new(),
    ));
    // Immediately attempt 3-AZ Raft election; standby replicas remain passive until promoted.
    let _ = coord.try_become_leader().await?;

    // Background 500ms dead-node failover + 10s orphan reconciliation loop.
    // 500ms cadence matches the node heartbeat interval so >1.5s stalls trigger rapid failover;
    // every 20th tick (10s) audits the full managed shard range to catch any unassigned shards.
    let bg = coord.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        let mut counter: u64 = 0;
        loop {
            tick.tick().await;
            counter += 1;
            let now = Utc::now().timestamp_millis();
            if let Err(err) = bg.sweep_dead_nodes(now).await {
                warn!(error = %err, "sweep_dead_nodes error");
            }
            if counter % 20 == 0 {
                if let Err(err) = bg.reconcile_orphans().await {
                    warn!(error = %err, "reconcile_orphans error");
                }
            }
        }
    });

    // Spawn Prometheus /metrics server
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "coordinator metrics server exited");
        }
    });

    // Spawn Envoy xDS server on :18000 exposing two paired API groups backed by the same
    // in-memory `XdsControlPlane` state:
    //   1. Native Envoy v3 REST-xDS (polled by `envoy-shard-router` every 1s):
    //      - `POST /v3/discovery:clusters` (CDS): registers each owning `scheduler-node` pod (:50051).
    //      - `POST /v3/discovery:routes`   (RDS): maps `x-virtual-shard-id` -> CDS cluster + injects `x-shard-fencing-token`.
    //   2. Operator / Control Plane / Convergence APIs:
    //      - `GET  /xds/snapshot`: raw human-readable `XdsSnapshot { version, routes }` for Dashboard & SRE debugging.
    //      - `POST /xds/ack`:      records per-Envoy ACK version or NACK rollback version for config safety.
    let xds_coord = coord.clone();
    let xds_app = Router::new()
        .route(
            "/xds/snapshot",
            get(|State(c): State<Arc<SchedulerCoordinator>>| async move {
                Json(c.xds.snapshot())
            }),
        )
        .route(
            "/v3/discovery:routes",
            post(|State(c): State<Arc<SchedulerCoordinator>>| async move {
                Json(c.xds.envoy_rds_v3_response())
            }),
        )
        .route(
            "/v3/discovery:clusters",
            post(|State(c): State<Arc<SchedulerCoordinator>>| async move {
                Json(c.xds.envoy_cds_v3_response())
            }),
        )
        .route(
            "/xds/ack",
            post(
                |State(c): State<Arc<SchedulerCoordinator>>, Json(body): Json<XdsAckBody>| async move {
                    if let Some(reason) = body.nack_reason {
                        let rollback = c.xds.handle_nack(&body.envoy_id, body.version, &reason);
                        Json(serde_json::json!({ "status": "nack_recorded", "rollback_version": rollback }))
                    } else {
                        c.xds.handle_ack(&body.envoy_id, body.version);
                        Json(serde_json::json!({ "status": "acked", "version": body.version }))
                    }
                },
            ),
        )
        .with_state(xds_coord);

    let xds_addr = args.xds_addr;
    tokio::spawn(async move {
        if let Ok(listener) = tokio::net::TcpListener::bind(xds_addr).await {
            info!(%xds_addr, "Envoy Delta-xDS server listening");
            let _ = axum::serve(listener, xds_app).await;
        }
    });

    // Control API on :50052
    let control_app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/v1/nodes/register",
            post(
                |State(c): State<Arc<SchedulerCoordinator>>,
                 Json(req): Json<RegisterNodeRequest>| async move {
                    c.register_node(req, Utc::now().timestamp_millis());
                    StatusCode::OK
                },
            ),
        )
        .route(
            "/v1/nodes/heartbeat",
            post(
                |State(c): State<Arc<SchedulerCoordinator>>,
                 Json(req): Json<HeartbeatRequest>| async move {
                    let ok = c.record_heartbeat(req, Utc::now().timestamp_millis());
                    Json(serde_json::json!({ "accepted": ok, "is_leader": c.is_leader() }))
                },
            ),
        )
        .route(
            "/v1/nodes/:node_id/drain",
            post(
                |State(c): State<Arc<SchedulerCoordinator>>,
                 Path(node_id): Path<String>| async move {
                    match c.drain_node(&node_id).await {
                        Ok(migrated) => (StatusCode::OK, Json(serde_json::json!({ "migrated": migrated }))),
                        Err(e) => (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .with_state(coord);

    let listener = tokio::net::TcpListener::bind(args.control_addr).await?;
    info!(addr = %args.control_addr, "scheduler-coordinator control plane listening");
    axum::serve(listener, control_app).await?;
    Ok(())
}
