//! Binary entrypoint for `scheduler-node`.
//!
//! Boots a data-plane Scheduler Node running the 10ms timing-wheel tick loop,
//! 500ms monotonic watchdog + ScyllaDB Paxos LWT watermark checkpointing,
//! HTTP/JSON staging & eviction API (`:50051`), and Prometheus `/metrics` (`:9093`).

use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use clap::Parser;
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{
    DispatchProducer, DualClusterDispatchProducer, KafkaDispatchProducer,
};
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::{LeaseStore, RedisLeaseStore};
use scheduler_node::feeders::{StageError, StageTaskBatchRequest};
use scheduler_node::node::SchedulerNode;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tracing::{info, warn};

/// CLI and environment configuration for a Scheduler Node pod.
#[derive(Parser, Debug)]
#[command(name = "scheduler-node")]
struct Args {
    #[arg(long, env = "NODE_ID", default_value = "scheduler-node-0")]
    node_id: String,
    #[arg(long, env = "AVAILABILITY_ZONE", default_value = "us-central1-a")]
    availability_zone: String,
    #[arg(long, env = "SCYLLA_CONTACT_POINTS", default_value = "")]
    scylla_contact_points: String,
    #[arg(long, env = "REDIS_URL", default_value = "")]
    redis_url: String,
    #[arg(long, env = "KAFKA_BROKERS", default_value = "")]
    kafka_brokers: String,
    #[arg(long, env = "KAFKA_REALTIME_BROKERS", default_value = "")]
    kafka_realtime_brokers: String,
    #[arg(long, env = "STAGE_ADDR", default_value = "0.0.0.0:50051")]
    stage_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9093")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Fall back to in-memory stores/producers when cluster endpoints are unset
    // so local development and smoke runs work without external dependencies.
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
        Arc::new(ScyllaShardStore::connect(&cps).await?)
    };

    let redis: Arc<dyn LeaseStore> = if args.redis_url.trim().is_empty() {
        Arc::new(InMemoryTestLeaseStore::new())
    } else {
        Arc::new(RedisLeaseStore::connect(&args.redis_url).await?)
    };

    let bulk_producer: Arc<dyn DispatchProducer> = if args.kafka_brokers.trim().is_empty() {
        Arc::new(InMemoryTestDispatchProducer::new())
    } else {
        Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?)
    };
    let producer: Arc<dyn DispatchProducer> = if args.kafka_realtime_brokers.trim().is_empty() {
        bulk_producer
    } else {
        let rt: Arc<dyn DispatchProducer> =
            Arc::new(KafkaDispatchProducer::new(&args.kafka_realtime_brokers)?);
        Arc::new(DualClusterDispatchProducer::new(rt, bulk_producer))
    };

    let node = Arc::new(SchedulerNode::new(
        args.node_id,
        args.availability_zone,
        store,
        redis,
        producer,
        Duration::from_millis(1_500),
        5_000,
        1_000,
    ));

    // Background 10ms wheel tick + 500ms watchdog & watermark checkpoint loop.
    // 10ms ticks service Tier 0 sub-second precision (Wheel 0); every 50th tick (500ms)
    // enforces the 1.5s monotonic watchdog and flushes Paxos LWT progress watermarks.
    let bg = node.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let mut ticks: u64 = 0;
        loop {
            tick.tick().await;
            ticks += 1;
            let now = Utc::now().timestamp_millis();
            if let Err(err) = bg.tick_dispatch(now).await {
                warn!(error = %err, "wheel tick dispatch error");
            }
            if ticks % 50 == 0 {
                // Sync authoritative shard leases from ScyllaDB `scheduler_strong.shard_leases`
                // (refreshes the 1,500ms watchdog and auto-rehydrates newly assigned shards).
                if let Err(err) = bg.sync_owned_shards_from_store(now, 1_800_000).await {
                    warn!(error = %err, "shard lease sync error");
                }
                let _ = bg.shard_table.enforce_watchdog();
                if let Err(err) = bg.dispatcher.flush_watermarks().await {
                    warn!(error = %err, "watermark flush error");
                }
            }
            // Every 5s (500 ticks): run Band 4 steady-state Frontier Loader sweep (30m lookahead).
            if ticks % 500 == 0 {
                if let Err(err) = bg.run_band4_frontier_sweep(now, 1_800_000).await {
                    warn!(error = %err, "band 4 frontier sweep error");
                }
            }
        }
    });

    // Prometheus /metrics server
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "scheduler-node metrics server exited");
        }
    });

    // Staging & Control HTTP/JSON API on :50051
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/v1/stage",
            post(
                |State(n): State<Arc<SchedulerNode>>,
                 headers: axum::http::HeaderMap,
                 Json(mut req): Json<StageTaskBatchRequest>| async move {
                    // When routed through Envoy Shard-Router (`ENVOY_XDS_ROUTER_URL`), Ingress
                    // leaves `fencing_token == 0` and Envoy RDS injects `x-shard-fencing-token`.
                    if req.fencing_token == 0 {
                        if let Some(tok) = headers
                            .get("x-shard-fencing-token")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| s.parse::<u64>().ok())
                        {
                            req.fencing_token = tok;
                        }
                    }
                    match n.stage_task_batch(req, Utc::now().timestamp_millis()).await {
                        Ok(resp) => (StatusCode::OK, Json(serde_json::json!(resp))),
                        // Map stale fencing tokens to 409 CONFLICT so Ingress refreshes its
                        // xDS route cache, and other ownership/watchdog errors to 503.
                        Err(err @ StageError::StaleFencingToken { .. }) => (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({ "error": err })),
                        ),
                        Err(err) => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!({ "error": err })),
                        ),
                    }
                },
            ),
        )
        .route(
            "/v1/evict/:job_id",
            post(
                |State(n): State<Arc<SchedulerNode>>, Path(job_id): Path<String>| async move {
                    let evicted = n.wheel.evict_job(&job_id);
                    Json(serde_json::json!({ "job_id": job_id, "evicted": evicted }))
                },
            ),
        )
        .with_state(node);

    let listener = tokio::net::TcpListener::bind(args.stage_addr).await?;
    info!(addr = %args.stage_addr, "scheduler-node staging server listening");
    axum::serve(listener, app).await?;
    Ok(())
}
