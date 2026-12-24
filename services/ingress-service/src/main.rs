//! Ingress Service HTTP binary exposing `/v1/jobs/batchSubmit` and `/v1/jobs/:tenant_id/:job_id/cancel`.
//!
//! Automatically wires production backends (ScyllaDB, Redis, Kafka, S3/MinIO) when configured via
//! environment variables or CLI flags, and falls back to deterministic in-memory stores for local dev.

use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use clap::Parser;
use ingress_service::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
use ingress_service::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
use ingress_service::ingress_models::SubmitJobItem;
use ingress_service::ingress_service::IngressService;
use ingress_service::payload_offload_store::{ClaimCheckStore, S3ClaimCheckStore};
use ingress_service::scheduler_node_router::{HttpSchedulerNodeRouter, SchedulerNodeRouter};
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{
    DispatchProducer, DualClusterDispatchProducer, KafkaDispatchProducer,
};
use redis_kit::in_memory_test_edge_store::InMemoryTestEdgeStore;
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::{EdgeStore, LeaseStore, RedisEdgeStore, RedisLeaseStore};
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(name = "ingress-service")]
struct Args {
    #[arg(long, env = "LOCAL_REGION", default_value = "us-central1")]
    local_region: String,
    #[arg(long, env = "TOTAL_SHARDS", default_value_t = 64)]
    total_shards: u32,
    #[arg(long, env = "SCYLLA_CONTACT_POINTS", default_value = "")]
    scylla_contact_points: String,
    #[arg(long, env = "REDIS_URL", default_value = "")]
    redis_url: String,
    #[arg(long, env = "EDGE_REDIS_URL", default_value = "")]
    edge_redis_url: String,
    #[arg(long, env = "S3_ENDPOINT", default_value = "")]
    s3_endpoint: String,
    #[arg(long, env = "S3_BUCKET", default_value = "scheduler-claim-check")]
    s3_bucket: String,
    #[arg(long, env = "KAFKA_BROKERS", default_value = "")]
    kafka_brokers: String,
    #[arg(long, env = "KAFKA_REALTIME_BROKERS", default_value = "")]
    kafka_realtime_brokers: String,
    /// Optional Envoy Delta-xDS Smart-LB base URL (e.g. `http://127.0.0.1:15001`).
    /// When set, `ingress-service` sends `StageTaskBatch`/`EvictFromWheel` directly to Envoy with
    /// `x-virtual-shard-id` and does NOT poll ScyllaDB `shard_leases` itself.
    #[arg(long, env = "ENVOY_XDS_ROUTER_URL", default_value = "")]
    envoy_xds_router_url: String,
    #[arg(long, env = "SCHEDULER_NODE_PORT", default_value_t = 50051)]
    scheduler_node_port: u16,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8080")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9095")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Wire each infrastructure dependency to its production client when configured,
    // falling back to an in-memory implementation so the binary can run standalone locally.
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

    let edge_store: Arc<dyn EdgeStore> = if args.edge_redis_url.trim().is_empty() {
        Arc::new(InMemoryTestEdgeStore::new())
    } else {
        Arc::new(RedisEdgeStore::connect(&args.edge_redis_url).await?)
    };

    let claim_check: Arc<dyn ClaimCheckStore> = if args.s3_endpoint.trim().is_empty() {
        Arc::new(InMemoryTestClaimCheckStore::new())
    } else {
        Arc::new(S3ClaimCheckStore::new(&args.s3_endpoint, &args.s3_bucket)?)
    };

    let xds = XdsControlPlane::new();
    let router: Arc<dyn SchedulerNodeRouter> = if !args.envoy_xds_router_url.trim().is_empty() {
        // Production Envoy Delta-xDS Smart-LB mode: Envoy owns shard-to-pod discovery.
        Arc::new(HttpSchedulerNodeRouter::via_envoy(
            &args.envoy_xds_router_url,
        )?)
    } else if args.scylla_contact_points.trim().is_empty() {
        Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds.clone()))
    } else {
        // Direct-xDS fallback when no Envoy sidecar is configured: sync shard_leases internally.
        let xds_sync = xds.clone();
        let store_sync = store.clone();
        let node_port = args.scheduler_node_port;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(500));
            loop {
                interval.tick().await;
                match store_sync.list_shard_leases(None).await {
                    Ok(leases) => {
                        let _ = xds_sync
                            .reconcile_from_leases(&leases, |owner| format!("{owner}:{node_port}"));
                    }
                    Err(err) => warn!(error = %err, "ingress xds shard_leases sync error"),
                }
            }
        });
        Arc::new(HttpSchedulerNodeRouter::direct_with_xds(
            xds.clone(),
            args.scheduler_node_port,
        )?)
    };

    let svc = Arc::new(
        IngressService::new(
            args.total_shards,
            store,
            redis,
            producer,
            claim_check,
            xds,
            router,
        )
        .with_edge_store(edge_store)
        .with_local_region(args.local_region),
    );

    // Expose Prometheus metrics on a dedicated port to isolate scraping from API traffic.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "ingress metrics server exited");
        }
    });

    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        // Public external API: strips any client-supplied `job_id`/`parent_job_id` so regular jobs
        // always receive a server-minted UUIDv7.
        .route(
            "/v1/jobs/batchSubmit",
            post(
                |State(s): State<Arc<IngressService>>, Json(items): Json<Vec<SubmitJobItem>>| async move {
                    match s
                        .submit_public_batch(items, Utc::now().timestamp_millis())
                        .await
                    {
                        Ok(res) => (StatusCode::OK, Json(serde_json::json!({ "results": res }))),
                        Err(e) => {
                            // Map hard Data Sovereignty fence rejections to HTTP 451 (Unavailable For Legal Reasons)
                            // so regional edge proxies and clients can distinguish residency violations from bad input.
                            let status = if e.to_string().contains("SOVEREIGNTY_VIOLATION") {
                                StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            (status, Json(serde_json::json!({ "error": e.to_string() })))
                        }
                    }
                },
            ),
        )
        // Cluster-internal API (Envoy/mTLS restricted to `recurring-engine`): preserves
        // deterministic UUIDv5 `job_id` and `parent_job_id` for recurring child projections.
        .route(
            "/internal/v1/jobs/batchSubmit",
            post(
                |State(s): State<Arc<IngressService>>, Json(items): Json<Vec<SubmitJobItem>>| async move {
                    match s.submit_batch(items, Utc::now().timestamp_millis()).await {
                        Ok(res) => (StatusCode::OK, Json(serde_json::json!({ "results": res }))),
                        Err(e) => {
                            let status = if e.to_string().contains("SOVEREIGNTY_VIOLATION") {
                                StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            (status, Json(serde_json::json!({ "error": e.to_string() })))
                        }
                    }
                },
            ),
        )
        .route(
            "/v1/jobs/:tenant_id/:job_id/cancel",
            post(
                |State(s): State<Arc<IngressService>>,
                 Path((tenant_id, job_id)): Path<(String, String)>| async move {
                    match s.cancel_job(&tenant_id, &job_id).await {
                        Ok(res) => (StatusCode::OK, Json(serde_json::json!(res))),
                        Err(e) => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .with_state(svc);

    let listener = tokio::net::TcpListener::bind(args.listen_addr).await?;
    info!(addr = %args.listen_addr, "ingress-service listening");
    axum::serve(listener, app).await?;
    Ok(())
}
