use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use clap::Parser;
use ingress_service::claim_check::InMemoryClaimCheckStore;
use ingress_service::ingress::{IngressService, LocalNodeRouter, SubmitJobItem};
use kafka_kit::producer::{DispatchProducer, InMemoryProducer, KafkaDispatchProducer};
use redis_kit::{InMemoryLeaseStore, LeaseStore, RedisLeaseStore};
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::{InMemoryShardStore, ScyllaShardStore, ShardStore};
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
    #[arg(long, env = "KAFKA_BROKERS", default_value = "")]
    kafka_brokers: String,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8080")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9095")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    let store: Arc<dyn ShardStore> = if args.scylla_contact_points.trim().is_empty() {
        Arc::new(InMemoryShardStore::new())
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
        Arc::new(InMemoryLeaseStore::new())
    } else {
        Arc::new(RedisLeaseStore::connect(&args.redis_url).await?)
    };

    let producer: Arc<dyn DispatchProducer> = if args.kafka_brokers.trim().is_empty() {
        Arc::new(InMemoryProducer::new())
    } else {
        Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?)
    };

    let svc = Arc::new(
        IngressService::new(
            args.total_shards,
            store,
            redis,
            producer,
            Arc::new(InMemoryClaimCheckStore::new()),
            XdsControlPlane::new(),
            Arc::new(LocalNodeRouter::new()),
        )
        .with_local_region(args.local_region),
    );

    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "ingress metrics server exited");
        }
    });

    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/v1/jobs/batchSubmit",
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
