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
use ingress_service::ingress::{IngressService, LocalNodeRouter};
use kafka_kit::producer::InMemoryProducer;
use recurring_engine::engine::{RecurringBaton, RecurringEngine, RecurringSchedule};
use redis_kit::InMemoryLeaseStore;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::InMemoryShardStore;
use std::net::SocketAddr;
use std::sync::Arc;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(name = "recurring-engine")]
struct Args {
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8082")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9096")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    let ingress = Arc::new(IngressService::new(
        64,
        Arc::new(InMemoryShardStore::new()),
        Arc::new(InMemoryLeaseStore::new()),
        Arc::new(InMemoryProducer::new()),
        Arc::new(InMemoryClaimCheckStore::new()),
        XdsControlPlane::new(),
        Arc::new(LocalNodeRouter::new()),
    ));
    let engine = Arc::new(RecurringEngine::new(ingress));

    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "recurring-engine metrics server exited");
        }
    });

    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/v1/schedules",
            get(|State(e): State<Arc<RecurringEngine>>| async move { Json(e.list_schedules()) })
                .post(
                    |State(e): State<Arc<RecurringEngine>>,
                     Json(s): Json<RecurringSchedule>| async move {
                        match e.create_schedule(s, Utc::now().timestamp_millis()).await {
                            Ok((sched, res)) => (
                                StatusCode::OK,
                                Json(serde_json::json!({ "schedule": sched, "projected": res })),
                            ),
                            Err(err) => (
                                StatusCode::BAD_REQUEST,
                                Json(serde_json::json!({ "error": err.to_string() })),
                            ),
                        }
                    },
                ),
        )
        .route(
            "/v1/schedules/:id/pause",
            post(|State(e): State<Arc<RecurringEngine>>, Path(id): Path<String>| async move {
                match e.pause_schedule(&id) {
                    Ok(s) => (StatusCode::OK, Json(serde_json::json!(s))),
                    Err(err) => (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({ "error": err.to_string() })),
                    ),
                }
            }),
        )
        .route(
            "/v1/schedules/:id/resume",
            post(|State(e): State<Arc<RecurringEngine>>, Path(id): Path<String>| async move {
                match e.resume_schedule(&id) {
                    Ok(s) => (StatusCode::OK, Json(serde_json::json!(s))),
                    Err(err) => (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({ "error": err.to_string() })),
                    ),
                }
            }),
        )
        .route(
            "/v1/baton",
            post(
                |State(e): State<Arc<RecurringEngine>>, Json(b): Json<RecurringBaton>| async move {
                    match e.handle_baton(b, Utc::now().timestamp_millis()).await {
                        Ok(res) => (StatusCode::OK, Json(serde_json::json!({ "projected": res }))),
                        Err(err) => (
                            StatusCode::BAD_REQUEST,
                            Json(serde_json::json!({ "error": err.to_string() })),
                        ),
                    }
                },
            ),
        )
        .with_state(engine);

    let listener = tokio::net::TcpListener::bind(args.listen_addr).await?;
    info!(addr = %args.listen_addr, "recurring-engine listening");
    axum::serve(listener, app).await?;
    Ok(())
}
