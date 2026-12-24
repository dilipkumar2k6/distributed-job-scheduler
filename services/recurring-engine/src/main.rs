//! Recurring Engine HTTP binary serving schedule lifecycle APIs (`/v1/schedules`, pause, resume)
//! and the `/v1/baton` endpoint for projecting subsequent recurring occurrences via `IngressService`.

use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use clap::Parser;
use ingress_service::claim_check::{ClaimCheckStore, InMemoryClaimCheckStore, S3ClaimCheckStore};
use ingress_service::ingress::{IngressService, LocalNodeRouter};
use kafka_kit::build_consumer_config;
use kafka_kit::producer::{DispatchProducer, InMemoryProducer, KafkaDispatchProducer};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use recurring_engine::engine::{RecurringBaton, RecurringEngine, RecurringSchedule};
use redis_kit::{
    EdgeStore, InMemoryEdgeStore, InMemoryLeaseStore, LeaseStore, RedisEdgeStore, RedisLeaseStore,
};
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::{InMemoryShardStore, ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(name = "recurring-engine")]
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
    #[arg(long, env = "KAFKA_BROKERS", default_value = "")]
    kafka_brokers: String,
    #[arg(long, env = "S3_ENDPOINT", default_value = "")]
    s3_endpoint: String,
    #[arg(long, env = "S3_BUCKET", default_value = "scheduler-claim-check")]
    s3_bucket: String,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8082")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9096")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Wire production infrastructure clients when configured; fall back to in-memory stores for local runs.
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

    let edge_store: Arc<dyn EdgeStore> = if args.edge_redis_url.trim().is_empty() {
        Arc::new(InMemoryEdgeStore::new())
    } else {
        Arc::new(RedisEdgeStore::connect(&args.edge_redis_url).await?)
    };

    let producer: Arc<dyn DispatchProducer> = if args.kafka_brokers.trim().is_empty() {
        Arc::new(InMemoryProducer::new())
    } else {
        Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?)
    };

    let claim_check: Arc<dyn ClaimCheckStore> = if args.s3_endpoint.trim().is_empty() {
        Arc::new(InMemoryClaimCheckStore::new())
    } else {
        Arc::new(S3ClaimCheckStore::new(&args.s3_endpoint, &args.s3_bucket)?)
    };

    // Embed an IngressService so projected recurring child jobs flow through the exact same
    // sovereignty, idempotency, Claim-Check, and 4-band routing pipeline as one-off submissions.
    let ingress = Arc::new(
        IngressService::new(
            args.total_shards,
            store.clone(),
            redis,
            producer,
            claim_check,
            XdsControlPlane::new(),
            Arc::new(LocalNodeRouter::new()),
        )
        .with_edge_store(edge_store)
        .with_local_region(args.local_region.clone()),
    );
    let engine = Arc::new(RecurringEngine::new(ingress).with_store(store));
    match engine.hydrate_from_store().await {
        Ok(n) => info!(loaded_schedules = n, "hydrated recurring schedules from ScyllaDB"),
        Err(err) => warn!(error = %err, "failed to hydrate recurring schedules from ScyllaDB"),
    }

    // Section 5.7 Self-Healing Reconciliation Daemon: checks every 30s for stalled schedules
    // whose baton may have been lost during a broker/pod outage.
    let recon_engine = engine.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
        loop {
            interval.tick().await;
            let now = Utc::now().timestamp_millis();
            if let Err(err) = recon_engine.reconcile_stalled_schedules(now).await {
                warn!(error = %err, "recurring reconciliation sweep error");
            }
        }
    });

    // Background Kafka consumer for `jobs.recurring.project` baton passes (when KAFKA_BROKERS is set).
    if !args.kafka_brokers.trim().is_empty() {
        let brokers = args.kafka_brokers.clone();
        let rack = args.local_region.clone();
        let baton_engine = engine.clone();
        tokio::spawn(async move {
            let cfg = build_consumer_config(
                common_types::PriorityTier::Tier1,
                &brokers,
                "recurring-engine-baton-group",
                &rack,
            );
            match cfg.create::<StreamConsumer>() {
                Ok(consumer) => {
                    if let Err(err) = consumer.subscribe(&[common_types::RECURRING_PROJECT_TOPIC]) {
                        warn!(error = %err, "recurring-engine kafka subscribe failed");
                        return;
                    }
                    loop {
                        match consumer.recv().await {
                            Ok(msg) => {
                                if let Some(payload) = msg.payload() {
                                    if let Ok(baton) = serde_json::from_slice::<RecurringBaton>(payload) {
                                        let now = Utc::now().timestamp_millis();
                                        if let Err(err) = baton_engine.handle_baton(baton, now).await {
                                            warn!(error = %err, "failed to process recurring baton");
                                        }
                                    }
                                }
                                let _ = consumer.commit_message(&msg, CommitMode::Async);
                            }
                            Err(err) => warn!(error = %err, "recurring-engine kafka recv error"),
                        }
                    }
                }
                Err(err) => warn!(error = %err, "failed to create recurring-engine kafka consumer"),
            }
        });
    }

    // Serve Prometheus metrics on a separate port to isolate scrape traffic from control APIs.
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
