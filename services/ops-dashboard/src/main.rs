//! Operational Control Plane HTTP binary serving the interactive single-page dashboard (`/`)
//! and `/api/v1/*` management endpoints for job submission, 4-phase cancellation, recurring
//! schedules, DLQ triage/replay, live xDS cluster topology, and multi-window SLO evaluations.

use anyhow::Result;
use axum::{
    routing::{get, post},
    Router,
};
use clap::Parser;
use common_types::{
    LifecycleEvent, PriorityTier, TaskExecutionEnvelope, HEADER_ERROR_FINGERPRINT,
};
use ops_dashboard::clickhouse_store::ClickHouseAnalyticsStore;
use ops_dashboard::service::OpsDashboardService;
use ops_dashboard::store::{DlqEntry, OpsDashboardStore};
use ops_dashboard::{
    analytics_slos_rpc, analytics_summary_rpc, cancel_job_rpc, cluster_topology_rpc,
    create_schedule_rpc, dashboard_ui_rpc, get_job_rpc, list_dlq_rpc, list_jobs_rpc,
    list_schedules_rpc, pause_schedule_rpc, replay_dlq_rpc, resume_schedule_rpc, simulate_dlq_rpc,
    submit_jobs_rpc,
};
use ingress_service::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
use ingress_service::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
use ingress_service::ingress_service::IngressService;
use ingress_service::payload_offload_store::{ClaimCheckStore, S3ClaimCheckStore};
use ingress_service::scheduler_node_router::{GrpcSchedulerNodeRouter, SchedulerNodeRouter};
use kafka_kit::build_consumer_config;
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{DispatchProducer, KafkaDispatchProducer};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Headers;
use rdkafka::Message;
use recurring_engine::engine::RecurringEngine;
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
#[command(name = "ops-dashboard")]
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
    /// Optional ClickHouse HTTP endpoint (e.g. `http://clickhouse:8123`) for durable OLAP analytics & SLOs.
    #[arg(long, env = "CLICKHOUSE_URL", default_value = "")]
    clickhouse_url: String,
    /// Optional Envoy Delta-xDS Smart-LB gRPC URL (e.g. `http://envoy-shard-router:15001`).
    #[arg(long, env = "ENVOY_XDS_ROUTER_URL", default_value = "")]
    envoy_xds_router_url: String,
    #[arg(long, env = "SCHEDULER_NODE_GRPC_PORT", default_value_t = 50051)]
    scheduler_node_port: u16,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8090")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9097")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize structured tracing and parse CLI/environment flags.
    init_tracing();
    let args = Args::parse();

    // Wire production infrastructure clients when configured; fall back to in-memory stores for local runs.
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

    let edge_store: Arc<dyn EdgeStore> = if args.edge_redis_url.trim().is_empty() {
        Arc::new(InMemoryTestEdgeStore::new())
    } else {
        Arc::new(RedisEdgeStore::connect(&args.edge_redis_url).await?)
    };

    let producer: Arc<dyn DispatchProducer> = if args.kafka_brokers.trim().is_empty() {
        Arc::new(InMemoryTestDispatchProducer::new())
    } else {
        Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?)
    };

    let claim_check: Arc<dyn ClaimCheckStore> = if args.s3_endpoint.trim().is_empty() {
        Arc::new(InMemoryTestClaimCheckStore::new())
    } else {
        Arc::new(S3ClaimCheckStore::new(&args.s3_endpoint, &args.s3_bucket)?)
    };

    // Initialize Envoy xDS control plane and Envoy-routed / direct / in-memory scheduler node router.
    let xds = XdsControlPlane::new();
    let router: Arc<dyn SchedulerNodeRouter> = if !args.envoy_xds_router_url.trim().is_empty() {
        Arc::new(GrpcSchedulerNodeRouter::via_envoy(
            &args.envoy_xds_router_url,
        )?)
    } else if args.scylla_contact_points.trim().is_empty() {
        Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds.clone()))
    } else {
        Arc::new(GrpcSchedulerNodeRouter::direct_with_xds(
            xds.clone(),
            args.scheduler_node_port,
        )?)
    };
    // Keep Control Plane's xDS route table synced with ScyllaDB `shard_leases` so dashboard
    // job submissions, Phase 2 wheel evictions, and cluster topology views reflect live shard owners.
    if !args.scylla_contact_points.trim().is_empty() {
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
                    Err(err) => warn!(error = %err, "ops-dashboard xds shard_leases sync error"),
                }
            }
        });
    }

    // Wire IngressService, RecurringEngine, and the unified OpsDashboardService backend.
    let ingress = Arc::new(
        IngressService::new(
            args.total_shards,
            store.clone(),
            redis,
            producer.clone(),
            claim_check,
            xds.clone(),
            router,
        )
        .with_edge_store(edge_store)
        .with_local_region(args.local_region.clone()),
    );
    let recurring = Arc::new(RecurringEngine::new(ingress.clone()).with_store(store));
    let mut cp_service = OpsDashboardService::new(
        Arc::new(OpsDashboardStore::new()),
        ingress,
        recurring,
        xds,
        producer,
    );
    if !args.clickhouse_url.trim().is_empty() {
        let ch = Arc::new(ClickHouseAnalyticsStore::new(&args.clickhouse_url)?);
        // Ensure ClickHouse tables exist asynchronously so `ops-dashboard` starts serving immediately
        // and self-heals if ClickHouse finishes booting after `ops-dashboard`.
        let ch_init = ch.clone();
        let ch_url = args.clickhouse_url.clone();
        tokio::spawn(async move {
            let mut attempt = 0u32;
            loop {
                attempt += 1;
                match ch_init.ensure_schema().await {
                    Ok(()) => {
                        info!(url = %ch_url, attempt, "ClickHouse analytics schema initialized");
                        break;
                    }
                    Err(err) => {
                        warn!(attempt, error = %err, "ClickHouse schema init retrying");
                        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                    }
                }
            }
        });
        cp_service = cp_service.with_clickhouse(ch);
    }
    let cp = Arc::new(cp_service);

    // Background Kafka consumer ingesting both `jobs.events.lifecycle` AND `jobs.dlq.tier{0,1,2}`
    // emitted by all regional pods so the Control Plane Dashboard reflects live cross-pod job
    // transitions and real dead-lettered jobs for triage & replay.
    if !args.kafka_brokers.trim().is_empty() {
        let brokers = args.kafka_brokers.clone();
        let rack = args.local_region.clone();
        let cp_bg = cp.clone();
        tokio::spawn(async move {
            let cfg = build_consumer_config(
                PriorityTier::Tier1,
                &brokers,
                "ops-dashboard-lifecycle-group",
                &rack,
            );
            let dlq_t0 = PriorityTier::Tier0.dlq_topic();
            let dlq_t1 = PriorityTier::Tier1.dlq_topic();
            let dlq_t2 = PriorityTier::Tier2.dlq_topic();
            let topics = [
                PriorityTier::lifecycle_topic(),
                dlq_t0.as_str(),
                dlq_t1.as_str(),
                dlq_t2.as_str(),
            ];
            match cfg.create::<StreamConsumer>() {
                Ok(consumer) => {
                    if let Err(err) = consumer.subscribe(&topics) {
                        warn!(error = %err, "ops-dashboard lifecycle/dlq kafka subscribe failed");
                        return;
                    }
                    loop {
                        match consumer.recv().await {
                            Ok(msg) => {
                                if let Some(payload) = msg.payload() {
                                    if msg.topic() == PriorityTier::lifecycle_topic() {
                                        if let Ok(ev) =
                                            serde_json::from_slice::<LifecycleEvent>(payload)
                                        {
                                            cp_bg.record_lifecycle_event(ev).await;
                                        }
                                    } else if let Ok(env) =
                                        serde_json::from_slice::<TaskExecutionEnvelope>(payload)
                                    {
                                        // Extract `x-error-fingerprint` header if present on the DLQ record.
                                        let mut fp = "DLQ_UNCLASSIFIED".to_string();
                                        if let Some(hdrs) = msg.headers() {
                                            for i in 0..hdrs.count() {
                                                let h = hdrs.get(i);
                                                if h.key == HEADER_ERROR_FINGERPRINT {
                                                    if let Some(val) = h
                                                        .value
                                                        .and_then(|b| std::str::from_utf8(b).ok())
                                                    {
                                                        fp = val.to_string();
                                                    }
                                                }
                                            }
                                        }
                                        cp_bg
                                            .record_dlq_entry(DlqEntry {
                                                job_id: env.job_id.clone(),
                                                tenant_id: env.tenant_id.clone(),
                                                priority_tier: env.priority_tier,
                                                error_fingerprint: fp,
                                                error_message: format!(
                                                    "dead-lettered on {}",
                                                    msg.topic()
                                                ),
                                                envelope: env,
                                                replayed: false,
                                            })
                                            .await;
                                    }
                                }
                                let _ = consumer.commit_message(&msg, CommitMode::Async);
                            }
                            Err(err) => warn!(error = %err, "ops-dashboard lifecycle/dlq recv error"),
                        }
                    }
                }
                Err(err) => warn!(error = %err, "failed to create ops-dashboard lifecycle/dlq consumer"),
            }
        });
    }

    // Expose Prometheus metrics on a dedicated port separate from the dashboard/API listener.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "ops-dashboard metrics server exited");
        }
    });

    // Register dashboard UI, health, job, DLQ, schedule, and topology HTTP routes, then serve.
    let app = Router::new()
        .route("/", get(dashboard_ui_rpc::handle))
        .route("/healthz", get(|| async { "ok" }))
        .route("/api/v1/jobs/submit", post(submit_jobs_rpc::handle))
        .route(
            "/api/v1/jobs/:tenant_id/:job_id/cancel",
            post(cancel_job_rpc::handle),
        )
        .route("/api/v1/jobs", get(list_jobs_rpc::handle))
        .route("/api/v1/jobs/:job_id", get(get_job_rpc::handle))
        .route(
            "/api/v1/jobs/:tenant_id/:job_id",
            get(get_job_rpc::handle_with_tenant),
        )
        .route(
            "/api/v1/analytics/summary",
            get(analytics_summary_rpc::handle),
        )
        .route("/api/v1/analytics/slos", get(analytics_slos_rpc::handle))
        .route("/api/v1/dlq", get(list_dlq_rpc::handle))
        .route("/api/v1/dlq/simulate", post(simulate_dlq_rpc::handle))
        .route("/api/v1/dlq/:job_id/replay", post(replay_dlq_rpc::handle))
        .route(
            "/api/v1/schedules",
            get(list_schedules_rpc::handle).post(create_schedule_rpc::handle),
        )
        .route(
            "/api/v1/schedules/:id/pause",
            post(pause_schedule_rpc::handle),
        )
        .route(
            "/api/v1/schedules/:id/resume",
            post(resume_schedule_rpc::handle),
        )
        .route(
            "/api/v1/cluster/topology",
            get(cluster_topology_rpc::handle),
        )
        .with_state(cp);

    let listener = tokio::net::TcpListener::bind(args.listen_addr).await?;
    info!(addr = %args.listen_addr, "ops-dashboard dashboard & API listening");
    axum::serve(listener, app).await?;
    Ok(())
}
