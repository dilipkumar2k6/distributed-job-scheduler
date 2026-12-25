//! Recurring Engine pure `tonic` gRPC binary serving `scheduler.v1.RecurringScheduleService`
//! on `:50053`, Kafka baton consumer (`jobs.recurring.project`), 30s stall reconciler, and
//! Prometheus `/metrics` on `:9096`.

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use ingress_service::batch_submit_client::{BatchSubmitClient, GrpcBatchSubmitClient};
use ingress_service::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
use ingress_service::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
use ingress_service::ingress_service::IngressService;
use ingress_service::payload_offload_store::{ClaimCheckStore, S3ClaimCheckStore};
use ingress_service::scheduler_node_router::{GrpcSchedulerNodeRouter, SchedulerNodeRouter};
use kafka_kit::build_consumer_config;
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{DispatchProducer, KafkaDispatchProducer};
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::recurring_schedule_service_server::{
    RecurringScheduleService, RecurringScheduleServiceServer,
};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use recurring_engine::recurring_engine::{RecurringBaton, RecurringEngine};
use recurring_engine::{
    cancel_schedule_rpc, create_schedule_rpc, handle_baton_rpc, list_schedules_rpc,
    pause_schedule_rpc, resume_schedule_rpc,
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
use tonic::{Request, Response, Status};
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
    /// Production Ingress Service gRPC URL (e.g. `http://ingress-service:50050`).
    #[arg(long, env = "INGRESS_SERVICE_URL", default_value = "")]
    ingress_service_url: String,
    #[arg(long, env = "SCHEDULER_NODE_GRPC_PORT", default_value_t = 50051)]
    scheduler_node_port: u16,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:50053")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9096")]
    metrics_addr: SocketAddr,
}

/// Thin `tonic` gRPC service adapter delegating each RPC to its dedicated module.
struct RecurringGrpcServer {
    engine: Arc<RecurringEngine>,
}

#[tonic::async_trait]
impl RecurringScheduleService for RecurringGrpcServer {
    async fn list_schedules(
        &self,
        request: Request<pb::ListSchedulesRequest>,
    ) -> Result<Response<pb::ListSchedulesResponse>, Status> {
        list_schedules_rpc::handle(&self.engine, request).await
    }

    async fn create_schedule(
        &self,
        request: Request<pb::CreateScheduleRequest>,
    ) -> Result<Response<pb::CreateScheduleResponse>, Status> {
        create_schedule_rpc::handle(&self.engine, request).await
    }

    async fn pause_schedule(
        &self,
        request: Request<pb::ScheduleIdRequest>,
    ) -> Result<Response<pb::ScheduleMutationResponse>, Status> {
        pause_schedule_rpc::handle(&self.engine, request).await
    }

    async fn resume_schedule(
        &self,
        request: Request<pb::ScheduleIdRequest>,
    ) -> Result<Response<pb::ScheduleMutationResponse>, Status> {
        resume_schedule_rpc::handle(&self.engine, request).await
    }

    async fn cancel_schedule_series(
        &self,
        request: Request<pb::ScheduleIdRequest>,
    ) -> Result<Response<pb::ScheduleMutationResponse>, Status> {
        cancel_schedule_rpc::handle(&self.engine, request).await
    }

    async fn handle_baton(
        &self,
        request: Request<pb::HandleBatonRequest>,
    ) -> Result<Response<pb::HandleBatonResponse>, Status> {
        handle_baton_rpc::handle(&self.engine, request).await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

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

    let ingress_client: Arc<dyn BatchSubmitClient> = if !args.ingress_service_url.trim().is_empty()
    {
        info!(url = %args.ingress_service_url, "recurring-engine using remote GrpcBatchSubmitClient");
        Arc::new(GrpcBatchSubmitClient::new(&args.ingress_service_url)?)
    } else {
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

        let xds = XdsControlPlane::new();
        let router: Arc<dyn SchedulerNodeRouter> = if args.scylla_contact_points.trim().is_empty() {
            Arc::new(InMemoryTestSchedulerNodeRouter::with_xds(xds.clone()))
        } else {
            let xds_sync = xds.clone();
            let store_sync = store.clone();
            let node_port = args.scheduler_node_port;
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(500));
                loop {
                    interval.tick().await;
                    match store_sync.list_shard_leases(None).await {
                        Ok(leases) => {
                            let _ = xds_sync.reconcile_from_leases(&leases, |owner| {
                                format!("{owner}:{node_port}")
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "recurring-engine xds shard_leases sync error")
                        }
                    }
                }
            });
            Arc::new(GrpcSchedulerNodeRouter::direct_with_xds(
                xds.clone(),
                args.scheduler_node_port,
            )?)
        };

        Arc::new(
            IngressService::new(
                args.total_shards,
                store.clone(),
                redis,
                producer,
                claim_check,
                xds,
                router,
            )
            .with_edge_store(edge_store)
            .with_local_region(args.local_region.clone()),
        )
    };

    let engine = Arc::new(RecurringEngine::new(ingress_client).with_store(store));
    match engine.hydrate_from_store().await {
        Ok(n) => info!(loaded_schedules = n, "hydrated recurring schedules from ScyllaDB"),
        Err(err) => warn!(error = %err, "failed to hydrate recurring schedules from ScyllaDB"),
    }

    // Section 5.7 Self-Healing Reconciliation Daemon (30s).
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

    // Background Kafka consumer for `jobs.recurring.project` baton passes.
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

    // Serve Prometheus `/metrics` on dedicated port.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "recurring-engine metrics server exited");
        }
    });

    // Start pure `tonic` gRPC server + standard gRPC health service on :50053.
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<RecurringScheduleServiceServer<RecurringGrpcServer>>()
        .await;

    info!(addr = %args.listen_addr, "recurring-engine gRPC server listening");
    tonic::transport::Server::builder()
        .add_service(health_service)
        .add_service(RecurringScheduleServiceServer::new(RecurringGrpcServer {
            engine,
        }))
        .serve(args.listen_addr)
        .await?;
    Ok(())
}
