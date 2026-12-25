//! Ingress Service pure `tonic` gRPC binary exposing `scheduler.v1.JobSchedulerService`
//! (`BatchSubmitJobs`, `CancelJob`) on `:50050` and Prometheus `/metrics` on `:9095`.

use anyhow::Result;
use clap::Parser;
use ingress_service::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore;
use ingress_service::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter;
use ingress_service::ingress_service::IngressService;
use ingress_service::payload_offload_store::{ClaimCheckStore, S3ClaimCheckStore};
use ingress_service::scheduler_node_router::{GrpcSchedulerNodeRouter, SchedulerNodeRouter};
use ingress_service::{batch_submit_jobs_rpc, cancel_job_rpc};
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{
    DispatchProducer, DualClusterDispatchProducer, KafkaDispatchProducer,
};
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::job_scheduler_service_server::{
    JobSchedulerService, JobSchedulerServiceServer,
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
    /// Optional Envoy Delta-xDS Smart-LB gRPC URL (e.g. `http://envoy-shard-router:15001`).
    #[arg(long, env = "ENVOY_XDS_ROUTER_URL", default_value = "")]
    envoy_xds_router_url: String,
    #[arg(long, env = "SCHEDULER_NODE_GRPC_PORT", default_value_t = 50051)]
    scheduler_node_port: u16,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:50050")]
    listen_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9095")]
    metrics_addr: SocketAddr,
}

/// Thin `tonic` gRPC service adapter delegating each RPC to its dedicated module.
struct IngressGrpcServer {
    svc: Arc<IngressService>,
}

#[tonic::async_trait]
impl JobSchedulerService for IngressGrpcServer {
    async fn batch_submit_jobs(
        &self,
        request: Request<pb::BatchSubmitJobsRequest>,
    ) -> Result<Response<pb::BatchSubmitJobsResponse>, Status> {
        batch_submit_jobs_rpc::handle(&self.svc, request).await
    }

    async fn get_job_status(
        &self,
        _request: Request<pb::GetJobStatusRequest>,
    ) -> Result<Response<pb::GetJobStatusResponse>, Status> {
        Err(Status::unimplemented(
            "GetJobStatus is served by the decoupled ops-dashboard read store",
        ))
    }

    async fn cancel_job(
        &self,
        request: Request<pb::CancelJobRequest>,
    ) -> Result<Response<pb::CancelJobResponse>, Status> {
        cancel_job_rpc::handle(&self.svc, request).await
    }

    async fn replay_dlq_jobs(
        &self,
        _request: Request<pb::ReplayDlqJobsRequest>,
    ) -> Result<Response<pb::ReplayDlqJobsResponse>, Status> {
        Err(Status::unimplemented(
            "ReplayDLQJobs is served by ops-dashboard",
        ))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Wire ScyllaDB, Redis, Kafka, Edge Redis, and S3 Claim-Check (in-memory fallbacks when unset).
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
        Arc::new(GrpcSchedulerNodeRouter::via_envoy(
            &args.envoy_xds_router_url,
        )?)
    } else if args.scylla_contact_points.trim().is_empty() {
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
                        let _ = xds_sync
                            .reconcile_from_leases(&leases, |owner| format!("{owner}:{node_port}"));
                    }
                    Err(err) => warn!(error = %err, "ingress xds shard_leases sync error"),
                }
            }
        });
        Arc::new(GrpcSchedulerNodeRouter::direct_with_xds(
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

    // Expose Prometheus `/metrics` on dedicated port.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "ingress metrics server exited");
        }
    });

    // Start pure `tonic` gRPC server + standard gRPC health service on :50050.
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<JobSchedulerServiceServer<IngressGrpcServer>>()
        .await;

    info!(addr = %args.listen_addr, "ingress-service gRPC server listening");
    tonic::transport::Server::builder()
        .add_service(health_service)
        .add_service(JobSchedulerServiceServer::new(IngressGrpcServer { svc }))
        .serve(args.listen_addr)
        .await?;
    Ok(())
}
