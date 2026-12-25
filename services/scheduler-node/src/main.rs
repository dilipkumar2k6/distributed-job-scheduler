//! Binary entrypoint for `scheduler-node`.
//!
//! Boots a data-plane Scheduler Node running the 10ms timing-wheel tick loop,
//! 500ms monotonic watchdog + ScyllaDB Paxos LWT watermark checkpointing,
//! gRPC Coordinator registration/heartbeat loop, pure `tonic` gRPC staging & eviction
//! server (`:50051`), and Prometheus `/metrics` (`:9093`).

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;
use kafka_kit::producer::{
    DispatchProducer, DualClusterDispatchProducer, KafkaDispatchProducer,
};
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::internal_staging_service_server::{
    InternalStagingService, InternalStagingServiceServer,
};
use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
use redis_kit::{LeaseStore, RedisLeaseStore};
use scheduler_node::coordinator_heartbeat_client::{self, CoordinatorHeartbeatConfig};
use scheduler_node::node::SchedulerNode;
use scheduler_node::{evict_from_wheel_rpc, prepare_handoff_rpc, stage_task_batch_rpc};
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tonic::{Request, Response, Status};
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
    /// Coordinator gRPC Service URL (`http://scheduler-coordinator:50052`) for registration & 500ms heartbeats.
    #[arg(long, env = "COORDINATOR_URL", default_value = "")]
    coordinator_url: String,
    /// Headless Service DNS suffix used when redirected to a specific leader pod (`<leader_id>.<domain>:50052`).
    #[arg(
        long,
        env = "COORDINATOR_HEADLESS_DOMAIN",
        default_value = "scheduler-coordinator-headless"
    )]
    coordinator_headless_domain: String,
    #[arg(long, env = "CAPACITY_SHARDS", default_value_t = 64)]
    capacity_shards: usize,
    #[arg(long, env = "STAGE_ADDR", default_value = "0.0.0.0:50051")]
    stage_addr: SocketAddr,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9093")]
    metrics_addr: SocketAddr,
}

/// Thin `tonic` gRPC service adapter delegating each RPC to its dedicated module.
struct StagingGrpcServer {
    node: Arc<SchedulerNode>,
}

#[tonic::async_trait]
impl InternalStagingService for StagingGrpcServer {
    async fn stage_task_batch(
        &self,
        request: Request<pb::StageTaskBatchRequest>,
    ) -> Result<Response<pb::StageTaskBatchResponse>, Status> {
        stage_task_batch_rpc::handle(&self.node, request).await
    }

    async fn prepare_handoff(
        &self,
        request: Request<pb::PrepareHandoffRequest>,
    ) -> Result<Response<pb::PrepareHandoffResponse>, Status> {
        prepare_handoff_rpc::handle(&self.node, request).await
    }

    async fn evict_from_wheel(
        &self,
        request: Request<pb::EvictFromWheelRequest>,
    ) -> Result<Response<pb::EvictFromWheelResponse>, Status> {
        evict_from_wheel_rpc::handle(&self.node, request).await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Wire ScyllaDB, Redis, and Kafka dependencies (in-memory fallbacks when unset for local dev).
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

    // Spawn lock-free MPMC background CascadeWorkerPool (Wheel 1 [Tier 0] -> Wheel 0 [10ms]).
    let cascade_workers = std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 8))
        .unwrap_or(4);
    node.cascade_pool.spawn_workers(cascade_workers);

    // Background 3-cadence wheel tick (10ms Tier 0 / 100ms Tier 1 / 1s Tier 2 + T-1s W1->W0 cascade)
    // + 500ms watchdog/lease-sync/watermark + 5s Band 4 frontier sweep.
    let bg = node.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let mut ticks: u64 = 0;
        loop {
            tick.tick().await;
            ticks += 1;
            let now = Utc::now().timestamp_millis();
            if let Err(err) = bg.tick_10ms(now, ticks).await {
                warn!(error = %err, "wheel tick dispatch error");
            }
            if ticks % 50 == 0 {
                if let Err(err) = bg.sync_owned_shards_from_store(now, 1_800_000).await {
                    warn!(error = %err, "shard lease sync error");
                }
                let _ = bg.shard_table.enforce_watchdog();
                if let Err(err) = bg.dispatcher.flush_watermarks().await {
                    warn!(error = %err, "watermark flush error");
                }
            }
            if ticks % 500 == 0 {
                if let Err(err) = bg.run_band4_frontier_sweep(now, 1_800_000).await {
                    warn!(error = %err, "band 4 frontier sweep error");
                }
            }
        }
    });

    // Background gRPC Coordinator leader discovery, registration & 500ms heartbeat loop.
    coordinator_heartbeat_client::spawn_loop(
        node.clone(),
        CoordinatorHeartbeatConfig {
            coordinator_url: args.coordinator_url,
            headless_domain: args.coordinator_headless_domain,
            stage_port: args.stage_addr.port(),
            capacity_shards: args.capacity_shards,
        },
    );

    // Expose Prometheus `/metrics` on dedicated port.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "scheduler-node metrics server exited");
        }
    });

    // Start pure `tonic` gRPC server + standard gRPC health service on :50051.
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<InternalStagingServiceServer<StagingGrpcServer>>()
        .await;

    info!(addr = %args.stage_addr, "scheduler-node gRPC staging server listening");
    tonic::transport::Server::builder()
        .add_service(health_service)
        .add_service(InternalStagingServiceServer::new(StagingGrpcServer { node }))
        .serve(args.stage_addr)
        .await?;
    Ok(())
}
