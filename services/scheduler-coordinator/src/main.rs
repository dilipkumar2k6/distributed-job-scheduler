//! Binary entrypoint for `scheduler-coordinator`.
//!
//! Boots a stateless Coordinator replica participating in a 3-AZ `etcd` Raft group,
//! exposes the pure `tonic` gRPC control plane (`:50052`), the native Envoy v3 gRPC
//! Delta-xDS + `XdsInspectionService` server (`:18000`), and Prometheus `/metrics` (`:9094`).

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use proto_gen::envoy::service::cluster::v3::cluster_discovery_service_server::ClusterDiscoveryServiceServer;
use proto_gen::envoy::service::route::v3::route_discovery_service_server::RouteDiscoveryServiceServer;
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::scheduler_coordinator_service_server::{
    SchedulerCoordinatorService, SchedulerCoordinatorServiceServer,
};
use proto_gen::scheduler::v1::xds_inspection_service_server::{
    XdsInspectionService, XdsInspectionServiceServer,
};
use scheduler_coordinator::coordinator::{CoordinatorConfig, SchedulerCoordinator};
use scheduler_coordinator::election::{EtcdLeaderElector, LeaderElector};
use scheduler_coordinator::in_memory_test_leader_elector::InMemoryTestLeaderElector;
use scheduler_coordinator::xds_clusters_rpc::EnvoyCdsGrpcServer;
use scheduler_coordinator::xds_routes_rpc::EnvoyRdsGrpcServer;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_coordinator::{
    drain_node_rpc, get_leader_rpc, heartbeat_node_rpc, register_node_rpc, xds_ack_rpc,
    xds_snapshot_rpc,
};
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::{ScyllaShardStore, ShardStore};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tonic::{Request, Response, Status};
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

/// Thin `tonic` gRPC service adapter delegating each control-plane RPC to its dedicated module.
struct CoordinatorGrpcServer {
    coord: Arc<SchedulerCoordinator>,
}

#[tonic::async_trait]
impl SchedulerCoordinatorService for CoordinatorGrpcServer {
    async fn register_scheduler_node(
        &self,
        request: Request<pb::RegisterSchedulerNodeRequest>,
    ) -> Result<Response<pb::RegisterSchedulerNodeResponse>, Status> {
        register_node_rpc::handle(&self.coord, request).await
    }

    async fn heartbeat(
        &self,
        request: Request<pb::HeartbeatRequest>,
    ) -> Result<Response<pb::HeartbeatResponse>, Status> {
        heartbeat_node_rpc::handle(&self.coord, request).await
    }

    async fn shard_assigned_ack(
        &self,
        _request: Request<pb::ShardAssignedAckRequest>,
    ) -> Result<Response<pb::ShardAssignedAckResponse>, Status> {
        Ok(Response::new(pb::ShardAssignedAckResponse {
            acknowledged: true,
        }))
    }

    async fn drain_node(
        &self,
        request: Request<pb::DrainNodeRequest>,
    ) -> Result<Response<pb::DrainNodeResponse>, Status> {
        drain_node_rpc::handle(&self.coord, request).await
    }

    async fn get_leader(
        &self,
        request: Request<pb::GetLeaderRequest>,
    ) -> Result<Response<pb::GetLeaderResponse>, Status> {
        get_leader_rpc::handle(&self.coord, request).await
    }
}

/// Thin `tonic` gRPC adapter for `XdsInspectionService` on `:18000`.
struct XdsInspectionGrpcServer {
    coord: Arc<SchedulerCoordinator>,
}

#[tonic::async_trait]
impl XdsInspectionService for XdsInspectionGrpcServer {
    async fn get_snapshot(
        &self,
        request: Request<pb::GetXdsSnapshotRequest>,
    ) -> Result<Response<pb::GetXdsSnapshotResponse>, Status> {
        xds_snapshot_rpc::handle(&self.coord, request).await
    }

    async fn record_ack(
        &self,
        request: Request<pb::RecordXdsAckRequest>,
    ) -> Result<Response<pb::RecordXdsAckResponse>, Status> {
        xds_ack_rpc::handle(&self.coord, request).await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();

    // Wire etcd Raft elector and ScyllaDB ShardStore (in-memory fallbacks when unset for local dev).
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
    let _ = coord.try_become_leader().await?;

    // Background 500ms dead-node failover + 10s orphan reconciliation loop.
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

    // Spawn Prometheus `/metrics` server.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_addr = args.metrics_addr;
    tokio::spawn(async move {
        if let Err(err) = serve_metrics(metrics_addr, metrics).await {
            warn!(error = %err, "coordinator metrics server exited");
        }
    });

    // Spawn native Envoy v3 gRPC Delta-xDS + XdsInspectionService on :18000.
    let xds_coord = coord.clone();
    let xds_addr = args.xds_addr;
    tokio::spawn(async move {
        let (mut xds_health_rep, xds_health_svc) = tonic_health::server::health_reporter();
        xds_health_rep
            .set_serving::<XdsInspectionServiceServer<XdsInspectionGrpcServer>>()
            .await;
        info!(%xds_addr, "Envoy v3 gRPC Delta-xDS server listening");
        if let Err(err) = tonic::transport::Server::builder()
            .add_service(xds_health_svc)
            .add_service(RouteDiscoveryServiceServer::new(EnvoyRdsGrpcServer {
                coord: xds_coord.clone(),
            }))
            .add_service(ClusterDiscoveryServiceServer::new(EnvoyCdsGrpcServer {
                coord: xds_coord.clone(),
            }))
            .add_service(XdsInspectionServiceServer::new(XdsInspectionGrpcServer {
                coord: xds_coord,
            }))
            .serve(xds_addr)
            .await
        {
            warn!(error = %err, "Envoy gRPC Delta-xDS server exited");
        }
    });

    // Start pure `tonic` gRPC control plane + standard gRPC health service on :50052.
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<SchedulerCoordinatorServiceServer<CoordinatorGrpcServer>>()
        .await;

    info!(addr = %args.control_addr, "scheduler-coordinator gRPC control plane listening");
    tonic::transport::Server::builder()
        .add_service(health_service)
        .add_service(SchedulerCoordinatorServiceServer::new(
            CoordinatorGrpcServer { coord },
        ))
        .serve(args.control_addr)
        .await?;
    Ok(())
}
