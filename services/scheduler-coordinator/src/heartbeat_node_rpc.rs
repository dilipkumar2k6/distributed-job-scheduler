//! gRPC `SchedulerCoordinatorService/Heartbeat` RPC handler (`:50052`).
//!
//! **Invoked by**: `scheduler-node` pods (`coordinator_heartbeat_client::spawn_loop` every
//! `500ms` to report liveness, owned shards, and CPU/RAM load to the Primary Coordinator).

use crate::coordinator::{HeartbeatRequest, SchedulerCoordinator};
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.SchedulerCoordinatorService/Heartbeat`.
pub async fn handle(
    coord: &Arc<SchedulerCoordinator>,
    request: Request<pb::HeartbeatRequest>,
) -> Result<Response<pb::HeartbeatResponse>, Status> {
    let now_ms = Utc::now().timestamp_millis();

    // Standby replicas reject heartbeats and return `leader_id` so nodes re-pin to the Primary.
    if !coord.is_leader() {
        let leader_id = coord.current_leader_id().await.unwrap_or_default();
        return Ok(Response::new(pb::HeartbeatResponse {
            lease_renewed: false,
            server_time_ms: now_ms,
            newly_assigned: Vec::new(),
            revoked_shard_ids: Vec::new(),
            leader_id,
        }));
    }

    let req = request.into_inner();
    let owned_shards: Vec<u32> = req
        .active_shards
        .iter()
        .filter_map(|s| s.shard_id.parse::<u32>().ok())
        .collect();
    let (cpu, ram) = req
        .load
        .map(|l| (l.cpu_utilization as f32, l.ram_utilization as f32))
        .unwrap_or((0.20, 0.25));

    let accepted = coord.record_heartbeat(
        HeartbeatRequest {
            node_id: req.node_id,
            owned_shards,
            ram_utilization: ram,
            cpu_utilization: cpu,
        },
        now_ms,
    );

    Ok(Response::new(pb::HeartbeatResponse {
        lease_renewed: accepted,
        server_time_ms: now_ms,
        newly_assigned: Vec::new(),
        revoked_shard_ids: Vec::new(),
        leader_id: coord.config.coordinator_id.clone(),
    }))
}
