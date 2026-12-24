//! gRPC `XdsInspectionService/GetSnapshot` RPC handler (`:18000`).
//!
//! **Invoked by**: Ops Dashboard / SRE debugging tools and `tools/sovereign-e2e` inspecting
//! the live human-readable shard-to-node routing table.

use crate::coordinator::SchedulerCoordinator;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.XdsInspectionService/GetSnapshot`.
pub async fn handle(
    coord: &Arc<SchedulerCoordinator>,
    _request: Request<pb::GetXdsSnapshotRequest>,
) -> Result<Response<pb::GetXdsSnapshotResponse>, Status> {
    let snap = coord.xds.snapshot();
    let routes = snap
        .routes
        .into_iter()
        .map(|(shard_id, r)| pb::ShardRouteProto {
            virtual_shard_id: shard_id,
            owner_node_id: r.owner_node_id,
            owner_endpoint: r.grpc_endpoint,
            fencing_token: r.fencing_token,
        })
        .collect();
    Ok(Response::new(pb::GetXdsSnapshotResponse {
        version: snap.version,
        routes,
    }))
}
