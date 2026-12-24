//! gRPC `InternalStagingService/StageTaskBatch` RPC handler (`:50051`).
//!
//! **Invoked by**: `ingress-service` (`GrpcSchedulerNodeRouter`) routed through
//! `envoy-shard-router` (`ENVOY_XDS_ROUTER_URL`, using `x-virtual-shard-id` +
//! Envoy-injected `x-shard-fencing-token` HTTP/2 metadata) to stage Band 1/2 jobs into RAM.

use crate::feeders::{StageError, StageTaskBatchRequest, StageTaskItem};
use crate::node::SchedulerNode;
use chrono::Utc;
use proto_gen::envelope_from_proto;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.InternalStagingService/StageTaskBatch`.
pub async fn handle(
    node: &Arc<SchedulerNode>,
    request: Request<pb::StageTaskBatchRequest>,
) -> Result<Response<pb::StageTaskBatchResponse>, Status> {
    // Extract Envoy-injected `x-shard-fencing-token` metadata when caller leaves fencing_token == 0.
    let meta_token = request
        .metadata()
        .get("x-shard-fencing-token")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    let inner = request.into_inner();
    let virtual_shard_id: u32 = inner
        .shard_id
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid shard_id '{}'", inner.shard_id)))?;
    let fencing_token = if inner.shard_fencing_token == 0 {
        meta_token.unwrap_or(0)
    } else {
        inner.shard_fencing_token
    };

    // Convert protobuf task envelopes into domain `StageTaskItem`s for the timing wheel.
    let tasks: Vec<StageTaskItem> = inner
        .tasks
        .into_iter()
        .map(|env| StageTaskItem {
            is_recurring: !env.parent_job_id.is_empty(),
            envelope: envelope_from_proto(env),
        })
        .collect();

    let domain_req = StageTaskBatchRequest {
        virtual_shard_id,
        fencing_token,
        tasks,
    };

    match node
        .stage_task_batch(domain_req, Utc::now().timestamp_millis())
        .await
    {
        Ok(resp) => Ok(Response::new(pb::StageTaskBatchResponse {
            accepted_count: resp.staged_count as u32,
            deduplicated_count: resp.deduplicated_count as u32,
            stale_fencing_token: false,
            current_owner_hint: String::new(),
            current_token_hint: 0,
        })),
        Err(StageError::StaleFencingToken {
            current_owner_hint,
            current_token_hint,
            ..
        }) => Ok(Response::new(pb::StageTaskBatchResponse {
            accepted_count: 0,
            deduplicated_count: 0,
            stale_fencing_token: true,
            current_owner_hint,
            current_token_hint,
        })),
        Err(err) => Err(Status::unavailable(format!("{err:?}"))),
    }
}
