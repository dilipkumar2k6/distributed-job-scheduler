//! `JobSchedulerService/GetJobStatus` gRPC RPC handler (`:50050`).
//!
//! **Invoked by**: External gRPC clients and internal services querying a job's live state.
//!
//! Executes the Section 14.2 3-tier live storage precedence waterfall directly on `ingress-service`'s
//! connected regional stores without fanning out state updates:
//! 1. **Tier 1 (`scheduler-idemp-redis`)**: `CANCELLED` > `COMPLETED`/`DEAD_LETTERED`/`FAILED` > `EXECUTING`
//! 2. **Tier 2 (`scheduler-edge-redis`)**: `job:raw:{tenant_id}:{job_id}` (10s RAW cache -> `SUBMITTED`)
//! 3. **Tier 3 (`ScyllaDB scheduler.job_lookup`)**: O(1) point lookup (`SCHEDULED` / `CANCELLED`)

use crate::ingress_service::IngressService;
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use tonic::{Request, Response, Status};
use tracing::warn;

fn parse_proto_state(raw: &str) -> i32 {
    match raw.trim().to_ascii_uppercase().as_str() {
        "SUBMITTED" => pb::JobLifecycleState::Submitted as i32,
        "SCHEDULED" | "STAGED" => pb::JobLifecycleState::Staged as i32,
        "DISPATCHED" => pb::JobLifecycleState::Dispatched as i32,
        "EXECUTING" | "CLAIMED" => pb::JobLifecycleState::Executing as i32,
        "COMPLETED" => pb::JobLifecycleState::Completed as i32,
        "RETRYING" => pb::JobLifecycleState::Retrying as i32,
        "FAILED" => pb::JobLifecycleState::Failed as i32,
        "DEAD_LETTERED" => pb::JobLifecycleState::DeadLettered as i32,
        "CANCELLED" => pb::JobLifecycleState::Cancelled as i32,
        "REPLAYED" => pb::JobLifecycleState::Replayed as i32,
        _ => pb::JobLifecycleState::Submitted as i32,
    }
}

/// Handles `scheduler.v1.JobSchedulerService/GetJobStatus`.
pub async fn handle(
    svc: &IngressService,
    request: Request<pb::GetJobStatusRequest>,
) -> Result<Response<pb::GetJobStatusResponse>, Status> {
    let req = request.into_inner();
    if req.tenant_id.trim().is_empty() || req.job_id.trim().is_empty() {
        return Err(Status::invalid_argument(
            "tenant_id and job_id are required",
        ));
    }

    let now_ms = Utc::now().timestamp_millis();

    // Tier 1: `scheduler-idemp-redis` (CANCELLED > COMPLETED/DEAD_LETTERED/FAILED > EXECUTING).
    match svc
        .lease_store()
        .get_job_live_status(&req.tenant_id, &req.job_id)
        .await
    {
        Ok(Some(status_str)) => {
            return Ok(Response::new(pb::GetJobStatusResponse {
                job_id: req.job_id,
                state: parse_proto_state(&status_str),
                updated_epoch_ms: now_ms,
            }));
        }
        Ok(None) => {}
        Err(err) => warn!(job_id = %req.job_id, error = %err, "gRPC GetJobStatus Tier 1 (idemp-redis) failed"),
    }

    // Tier 2: `scheduler-edge-redis` 10s Read-After-Write barrier (`job:raw:{tenant_id}:{job_id}`).
    match svc
        .edge_store()
        .get_raw_status(&req.tenant_id, &req.job_id)
        .await
    {
        Ok(Some(raw_json)) => {
            let parsed: serde_json::Value = serde_json::from_str(&raw_json).unwrap_or_default();
            let state = parsed
                .get("state")
                .and_then(|v| v.as_str())
                .map(parse_proto_state)
                .unwrap_or(pb::JobLifecycleState::Submitted as i32);
            return Ok(Response::new(pb::GetJobStatusResponse {
                job_id: req.job_id,
                state,
                updated_epoch_ms: now_ms,
            }));
        }
        Ok(None) => {}
        Err(err) => warn!(job_id = %req.job_id, error = %err, "gRPC GetJobStatus Tier 2 (edge-redis) failed"),
    }

    // Tier 3: ScyllaDB `scheduler.job_lookup` O(1) point lookup (Bands 3 & 4 durable index).
    match svc
        .shard_store()
        .lookup_job(&req.tenant_id, &req.job_id)
        .await
    {
        Ok(Some(row)) => {
            return Ok(Response::new(pb::GetJobStatusResponse {
                job_id: req.job_id,
                state: parse_proto_state(&row.job_status),
                updated_epoch_ms: row.scheduled_time,
            }));
        }
        Ok(None) => {}
        Err(err) => warn!(job_id = %req.job_id, error = %err, "gRPC GetJobStatus Tier 3 (scylla job_lookup) failed"),
    }

    Err(Status::not_found(format!("job {} not found", req.job_id)))
}
