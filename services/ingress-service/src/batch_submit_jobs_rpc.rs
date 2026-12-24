//! gRPC `JobSchedulerService/BatchSubmitJobs` RPC handler (`:50050`).
//!
//! **Invoked by**: External client SDKs via Regional Envoy Geo-LB / API Gateway (`:50050`),
//! `recurring-engine` (`GrpcBatchSubmitClient` via `INGRESS_SERVICE_URL`),
//! `dispatch-worker` (retry resubmissions), `tools/job-gen`, and `tools/sovereign-e2e`.
//!
//! No caller supplies `job_id` (`ingress-service` always mints UUIDv7 for regular jobs
//! and deterministic UUIDv5 for recurring child projections). Strips `data_residency`
//! so `tenant_policies` remains the sole Data Sovereignty source of truth, and maps
//! `SOVEREIGNTY_VIOLATION` rejections to `Status::permission_denied`.

use crate::ingress_models::{HorizonBand, SubmitJobItem};
use crate::ingress_service::IngressService;
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use proto_gen::{retry_from_proto, target_from_proto, tier_from_proto, tier_to_proto};
use std::sync::Arc;
use tonic::{Request, Response, Status};

fn band_label(b: HorizonBand) -> &'static str {
    match b {
        HorizonBand::Band1Immediate => "BAND1_IMMEDIATE",
        HorizonBand::Band2NearFuture => "BAND2_NEAR_FUTURE",
        HorizonBand::Band3ShortFuture => "BAND3_SHORT_FUTURE",
        HorizonBand::Band4FarFuture => "BAND4_FAR_FUTURE",
    }
}

/// Handles `scheduler.v1.JobSchedulerService/BatchSubmitJobs`.
pub async fn handle(
    svc: &Arc<IngressService>,
    request: Request<pb::BatchSubmitJobsRequest>,
) -> Result<Response<pb::BatchSubmitJobsResponse>, Status> {
    let req = request.into_inner();
    let tenant_id = req.tenant_id;

    // Convert protobuf items into domain `SubmitJobItem`s; `data_residency` is always stripped.
    let items: Vec<SubmitJobItem> = req
        .jobs
        .into_iter()
        .map(|j| SubmitJobItem {
            tenant_id: tenant_id.clone(),
            idempotency_key: j.idempotency_key,
            requested_tier: tier_from_proto(j.priority_tier),
            scheduled_epoch_ms: j.scheduled_epoch_ms,
            deadline_epoch_ms: if j.deadline_epoch_ms == 0 {
                None
            } else {
                Some(j.deadline_epoch_ms)
            },
            execution_target: target_from_proto(j.execution_target),
            payload_bytes: j
                .payload_descriptor
                .map(|p| p.inline_payload)
                .unwrap_or_default(),
            retry_policy: retry_from_proto(j.retry_policy),
            is_recurring: j.is_recurring,
            parent_job_id: if j.parent_job_id.is_empty() {
                None
            } else {
                Some(j.parent_job_id)
            },
            data_residency: None,
        })
        .collect();

    let idemp_keys: Vec<String> = items.iter().map(|i| i.idempotency_key.clone()).collect();

    match svc
        .submit_public_batch(items, Utc::now().timestamp_millis())
        .await
    {
        Ok(res) => {
            let pb_results: Vec<pb::SubmitJobResult> = res
                .into_iter()
                .zip(idemp_keys)
                .map(|(r, idemp)| pb::SubmitJobResult {
                    job_id: r.job_id,
                    idempotency_key: idemp,
                    deduplicated: r.deduplicated,
                    error: String::new(),
                    virtual_shard_id: r.virtual_shard_id,
                    assigned_tier: tier_to_proto(r.assigned_tier),
                    clamped: r.clamped,
                    band: band_label(r.band).to_string(),
                    claim_check_uri: r.claim_check_uri.unwrap_or_default(),
                })
                .collect();
            let total_submitted = pb_results.len() as u32;
            Ok(Response::new(pb::BatchSubmitJobsResponse {
                total_submitted,
                results: pb_results,
            }))
        }
        Err(err) => {
            let msg = err.to_string();
            if msg.contains("SOVEREIGNTY_VIOLATION") {
                Err(Status::permission_denied(msg))
            } else {
                Err(Status::invalid_argument(msg))
            }
        }
    }
}
