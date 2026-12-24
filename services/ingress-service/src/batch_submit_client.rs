//! Transport interface for internal services (e.g., `recurring-engine`) to submit recurring child
//! jobs and trigger 4-phase cancellation against `ingress-service`.
//!
//! - Production implementation: [`GrpcBatchSubmitClient`] (calls `JobSchedulerService/{BatchSubmitJobs,CancelJob}`
//!   over `tonic` gRPC so `recurring-engine` stays decoupled from `ingress-service`'s storage/broker connections).
//! - In-process implementation: `IngressService` itself implements [`BatchSubmitClient`] for
//!   deterministic single-process integration tests.

use crate::ingress_models::{CancelJobResult, HorizonBand, SubmitJobItem, SubmitJobResult};
use crate::ingress_service::IngressService;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::job_scheduler_service_client::JobSchedulerServiceClient;
use proto_gen::{retry_to_proto, target_to_proto, tier_from_proto, tier_to_proto};

/// Client interface for internal callers submitting batches or cancelling jobs via `ingress-service`.
#[async_trait]
pub trait BatchSubmitClient: Send + Sync {
    async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>>;

    async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult>;
}

#[async_trait]
impl BatchSubmitClient for IngressService {
    async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        IngressService::submit_batch(self, items, now_ms).await
    }

    async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        IngressService::cancel_job(self, tenant_id, job_id).await
    }
}

/// Production `tonic` gRPC client calling `ingress-service`'s `JobSchedulerService` (`:50050`).
#[derive(Clone)]
pub struct GrpcBatchSubmitClient {
    base_url: String,
}

/// Backwards-compatible alias for callers referring to `HttpBatchSubmitClient`.
pub type HttpBatchSubmitClient = GrpcBatchSubmitClient;

impl GrpcBatchSubmitClient {
    /// Creates a gRPC client targeting `ingress_base_url` (e.g. `http://ingress-service:50050`).
    pub fn new(ingress_base_url: &str) -> Result<Self> {
        Ok(Self {
            base_url: ingress_base_url.trim_end_matches('/').to_string(),
        })
    }
}

fn parse_band(s: &str) -> HorizonBand {
    match s {
        "BAND1_IMMEDIATE" => HorizonBand::Band1Immediate,
        "BAND2_NEAR_FUTURE" => HorizonBand::Band2NearFuture,
        "BAND3_SHORT_FUTURE" => HorizonBand::Band3ShortFuture,
        _ => HorizonBand::Band4FarFuture,
    }
}

#[async_trait]
impl BatchSubmitClient for GrpcBatchSubmitClient {
    async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        _now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let tenant_id = items[0].tenant_id.clone();
        let pb_jobs: Vec<pb::SubmitJobItem> = items
            .into_iter()
            .map(|i| pb::SubmitJobItem {
                idempotency_key: i.idempotency_key,
                job_type: String::new(),
                scheduled_epoch_ms: i.scheduled_epoch_ms,
                deadline_epoch_ms: i.deadline_epoch_ms.unwrap_or(0),
                priority_tier: tier_to_proto(i.requested_tier),
                execution_target: Some(target_to_proto(&i.execution_target)),
                payload_descriptor: Some(pb::PayloadDescriptor {
                    inline_payload: i.payload_bytes,
                    claim_check_uri: String::new(),
                    content_type: "application/json".to_string(),
                }),
                retry_policy: Some(retry_to_proto(&i.retry_policy)),
                is_recurring: i.is_recurring,
                parent_job_id: i.parent_job_id.unwrap_or_default(),
            })
            .collect();

        let mut client = JobSchedulerServiceClient::connect(self.base_url.clone()).await?;
        let resp = client
            .batch_submit_jobs(pb::BatchSubmitJobsRequest {
                tenant_id,
                jobs: pb_jobs,
            })
            .await
            .map_err(|s| anyhow!("remote gRPC BatchSubmitJobs failed: {s}"))?
            .into_inner();

        Ok(resp
            .results
            .into_iter()
            .map(|r| SubmitJobResult {
                job_id: r.job_id,
                virtual_shard_id: r.virtual_shard_id,
                assigned_tier: tier_from_proto(r.assigned_tier),
                clamped: r.clamped,
                band: parse_band(&r.band),
                deduplicated: r.deduplicated,
                claim_check_uri: if r.claim_check_uri.is_empty() {
                    None
                } else {
                    Some(r.claim_check_uri)
                },
            })
            .collect())
    }

    async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        let mut client = JobSchedulerServiceClient::connect(self.base_url.clone()).await?;
        let resp = client
            .cancel_job(pb::CancelJobRequest {
                tenant_id: tenant_id.to_string(),
                job_id: job_id.to_string(),
            })
            .await
            .map_err(|s| anyhow!("remote gRPC CancelJob failed: {s}"))?
            .into_inner();

        Ok(CancelJobResult {
            job_id: resp.job_id,
            tenant_id: tenant_id.to_string(),
            phase1_redis_tombstoned: resp.phase1_redis_tombstoned,
            phase2_scylla_cancelled: resp.phase2_scylla_cancelled,
            phase2_wheel_evicted: resp.phase2_wheel_evicted,
            phase3_lifecycle_emitted: resp.phase3_lifecycle_emitted,
        })
    }
}
