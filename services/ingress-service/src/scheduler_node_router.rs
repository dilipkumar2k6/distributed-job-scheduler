//! Shard-aware gRPC routing interface and production `tonic` implementation (`GrpcSchedulerNodeRouter`)
//! used by `IngressService` to dispatch `StageTaskBatch` and `EvictFromWheel` RPCs to `scheduler-node`.
//!
//! Two operating modes:
//! 1. **Envoy gRPC Delta-xDS Smart-LB (`via_envoy`)**: sends gRPC directly to `envoy-shard-router:15001`
//!    carrying `x-virtual-shard-id` metadata; Envoy routes to the owning `scheduler-node:50051` and
//!    injects `x-shard-fencing-token`.
//! 2. **Direct-xDS fallback (`direct_with_xds`)**: resolves the owning `scheduler-node` endpoint from
//!    an in-process `XdsControlPlane` snapshot and calls `scheduler-node:50051` directly over gRPC.

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use proto_gen::envelope_to_proto;
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::internal_staging_service_client::InternalStagingServiceClient;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_node::feeders::StageTaskBatchRequest;
use tonic::metadata::MetadataValue;
use tonic::Request;

/// Transport interface decoupling `IngressService` from `scheduler-node` pod discovery.
#[async_trait]
pub trait SchedulerNodeRouter: Send + Sync {
    async fn stage_batch(&self, req: StageTaskBatchRequest, now_ms: i64) -> Result<()>;

    async fn evict_job(&self, virtual_shard_id: u32, job_id: &str) -> Result<bool>;
}

/// Production `tonic` gRPC implementation of [`SchedulerNodeRouter`].
#[derive(Clone)]
pub struct GrpcSchedulerNodeRouter {
    envoy_router_url: Option<String>,
    direct_xds: Option<XdsControlPlane>,
    default_node_port: u16,
}

/// Backwards-compatible alias for callers referring to `HttpSchedulerNodeRouter`.
pub type HttpSchedulerNodeRouter = GrpcSchedulerNodeRouter;

impl GrpcSchedulerNodeRouter {
    /// Routes all staging & eviction gRPCs through the regional Envoy Delta-xDS Smart-LB.
    pub fn via_envoy(envoy_router_url: &str) -> Result<Self> {
        Ok(Self {
            envoy_router_url: Some(envoy_router_url.trim_end_matches('/').to_string()),
            direct_xds: None,
            default_node_port: 50051,
        })
    }

    /// Direct-xDS fallback when no Envoy sidecar is deployed (resolves owner pod from `XdsControlPlane`).
    pub fn direct_with_xds(xds: XdsControlPlane, default_node_port: u16) -> Result<Self> {
        Ok(Self {
            envoy_router_url: None,
            direct_xds: Some(xds),
            default_node_port,
        })
    }

    /// Resolves `(endpoint_url, fencing_token)` for `virtual_shard_id`.
    fn resolve_target(&self, virtual_shard_id: u32) -> Result<(String, u64)> {
        if let Some(ref envoy_url) = self.envoy_router_url {
            return Ok((envoy_url.clone(), 0));
        }
        let xds = self
            .direct_xds
            .as_ref()
            .ok_or_else(|| anyhow!("no Envoy router or direct xDS configured"))?;
        let route = xds
            .route_for_shard(virtual_shard_id)
            .ok_or_else(|| anyhow!("no xDS route for shard {virtual_shard_id}"))?;
        let ep = if route.grpc_endpoint.contains(':') {
            format!("http://{}", route.grpc_endpoint)
        } else {
            format!("http://{}:{}", route.grpc_endpoint, self.default_node_port)
        };
        Ok((ep, route.fencing_token))
    }

    /// Helper used by legacy callers constructing a `StageTaskBatchRequest`.
    pub fn to_proto_stage(req: &StageTaskBatchRequest) -> pb::StageTaskBatchRequest {
        pb::StageTaskBatchRequest {
            shard_id: req.virtual_shard_id.to_string(),
            shard_fencing_token: req.fencing_token,
            tasks: req
                .tasks
                .iter()
                .map(|t| envelope_to_proto(&t.envelope))
                .collect(),
        }
    }
}

#[async_trait]
impl SchedulerNodeRouter for GrpcSchedulerNodeRouter {
    async fn stage_batch(&self, req: StageTaskBatchRequest, _now_ms: i64) -> Result<()> {
        let virtual_shard_id = req.virtual_shard_id;
        let (endpoint, resolved_token) = self.resolve_target(virtual_shard_id)?;
        let fencing_token = if req.fencing_token == 0 {
            resolved_token
        } else {
            req.fencing_token
        };
        let mut client = InternalStagingServiceClient::connect(endpoint.clone()).await?;

        let pb_req = pb::StageTaskBatchRequest {
            shard_id: virtual_shard_id.to_string(),
            shard_fencing_token: fencing_token,
            tasks: req
                .tasks
                .iter()
                .map(|t| envelope_to_proto(&t.envelope))
                .collect(),
        };
        let mut request = Request::new(pb_req);
        // Attach `x-virtual-shard-id` HTTP/2 metadata so Envoy Delta-xDS routes to the owner pod.
        let shard_meta: MetadataValue<_> = virtual_shard_id.to_string().parse()?;
        request.metadata_mut().insert("x-virtual-shard-id", shard_meta);

        let resp = client.stage_task_batch(request).await?.into_inner();
        if resp.stale_fencing_token {
            return Err(anyhow!(
                "stale fencing token for shard {virtual_shard_id} (owner hint: {}, token hint: {})",
                resp.current_owner_hint,
                resp.current_token_hint
            ));
        }
        Ok(())
    }

    async fn evict_job(&self, virtual_shard_id: u32, job_id: &str) -> Result<bool> {
        let (endpoint, _) = self.resolve_target(virtual_shard_id)?;
        let mut client = InternalStagingServiceClient::connect(endpoint).await?;

        let mut request = Request::new(pb::EvictFromWheelRequest {
            shard_id: virtual_shard_id.to_string(),
            job_id: job_id.to_string(),
        });
        let shard_meta: MetadataValue<_> = virtual_shard_id.to_string().parse()?;
        request.metadata_mut().insert("x-virtual-shard-id", shard_meta);

        let resp = client.evict_from_wheel(request).await?.into_inner();
        Ok(resp.evicted)
    }
}
