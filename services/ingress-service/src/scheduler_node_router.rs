//! Production Scheduler Node routing layer for pushing Band 2/3 batches (`StageTaskBatch`) and
//! Phase 2 cancellation evictions (`EvictFromWheel`) by `virtual_shard_id`.
//!
//! `batch_submit_jobs` and `cancel_job` are intentionally **blind** to `scheduler-node` pod
//! hostnames/IPs: they pass only `virtual_shard_id`, and this router delegates shard-to-pod
//! discovery to the Shard-Aware Smart Load Balancer (**Envoy Delta-xDS**) via the
//! `x-virtual-shard-id` HTTP header (with a direct xDS fallback when `ENVOY_XDS_ROUTER_URL` is unset).
//!
//! For unit and E2E tests, see [`crate::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter`].

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_node::feeders::StageTaskBatchRequest;

/// Header read by Envoy Delta-xDS to route `StageTaskBatch` / `EvictFromWheel` to the owning
/// `scheduler-node` pod for a given virtual shard.
pub const HEADER_VIRTUAL_SHARD_ID: &str = "x-virtual-shard-id";

/// Shard-aware transport interface for pushing Band 2/3 batches & Phase 2 evictions to Scheduler Nodes.
///
/// Callers (`batch_submit_jobs`, `cancel_job`) never perform node discovery—they supply only
/// `virtual_shard_id`, and the router / Envoy xDS handles shard-to-pod resolution.
///
/// - Production implementation: [`HttpSchedulerNodeRouter`]
/// - Test double: [`crate::in_memory_test_scheduler_node_router::InMemoryTestSchedulerNodeRouter`]
#[async_trait]
pub trait SchedulerNodeRouter: Send + Sync {
    /// Pushes a batch of Band 2/3 tasks for `req.virtual_shard_id` to the owning Scheduler Node.
    async fn stage_batch(&self, req: StageTaskBatchRequest, now_ms: i64) -> Result<()>;

    /// Evicts a cancelled job on `virtual_shard_id` from the owning Scheduler Node's timing wheel.
    async fn evict_job(&self, virtual_shard_id: u32, job_id: &str) -> Result<bool>;
}

#[derive(Clone)]
enum RoutingMode {
    /// Production Smart-LB mode: forwards every call to a single Envoy xDS proxy endpoint with
    /// `x-virtual-shard-id: <shard_id>`; Envoy resolves the live owning `scheduler-node` pod.
    EnvoySmartLb { envoy_base_url: String },
    /// Direct xDS fallback when no Envoy xDS sidecar URL is configured: resolves shard ownership
    /// internally via `XdsControlPlane` without leaking node discovery into `batch_submit_jobs`.
    DirectXds {
        xds: XdsControlPlane,
        default_port: u16,
    },
}

/// Production HTTP/JSON implementation of [`SchedulerNodeRouter`].
#[derive(Clone)]
pub struct HttpSchedulerNodeRouter {
    client: reqwest::Client,
    mode: RoutingMode,
}

impl HttpSchedulerNodeRouter {
    /// Production mode: routes all `StageTaskBatch` and `EvictFromWheel` RPCs through the
    /// regional Shard-Aware Smart Load Balancer (Envoy xDS) using `x-virtual-shard-id`.
    pub fn via_envoy(envoy_url: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            client,
            mode: RoutingMode::EnvoySmartLb {
                envoy_base_url: envoy_url.trim_end_matches('/').to_string(),
            },
        })
    }

    /// Direct-xDS fallback mode when running without an Envoy xDS sidecar (`ENVOY_XDS_ROUTER_URL`
    /// unset): encapsulates `XdsControlPlane` shard-to-pod resolution inside the router.
    pub fn direct_with_xds(xds: XdsControlPlane, default_port: u16) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            client,
            mode: RoutingMode::DirectXds { xds, default_port },
        })
    }

    fn format_node_url(owner_node_id: &str, default_port: u16) -> String {
        if owner_node_id.starts_with("http://") || owner_node_id.starts_with("https://") {
            owner_node_id.trim_end_matches('/').to_string()
        } else if owner_node_id.contains(':') {
            format!("http://{owner_node_id}")
        } else {
            format!("http://{owner_node_id}:{default_port}")
        }
    }
}

#[async_trait]
impl SchedulerNodeRouter for HttpSchedulerNodeRouter {
    async fn stage_batch(&self, mut req: StageTaskBatchRequest, _now_ms: i64) -> Result<()> {
        let shard_id = req.virtual_shard_id;
        let url = match &self.mode {
            RoutingMode::EnvoySmartLb { envoy_base_url } => format!("{envoy_base_url}/v1/stage"),
            RoutingMode::DirectXds { xds, default_port } => {
                let Some(route) = xds.route_for_shard(shard_id) else {
                    // Shard has no active owner yet; Band 3 is durable in ScyllaDB & Band 2 in Kafka.
                    return Ok(());
                };
                if req.fencing_token == 0 {
                    req.fencing_token = route.fencing_token;
                }
                format!(
                    "{}/v1/stage",
                    Self::format_node_url(&route.owner_node_id, *default_port)
                )
            }
        };

        let resp = self
            .client
            .post(&url)
            .header(HEADER_VIRTUAL_SHARD_ID, shard_id.to_string())
            .json(&req)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "remote stage_batch to {} (shard {}) failed with HTTP {}",
                url,
                shard_id,
                resp.status()
            ));
        }
        Ok(())
    }

    async fn evict_job(&self, virtual_shard_id: u32, job_id: &str) -> Result<bool> {
        let url = match &self.mode {
            RoutingMode::EnvoySmartLb { envoy_base_url } => {
                format!("{envoy_base_url}/v1/evict/{job_id}")
            }
            RoutingMode::DirectXds { xds, default_port } => {
                let Some(route) = xds.route_for_shard(virtual_shard_id) else {
                    return Ok(false);
                };
                format!(
                    "{}/v1/evict/{job_id}",
                    Self::format_node_url(&route.owner_node_id, *default_port)
                )
            }
        };

        let resp = self
            .client
            .post(&url)
            .header(HEADER_VIRTUAL_SHARD_ID, virtual_shard_id.to_string())
            .send()
            .await?;
        if !resp.status().is_success() {
            return Ok(false);
        }
        let body: serde_json::Value = resp.json().await.unwrap_or_default();
        Ok(body
            .get("evicted")
            .and_then(|v| v.as_bool())
            .unwrap_or(false))
    }
}
