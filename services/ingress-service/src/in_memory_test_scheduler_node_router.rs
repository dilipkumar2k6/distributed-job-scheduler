//! In-memory test double for [`SchedulerNodeRouter`], simulating Envoy Delta-xDS shard-aware
//! routing in-process for deterministic multi-node unit and E2E tests.

use crate::scheduler_node_router::SchedulerNodeRouter;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use dashmap::DashMap;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_node::feeders::StageTaskBatchRequest;
use scheduler_node::node::SchedulerNode;
use std::sync::Arc;

/// In-memory test double for [`SchedulerNodeRouter`], used exclusively by unit/E2E tests
/// (and empty-config local dev runs) to simulate Envoy xDS shard-to-node routing directly
/// in RAM without network sockets. Production always uses
/// [`crate::scheduler_node_router::HttpSchedulerNodeRouter`].
#[derive(Clone)]
pub struct InMemoryTestSchedulerNodeRouter {
    xds: XdsControlPlane,
    nodes: Arc<DashMap<String, Arc<SchedulerNode>>>,
}

impl Default for InMemoryTestSchedulerNodeRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryTestSchedulerNodeRouter {
    /// Creates an empty in-memory test router with an isolated `XdsControlPlane`.
    pub fn new() -> Self {
        Self::with_xds(XdsControlPlane::new())
    }

    /// Creates an in-memory test router backed by a shared `XdsControlPlane` (simulating Envoy
    /// receiving live Delta-xDS pushes from `scheduler-coordinator`).
    pub fn with_xds(xds: XdsControlPlane) -> Self {
        Self {
            xds,
            nodes: Arc::new(DashMap::new()),
        }
    }

    /// Registers a `SchedulerNode` so test ingress calls route directly to its in-memory APIs.
    pub fn register(&self, node: Arc<SchedulerNode>) {
        self.nodes.insert(node.node_id.clone(), node);
    }
}

#[async_trait]
impl SchedulerNodeRouter for InMemoryTestSchedulerNodeRouter {
    async fn stage_batch(&self, mut req: StageTaskBatchRequest, now_ms: i64) -> Result<()> {
        // Resolve shard owner via xDS and populate fencing token if unspecified.
        let Some(route) = self.xds.route_for_shard(req.virtual_shard_id) else {
            return Ok(());
        };
        if req.fencing_token == 0 {
            req.fencing_token = route.fencing_token;
        }
        // Look up the in-memory SchedulerNode and forward the staged batch.
        let node = self
            .nodes
            .get(&route.owner_node_id)
            .ok_or_else(|| {
                anyhow!(
                    "scheduler node {} not registered in test router",
                    route.owner_node_id
                )
            })?
            .clone();
        node.stage_task_batch(req, now_ms)
            .await
            .map_err(|e| anyhow!("stage_task_batch rejected by {}: {e:?}", route.owner_node_id))?;
        Ok(())
    }

    async fn evict_job(&self, virtual_shard_id: u32, job_id: &str) -> Result<bool> {
        // Resolve owning SchedulerNode via xDS and evict the job from its RAM timing wheel.
        let Some(route) = self.xds.route_for_shard(virtual_shard_id) else {
            return Ok(false);
        };
        let Some(node) = self.nodes.get(&route.owner_node_id) else {
            return Ok(false);
        };
        Ok(node.wheel.evict_job(job_id))
    }
}
