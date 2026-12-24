//! Background gRPC Coordinator Leader-Discovery, Registration & `500ms` Heartbeat client.
//!
//! Connects over `tonic` gRPC to `COORDINATOR_URL` (`http://scheduler-coordinator:50052`)
//! to register this `scheduler-node` pod and send `500ms` liveness/load heartbeats.
//! When a standby coordinator replies with `accepted == false` / `lease_renewed == false`
//! and a non-empty `leader_id`, redirects directly to
//! `http://<leader_id>.<COORDINATOR_HEADLESS_DOMAIN>:50052` and pins that Primary.

use crate::node::SchedulerNode;
use proto_gen::scheduler::v1 as pb;
use proto_gen::scheduler::v1::scheduler_coordinator_service_client::SchedulerCoordinatorServiceClient;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

/// Configuration for the background gRPC coordinator registration & heartbeat loop.
#[derive(Debug, Clone)]
pub struct CoordinatorHeartbeatConfig {
    pub coordinator_url: String,
    pub headless_domain: String,
    pub stage_port: u16,
    pub capacity_shards: usize,
}

/// Spawns the `500ms` gRPC registration & heartbeat loop if `coordinator_url` is configured.
pub fn spawn_loop(node: Arc<SchedulerNode>, cfg: CoordinatorHeartbeatConfig) {
    let seed_url = cfg.coordinator_url.trim().trim_end_matches('/').to_string();
    if seed_url.is_empty() {
        return;
    }

    let headless_domain = cfg.headless_domain;
    let node_id = node.node_id.clone();
    let az = node.availability_zone.clone();
    let stage_port = cfg.stage_port;
    let capacity_shards = cfg.capacity_shards as u32;

    tokio::spawn(async move {
        let mut active_url = seed_url.clone();
        let mut registered = false;
        let mut ticker = tokio::time::interval(Duration::from_millis(500));

        loop {
            ticker.tick().await;

            // Connect to the currently pinned coordinator endpoint over HTTP/2 gRPC.
            let mut client = match SchedulerCoordinatorServiceClient::connect(active_url.clone())
                .await
            {
                Ok(c) => c,
                Err(err) => {
                    warn!(error = %err, url = %active_url, "coordinator gRPC connect failed; resetting to seed URL");
                    registered = false;
                    active_url = seed_url.clone();
                    continue;
                }
            };

            // Phase 1: Register with the active Coordinator leader; redirect via headless DNS if standby.
            if !registered {
                let reg_req = pb::RegisterSchedulerNodeRequest {
                    node_id: node_id.clone(),
                    availability_zone: az.clone(),
                    endpoint: format!("{node_id}:{stage_port}"),
                    capacity_shards,
                };
                match client.register_scheduler_node(reg_req).await {
                    Ok(resp) => {
                        let r = resp.into_inner();
                        if r.accepted {
                            registered = true;
                            info!(coordinator = %active_url, "registered with coordinator leader via gRPC");
                        } else if !r.leader_id.is_empty() {
                            active_url = format!("http://{}.{headless_domain}:50052", r.leader_id);
                            info!(leader = %active_url, "redirected gRPC registration to coordinator leader");
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, url = %active_url, "coordinator gRPC register failed; resetting to seed URL");
                        active_url = seed_url.clone();
                    }
                }
                continue;
            }

            // Phase 2: Send 500ms liveness & shard-ownership heartbeat to the pinned leader.
            let active_shards: Vec<pb::ShardAssignment> = node
                .shard_table
                .active_shards()
                .into_iter()
                .map(|s| pb::ShardAssignment {
                    shard_id: s.virtual_shard_id.to_string(),
                    fencing_token: s.fencing_token,
                    active_node: node_id.clone(),
                    active_endpoint: format!("{node_id}:{stage_port}"),
                })
                .collect();
            let hb_req = pb::HeartbeatRequest {
                node_id: node_id.clone(),
                availability_zone: az.clone(),
                active_shards: active_shards.clone(),
                load: Some(pb::NodeLoadMetrics {
                    active_shards: active_shards.len() as u32,
                    wheel_task_count: node.wheel.staged_count() as u64,
                    cpu_utilization: 0.20,
                    dispatch_qps: 0.0,
                    ram_utilization: 0.25,
                }),
            };

            match client.heartbeat(hb_req).await {
                Ok(resp) => {
                    let r = resp.into_inner();
                    if !r.lease_renewed {
                        registered = false;
                        if !r.leader_id.is_empty() {
                            active_url = format!("http://{}.{headless_domain}:50052", r.leader_id);
                        } else {
                            active_url = seed_url.clone();
                        }
                    }
                }
                Err(err) => {
                    warn!(error = %err, url = %active_url, "coordinator gRPC heartbeat failed; re-discovering leader");
                    registered = false;
                    active_url = seed_url.clone();
                }
            }
        }
    });
}
