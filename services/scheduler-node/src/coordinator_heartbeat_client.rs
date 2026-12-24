//! Background Coordinator Leader-Discovery, Registration & `500ms` Heartbeat client.
//!
//! Connects to `COORDINATOR_URL` (`http://scheduler-coordinator:50052`) to register
//! this `scheduler-node` pod and send `500ms` liveness/load heartbeats. On HTTP `409`
//! from a standby coordinator replica, follows the returned `leader_id` directly to
//! `http://<leader_id>.<COORDINATOR_HEADLESS_DOMAIN>:50052` and pins that Primary
//! until the next failover or network error triggers re-discovery.

use crate::node::SchedulerNode;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

/// Configuration for the background coordinator registration & heartbeat loop.
#[derive(Debug, Clone)]
pub struct CoordinatorHeartbeatConfig {
    pub coordinator_url: String,
    pub headless_domain: String,
    pub stage_port: u16,
    pub capacity_shards: usize,
}

/// Spawns the `500ms` registration & heartbeat loop if `coordinator_url` is configured.
pub fn spawn_loop(node: Arc<SchedulerNode>, cfg: CoordinatorHeartbeatConfig) {
    let seed_url = cfg.coordinator_url.trim().trim_end_matches('/').to_string();
    if seed_url.is_empty() {
        return;
    }

    let headless_domain = cfg.headless_domain;
    let node_id = node.node_id.clone();
    let az = node.availability_zone.clone();
    let stage_port = cfg.stage_port;
    let capacity_shards = cfg.capacity_shards;

    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let mut active_url = seed_url.clone();
        let mut registered = false;
        let mut ticker = tokio::time::interval(Duration::from_millis(500));

        loop {
            ticker.tick().await;
            if !registered {
                let reg_body = serde_json::json!({
                    "node_id": node_id,
                    "availability_zone": az,
                    "grpc_endpoint": format!("{node_id}:{stage_port}"),
                    "capacity_shards": capacity_shards,
                });
                match client
                    .post(format!("{active_url}/v1/nodes/register"))
                    .json(&reg_body)
                    .send()
                    .await
                {
                    Ok(resp) if resp.status().is_success() => {
                        registered = true;
                        info!(coordinator = %active_url, "registered with coordinator leader");
                    }
                    Ok(resp) if resp.status() == reqwest::StatusCode::CONFLICT => {
                        if let Ok(v) = resp.json::<serde_json::Value>().await {
                            if let Some(lid) = v.get("leader_id").and_then(|x| x.as_str()) {
                                active_url = format!("http://{lid}.{headless_domain}:50052");
                                info!(leader = %active_url, "redirected registration to coordinator leader");
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, url = %active_url, "coordinator register failed; resetting to seed URL");
                        active_url = seed_url.clone();
                    }
                    _ => {}
                }
                continue;
            }

            let owned: Vec<u32> = node
                .shard_table
                .active_shards()
                .into_iter()
                .map(|s| s.virtual_shard_id)
                .collect();
            let hb_body = serde_json::json!({
                "node_id": node_id,
                "owned_shards": owned,
                "ram_utilization": 0.25,
                "cpu_utilization": 0.20,
            });
            match client
                .post(format!("{active_url}/v1/nodes/heartbeat"))
                .json(&hb_body)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {}
                Ok(resp) if resp.status() == reqwest::StatusCode::CONFLICT => {
                    registered = false;
                    if let Ok(v) = resp.json::<serde_json::Value>().await {
                        if let Some(lid) = v.get("leader_id").and_then(|x| x.as_str()) {
                            active_url = format!("http://{lid}.{headless_domain}:50052");
                        } else {
                            active_url = seed_url.clone();
                        }
                    }
                }
                Err(err) => {
                    warn!(error = %err, url = %active_url, "coordinator heartbeat failed; re-discovering leader");
                    registered = false;
                    active_url = seed_url.clone();
                }
                _ => {}
            }
        }
    });
}
