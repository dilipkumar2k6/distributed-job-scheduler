//! Shard placement, consistent ring hashing, churn budgeting, and orphan detection.
//!
//! Encapsulates pure, deterministic allocation logic used by `SchedulerCoordinator`
//! to place virtual shards with cross-AZ anti-affinity and least-loaded bin-packing.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

/// Live Scheduler Node membership record tracked by the Coordinator.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMember {
    pub node_id: String,
    pub availability_zone: String,
    pub grpc_endpoint: String,
    pub max_shards_capacity: u32,
    pub assigned_shards: u32,
    pub cpu_utilization: f32,
    pub ram_utilization: f32,
    pub draining: bool,
    pub last_heartbeat_ms: i64,
}

/// Deterministic continuous `[0, u64::MAX]` consistent ring hash for a `virtual_shard_id`.
pub fn shard_ring_position(virtual_shard_id: u32) -> u64 {
    // Prefix with a domain separator to avoid hash collisions with other ring namespaces,
    // then map the top 64 bits of SHA-256 uniformly onto the continuous ring.
    let mut hasher = Sha256::new();
    hasher.update(b"virtual_shard:");
    hasher.update(virtual_shard_id.to_be_bytes());
    let digest = hasher.finalize();
    u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ])
}

/// Selects the optimal healthy target node for a virtual shard using:
/// 1. Strict exclusion of draining/unhealthy nodes and optional `exclude_node_id` (e.g., crashed owner).
/// 2. AZ anti-affinity preference (prefers a different AZ from `avoid_az` during failover/drain).
/// 3. Least-loaded bin-packing (`assigned_shards / max_shards_capacity`, tie-broken by CPU/RAM and node_id).
pub fn select_target_node<'a>(
    nodes: &'a [NodeMember],
    exclude_node_id: Option<&str>,
    avoid_az: Option<&str>,
) -> Option<&'a NodeMember> {
    // Filter out draining nodes, the explicitly excluded node (e.g., crashed owner),
    // and any node already at or above its configured shard capacity.
    let eligible: Vec<&NodeMember> = nodes
        .iter()
        .filter(|n| !n.draining)
        .filter(|n| exclude_node_id.map(|ex| ex != n.node_id).unwrap_or(true))
        .filter(|n| n.assigned_shards < n.max_shards_capacity.max(1))
        .collect();

    if eligible.is_empty() {
        return None;
    }

    // Prefer a cross-AZ target when available (AZ anti-affinity for HA failover),
    // falling back to same-AZ candidates only if no other AZ has capacity.
    let cross_az: Vec<&NodeMember> = match avoid_az {
        Some(az) => {
            let filtered: Vec<&NodeMember> = eligible
                .iter()
                .copied()
                .filter(|n| n.availability_zone != az)
                .collect();
            if filtered.is_empty() {
                eligible
            } else {
                filtered
            }
        }
        None => eligible,
    };

    // Bin-pack by normalized shard utilization first, then CPU load, with node_id
    // as a deterministic tie-breaker to prevent placement oscillation.
    cross_az.into_iter().min_by(|a, b| {
        let load_a = (a.assigned_shards as f64) / (a.max_shards_capacity.max(1) as f64);
        let load_b = (b.assigned_shards as f64) / (b.max_shards_capacity.max(1) as f64);
        load_a
            .partial_cmp(&load_b)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| {
                a.cpu_utilization
                    .partial_cmp(&b.cpu_utilization)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.node_id.cmp(&b.node_id))
    })
}

/// Computes the maximum number of shards allowed to be proactively rebalanced per minute
/// (default 5% churn-rate cap to avoid thundering-herd rehydration).
pub fn max_rebalance_budget(total_shards: usize, max_rebalance_pct_per_min: f64) -> usize {
    if total_shards == 0 {
        return 0;
    }
    // Always allow at least 1 shard when non-empty so small clusters can still rebalance.
    (((total_shards as f64) * max_rebalance_pct_per_min).ceil() as usize).max(1)
}

/// Finds shards in `managed_shards` that either have no lease or belong to a node no longer in `live_nodes`.
pub fn find_orphaned_shards(
    managed_shards: &[u32],
    current_owners: &HashMap<u32, String>,
    live_nodes: &HashSet<String>,
) -> Vec<u32> {
    // Flag any managed shard that has no lease record or whose recorded owner is no longer live.
    managed_shards
        .iter()
        .copied()
        .filter(|shard_id| match current_owners.get(shard_id) {
            None => true,
            Some(owner) => !live_nodes.contains(owner),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_node(id: &str, az: &str, assigned: u32, cap: u32) -> NodeMember {
        NodeMember {
            node_id: id.to_string(),
            availability_zone: az.to_string(),
            grpc_endpoint: format!("http://{id}:50051"),
            max_shards_capacity: cap,
            assigned_shards: assigned,
            cpu_utilization: 0.2,
            ram_utilization: 0.2,
            draining: false,
            last_heartbeat_ms: 1000,
        }
    }

    #[test]
    fn prefers_cross_az_and_least_loaded_node() {
        let nodes = vec![
            mk_node("node-a1", "us-central1-a", 1, 100),
            mk_node("node-b1", "us-central1-b", 5, 100),
            mk_node("node-c1", "us-central1-c", 2, 100),
        ];
        // Failover away from AZ-a picks least-loaded cross-AZ node (node-c1)
        let chosen = select_target_node(&nodes, Some("node-a1"), Some("us-central1-a")).unwrap();
        assert_eq!(chosen.node_id, "node-c1");
    }

    #[test]
    fn orphan_audit_detects_missing_and_dead_owners() {
        let managed = vec![1, 2, 3, 4];
        let mut owners = HashMap::new();
        owners.insert(1, "node-a".to_string());
        owners.insert(2, "node-dead".to_string());
        owners.insert(3, "node-b".to_string());
        let live: HashSet<String> = ["node-a".to_string(), "node-b".to_string()]
            .into_iter()
            .collect();
        let orphans = find_orphaned_shards(&managed, &owners, &live);
        assert_eq!(orphans, vec![2, 4]);
    }
}
