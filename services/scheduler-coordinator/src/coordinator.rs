//! Stateless Regional Scheduler Coordinator engine.
//!
//! Manages shard ownership lifecycles for a coordinator group: 3-AZ `etcd` Raft
//! leader election, ScyllaDB Paxos LWT fencing-token transitions (`τ -> τ + 1`),
//! 1,500ms dead-node failover, graceful node drains, 10s orphan reconciliation,
//! and `< 50ms` Envoy Delta-xDS route convergence.

use crate::allocator::{find_orphaned_shards, select_target_node, NodeMember};
use crate::election::LeaderElector;
use crate::xds_server::{ShardRouteEntry, XdsControlPlane};
use anyhow::{anyhow, Result};
use chrono::Utc;
use dashmap::DashMap;
use scylla_kit::{ShardLeaseRecord, ShardStore};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tracing::{info, warn};

/// Configuration for a single Zonal Coordinator replica within a 3-AZ Raft group.
#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub coordinator_id: String,
    pub group_id: String,
    pub availability_zone: String,
    pub shard_range_start: u32,
    pub shard_range_end: u32,
    pub leader_ttl_ms: u64,
    /// Node crash detection threshold: 3 missed 500ms heartbeats = 1,500ms.
    pub node_dead_threshold_ms: i64,
    pub max_rebalance_pct_per_min: f64,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            coordinator_id: "coord-group-a-az-a".to_string(),
            group_id: "group-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            shard_range_start: 0,
            shard_range_end: 64,
            leader_ttl_ms: 2_000,
            node_dead_threshold_ms: 1_500,
            max_rebalance_pct_per_min: 0.05,
        }
    }
}

/// Registration payload sent by a Scheduler Node on startup to join the live fleet.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterNodeRequest {
    pub node_id: String,
    pub availability_zone: String,
    pub grpc_endpoint: String,
    pub max_shards_capacity: u32,
}

/// Periodic 500ms liveness and utilization report sent by each Scheduler Node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    pub node_id: String,
    pub cpu_utilization: f32,
    pub ram_utilization: f32,
    pub owned_shards: Vec<u32>,
}

/// Committed shard ownership assignment returned after a ScyllaDB Paxos LWT succeeds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardAssignment {
    pub virtual_shard_id: u32,
    pub owner_node_id: String,
    pub owner_az: String,
    pub fencing_token: u64,
}

/// Core stateless Scheduler Coordinator engine backed by:
/// - Regional 3-AZ `etcd` Raft (`LeaderElector`)
/// - Regional 3-AZ ScyllaDB (`ShardStore` Paxos LWT `shard_leases`)
/// - Embedded Envoy Delta-xDS Control Plane (`XdsControlPlane`)
pub struct SchedulerCoordinator {
    pub config: CoordinatorConfig,
    elector: Arc<dyn LeaderElector>,
    store: Arc<dyn ShardStore>,
    pub xds: XdsControlPlane,
    is_leader: AtomicBool,
    nodes: DashMap<String, NodeMember>,
}

impl SchedulerCoordinator {
    /// Creates a new coordinator replica starting in `STANDBY` mode until elected leader.
    pub fn new(
        config: CoordinatorConfig,
        elector: Arc<dyn LeaderElector>,
        store: Arc<dyn ShardStore>,
        xds: XdsControlPlane,
    ) -> Self {
        Self {
            config,
            elector,
            store,
            xds,
            is_leader: AtomicBool::new(false),
            nodes: DashMap::new(),
        }
    }

    /// Returns `true` if this replica currently holds active leadership for its Raft group.
    pub fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::Acquire)
    }

    /// Queries the authoritative `etcd` leader key (`/scheduler/leaders/{group_id}`) so standby
    /// replicas can redirect `scheduler-node` register/heartbeat RPCs directly to the active leader.
    pub async fn current_leader_id(&self) -> Option<String> {
        // Fast-path when this replica already holds the leader lease; otherwise query etcd.
        if self.is_leader() {
            return Some(self.config.coordinator_id.clone());
        }
        self.elector
            .current_leader(&self.config.group_id)
            .await
            .ok()
            .flatten()
    }

    /// Attempts to become the active leader for `config.group_id`.
    /// On winning leadership, immediately hydrates `XdsControlPlane` from authoritative ScyllaDB `shard_leases`.
    pub async fn try_become_leader(&self) -> Result<bool> {
        // Attempt atomic 3-AZ etcd CAS leadership acquisition for this coordinator group.
        let won = self
            .elector
            .try_acquire_leadership(
                &self.config.group_id,
                &self.config.coordinator_id,
                self.config.leader_ttl_ms,
            )
            .await?;

        // Store leadership flag with Release semantics before hydrating so concurrent
        // handlers observe a consistent leader state once hydration completes.
        self.is_leader.store(won, Ordering::Release);
        if won {
            // Reconstruct xDS routes and load counters from ScyllaDB because coordinators
            // are stateless and must survive full AZ loss without dropping shard leases.
            self.hydrate_from_scylla().await?;
            info!(
                coordinator_id = %self.config.coordinator_id,
                group = %self.config.group_id,
                az = %self.config.availability_zone,
                "Coordinator elected leader and hydrated from ScyllaDB shard_leases"
            );
        }
        Ok(won)
    }

    /// Voluntarily steps down from leadership (e.g., on graceful shutdown) and revokes the etcd lease.
    pub async fn resign_leadership(&self) -> Result<()> {
        // Clear local leadership flag first so in-flight handlers stop mutating before lease revocation.
        self.is_leader.store(false, Ordering::Release);
        self.elector
            .resign_leadership(&self.config.group_id, &self.config.coordinator_id)
            .await
    }

    /// Rebuilds xDS routing table and node assigned-shard counters from authoritative ScyllaDB `shard_leases`.
    pub async fn hydrate_from_scylla(&self) -> Result<usize> {
        // Load authoritative shard leases for this coordinator group from ScyllaDB.
        let leases = self
            .store
            .list_shard_leases(Some(&self.config.group_id))
            .await?;

        // Reset assigned_shards counters on known nodes and recount from authoritative leases.
        for mut entry in self.nodes.iter_mut() {
            entry.assigned_shards = 0;
        }
        for lease in &leases {
            if let Some(mut node) = self.nodes.get_mut(&lease.owner_node_id) {
                node.assigned_shards += 1;
            }
        }

        // Reconcile the embedded Envoy xDS routing table, falling back to default pod DNS if unregistered.
        let nodes_ref = &self.nodes;
        let _ = self.xds.reconcile_from_leases(&leases, |owner_id| {
            nodes_ref
                .get(owner_id)
                .map(|n| n.grpc_endpoint.clone())
                .unwrap_or_else(|| format!("http://{owner_id}:50051"))
        });

        Ok(leases.len())
    }

    /// Registers a Scheduler Node pod in the live membership table.
    pub fn register_node(&self, req: RegisterNodeRequest, now_ms: i64) {
        let member = NodeMember {
            node_id: req.node_id.clone(),
            availability_zone: req.availability_zone,
            grpc_endpoint: req.grpc_endpoint,
            max_shards_capacity: req.max_shards_capacity.max(1),
            assigned_shards: 0,
            cpu_utilization: 0.0,
            ram_utilization: 0.0,
            draining: false,
            last_heartbeat_ms: now_ms,
        };
        self.nodes.insert(req.node_id, member);
    }

    /// Records a 500ms Scheduler Node heartbeat. Returns `false` if node is unknown or draining.
    pub fn record_heartbeat(&self, req: HeartbeatRequest, now_ms: i64) -> bool {
        if let Some(mut n) = self.nodes.get_mut(&req.node_id) {
            n.last_heartbeat_ms = now_ms;
            n.cpu_utilization = req.cpu_utilization;
            n.ram_utilization = req.ram_utilization;
            return !n.draining;
        }
        false
    }

    /// Assigns (or reassigns) a single virtual shard to the optimal healthy node,
    /// committing a strictly monotonic fencing token (`τ -> τ + 1`) via ScyllaDB Paxos LWT
    /// and pushing an immediate `< 50ms` Delta-xDS update to Envoy.
    pub async fn assign_shard(
        &self,
        virtual_shard_id: u32,
        exclude_node_id: Option<&str>,
        avoid_az: Option<&str>,
    ) -> Result<ShardAssignment> {
        // Only the active Raft leader may mutate shard leases to avoid split-brain LWT storms.
        if !self.is_leader() {
            return Err(anyhow!(
                "coordinator {} is STANDBY; refusing shard mutation",
                self.config.coordinator_id
            ));
        }

        // Strictly monotonic fencing token (τ -> τ + 1) fences any zombie previous owner
        // at both ScyllaDB Paxos LWT watermark checkpoints and downstream Kafka/Redis checks.
        let existing = self.store.get_shard_lease(virtual_shard_id).await?;
        let next_token = existing.as_ref().map(|l| l.fencing_token + 1).unwrap_or(1);

        // Snapshot live nodes and pick an AZ-anti-affine, least-loaded target for this shard.
        let snapshot: Vec<NodeMember> = self.nodes.iter().map(|e| e.value().clone()).collect();
        let target = select_target_node(&snapshot, exclude_node_id, avoid_az)
            .ok_or_else(|| anyhow!("no healthy Scheduler Node available for shard {virtual_shard_id}"))?;

        let now_ms = Utc::now().timestamp_millis();
        let lease = ShardLeaseRecord {
            virtual_shard_id,
            coordinator_group: self.config.group_id.clone(),
            owner_node_id: target.node_id.clone(),
            owner_az: target.availability_zone.clone(),
            fencing_token: next_token,
            lease_state: "ACTIVE".to_string(),
            updated_at_ms: now_ms,
        };

        // Commit ownership atomically via Paxos LWT before updating local counters or xDS;
        // if another writer raced us with the same or higher token, abort without publishing.
        let applied = self.store.acquire_shard_lease_lwt(lease).await?;
        if !applied {
            return Err(anyhow!(
                "Paxos LWT conflict assigning shard {virtual_shard_id} with token {next_token}"
            ));
        }

        // Update local load counters
        if let Some(prev) = &existing {
            if let Some(mut old_n) = self.nodes.get_mut(&prev.owner_node_id) {
                old_n.assigned_shards = old_n.assigned_shards.saturating_sub(1);
            }
        }
        if let Some(mut new_n) = self.nodes.get_mut(&target.node_id) {
            new_n.assigned_shards += 1;
        }

        // Push incremental Delta-xDS update (< 50ms convergence)
        self.xds.publish_upsert(vec![ShardRouteEntry {
            virtual_shard_id,
            owner_node_id: target.node_id.clone(),
            owner_az: target.availability_zone.clone(),
            grpc_endpoint: target.grpc_endpoint.clone(),
            fencing_token: next_token,
        }]);

        Ok(ShardAssignment {
            virtual_shard_id,
            owner_node_id: target.node_id.clone(),
            owner_az: target.availability_zone.clone(),
            fencing_token: next_token,
        })
    }

    /// Detects nodes that missed `node_dead_threshold_ms` (default 1,500ms = 3 × 500ms HBs),
    /// marks them `DEAD`, and immediately fails over all their owned shards with cross-AZ anti-affinity
    /// and bumped fencing tokens (`τ -> τ + 1`).
    pub async fn sweep_dead_nodes(&self, now_ms: i64) -> Result<Vec<ShardAssignment>> {
        // Standby replicas never mutate shard leases.
        if !self.is_leader() {
            return Ok(Vec::new());
        }

        // Identify nodes whose last heartbeat exceeds the 1,500ms crash-detection threshold.
        let dead_nodes: Vec<(String, String)> = self
            .nodes
            .iter()
            .filter(|e| now_ms - e.value().last_heartbeat_ms > self.config.node_dead_threshold_ms)
            .map(|e| (e.key().clone(), e.value().availability_zone.clone()))
            .collect();

        if dead_nodes.is_empty() {
            return Ok(Vec::new());
        }

        // Remove dead nodes from membership first so subsequent `assign_shard` calls
        // cannot accidentally select another dead node from the same sweep.
        let dead_set: HashMap<String, String> = dead_nodes.into_iter().collect();
        for dead_id in dead_set.keys() {
            self.nodes.remove(dead_id);
            warn!(node_id = %dead_id, "Scheduler Node missed > 1,500ms heartbeats; marked DEAD");
        }

        // Fail over every shard owned by a dead node onto a healthy cross-AZ peer with τ -> τ + 1.
        let leases = self
            .store
            .list_shard_leases(Some(&self.config.group_id))
            .await?;

        let mut reassigned = Vec::new();
        for lease in leases {
            if let Some(dead_az) = dead_set.get(&lease.owner_node_id) {
                let assignment = self
                    .assign_shard(
                        lease.virtual_shard_id,
                        Some(&lease.owner_node_id),
                        Some(dead_az),
                    )
                    .await?;
                reassigned.push(assignment);
            }
        }
        Ok(reassigned)
    }

    /// Graceful maintenance drain (`SIGTERM` / rolling upgrade): marks `node_id` draining
    /// and migrates all its owned shards with bumped fencing tokens (`τ -> τ + 1`).
    pub async fn drain_node(&self, node_id: &str) -> Result<Vec<ShardAssignment>> {
        // Only the active leader may drain nodes and reassign shard leases.
        if !self.is_leader() {
            return Err(anyhow!("coordinator is STANDBY"));
        }

        // Mark draining inside a short write-lock scope before async ScyllaDB calls
        // so DashMap shard locks are never held across `.await` points.
        let drain_az = {
            let mut n = self
                .nodes
                .get_mut(node_id)
                .ok_or_else(|| anyhow!("unknown node_id {node_id}"))?;
            n.draining = true;
            n.availability_zone.clone()
        };

        // Migrate every shard currently leased to the draining node onto healthy cross-AZ peers.
        let leases = self
            .store
            .list_shard_leases(Some(&self.config.group_id))
            .await?;

        let mut migrated = Vec::new();
        for lease in leases {
            if lease.owner_node_id == node_id {
                let assignment = self
                    .assign_shard(lease.virtual_shard_id, Some(node_id), Some(&drain_az))
                    .await?;
                migrated.push(assignment);
            }
        }
        Ok(migrated)
    }

    /// 10-second background orphan reconciliation: guarantees zero unassigned shards across
    /// `[shard_range_start, shard_range_end)`.
    pub async fn reconcile_orphans(&self) -> Result<Vec<ShardAssignment>> {
        // Standby replicas skip orphan reconciliation.
        if !self.is_leader() {
            return Ok(Vec::new());
        }

        // Gather the managed shard range, authoritative ScyllaDB owners, and live non-draining nodes.
        let managed: Vec<u32> = (self.config.shard_range_start..self.config.shard_range_end).collect();
        let leases = self
            .store
            .list_shard_leases(Some(&self.config.group_id))
            .await?;
        let owners: HashMap<u32, String> = leases
            .into_iter()
            .map(|l| (l.virtual_shard_id, l.owner_node_id))
            .collect();
        let live: HashSet<String> = self
            .nodes
            .iter()
            .filter(|e| !e.value().draining)
            .map(|e| e.key().clone())
            .collect();

        // Detect shards with missing or dead owners and immediately assign them to healthy nodes.
        let orphans = find_orphaned_shards(&managed, &owners, &live);
        let mut assigned = Vec::new();
        for shard_id in orphans {
            assigned.push(self.assign_shard(shard_id, None, None).await?);
        }
        Ok(assigned)
    }

    /// Returns the number of currently registered Scheduler Nodes in the membership table.
    pub fn live_node_count(&self) -> usize {
        self.nodes.len()
    }
}
