//! End-to-end integration tests for `scheduler-coordinator`.
//!
//! Verifies 3-AZ Raft leader failover with ScyllaDB hydration, 1,500ms dead-node
//! shard failover with monotonic fencing tokens and Delta-xDS ACK/NACK rollback,
//! and graceful cross-AZ maintenance drains.

use scheduler_coordinator::coordinator::{
    CoordinatorConfig, HeartbeatRequest, RegisterNodeRequest, SchedulerCoordinator,
};
use scheduler_coordinator::election::LeaderElector;
use scheduler_coordinator::in_memory_test_leader_elector::InMemoryTestLeaderElector;
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
use scylla_kit::ShardStore;
use std::sync::Arc;

/// Helper that builds a `SchedulerCoordinator` replica for `group-a` managing shards `0..6`.
fn make_coord(
    id: &str,
    az: &str,
    elector: Arc<InMemoryTestLeaderElector>,
    store: Arc<InMemoryTestShardStore>,
) -> SchedulerCoordinator {
    SchedulerCoordinator::new(
        CoordinatorConfig {
            coordinator_id: id.to_string(),
            group_id: "group-a".to_string(),
            availability_zone: az.to_string(),
            shard_range_start: 0,
            shard_range_end: 6,
            leader_ttl_ms: 2_000,
            node_dead_threshold_ms: 1_500,
            max_rebalance_pct_per_min: 0.05,
        },
        elector,
        store,
        XdsControlPlane::new(),
    )
}

/// Verifies that when the active AZ-a leader's etcd lease expires, the AZ-b standby
/// receives the push watch event, wins leadership, and hydrates all shard routes from ScyllaDB.
#[tokio::test]
async fn e2e_3az_leader_election_failover_and_scylla_hydration() {
    let elector = Arc::new(InMemoryTestLeaderElector::new());
    let store = Arc::new(InMemoryTestShardStore::new());

    let coord_a = make_coord("coord-a", "us-central1-a", elector.clone(), store.clone());
    let coord_b = make_coord("coord-b", "us-central1-b", elector.clone(), store.clone());
    let mut watch_b = elector.subscribe_watch();

    // AZ-a wins leadership; AZ-b stays STANDBY
    assert!(coord_a.try_become_leader().await.unwrap());
    let elected_ev = watch_b.recv().await.unwrap();
    assert!(elected_ev.contains("elected:group-a:coord-a"));
    assert!(!coord_b.try_become_leader().await.unwrap());
    assert!(coord_a.is_leader());
    assert!(!coord_b.is_leader());

    // Register 3 Scheduler Nodes across 3 AZs and reconcile 6 shards
    for (id, az) in [
        ("sched-a", "us-central1-a"),
        ("sched-b", "us-central1-b"),
        ("sched-c", "us-central1-c"),
    ] {
        coord_a.register_node(
            RegisterNodeRequest {
                node_id: id.to_string(),
                availability_zone: az.to_string(),
                grpc_endpoint: format!("http://{id}:50051"),
                max_shards_capacity: 10,
            },
            1_000,
        );
    }

    let assigned = coord_a.reconcile_orphans().await.unwrap();
    assert_eq!(assigned.len(), 6);

    // Simulate AZ-a Coordinator crash -> etcd lease expires -> push watch wakes AZ-b
    elector.force_expire_leader("group-a");
    let event = watch_b.recv().await.unwrap();
    assert!(event.contains("expired:group-a:coord-a"));

    // AZ-b wins leadership and hydrates all 6 shards from ScyllaDB shard_leases (0 dropped)
    assert!(coord_b.try_become_leader().await.unwrap());
    let snap = coord_b.xds.snapshot();
    assert_eq!(snap.routes.len(), 6);
    for shard_id in 0..6 {
        let lease = store.get_shard_lease(shard_id).await.unwrap().unwrap();
        let route = snap.routes.get(&shard_id).unwrap();
        assert_eq!(route.owner_node_id, lease.owner_node_id);
        assert_eq!(route.fencing_token, lease.fencing_token);
    }
}

/// Verifies that a node missing >1,500ms of heartbeats triggers cross-AZ shard failover,
/// bumps the Paxos LWT fencing token (`1 -> 2`), pushes a Delta-xDS update, and preserves
/// the last-known-good ACKed version if Envoy NACKs a subsequent update.
#[tokio::test]
async fn e2e_node_crash_1500ms_failover_bumps_fencing_token_and_pushes_delta_xds() {
    let elector = Arc::new(InMemoryTestLeaderElector::new());
    let store = Arc::new(InMemoryTestShardStore::new());
    let coord = make_coord("coord-a", "us-central1-a", elector, store.clone());
    assert!(coord.try_become_leader().await.unwrap());

    let mut xds_rx = coord.xds.subscribe_deltas();

    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-az-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            grpc_endpoint: "http://sched-az-a:50051".to_string(),
            max_shards_capacity: 10,
        },
        1_000,
    );
    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-az-b".to_string(),
            availability_zone: "us-central1-b".to_string(),
            grpc_endpoint: "http://sched-az-b:50051".to_string(),
            max_shards_capacity: 10,
        },
        1_000,
    );

    // Assign Shard 42 initially to sched-az-a (token = 1)
    let initial = coord.assign_shard(42, Some("sched-az-b"), None).await.unwrap();
    assert_eq!(initial.owner_node_id, "sched-az-a");
    assert_eq!(initial.fencing_token, 1);

    // Envoy receives initial Delta-xDS and ACKs v1
    let delta1 = xds_rx.recv().await.unwrap();
    assert_eq!(delta1.upserted[0].virtual_shard_id, 42);
    assert_eq!(delta1.upserted[0].fencing_token, 1);
    coord.xds.handle_ack("envoy-az-a", delta1.version);

    // sched-az-b keeps heartbeating at t=2600ms, while sched-az-a stopped at t=1000ms (> 1500ms dead!)
    assert!(coord.record_heartbeat(
        HeartbeatRequest {
            node_id: "sched-az-b".to_string(),
            cpu_utilization: 0.25,
            ram_utilization: 0.30,
            owned_shards: vec![],
        },
        2_600
    ));

    let failed_over = coord.sweep_dead_nodes(2_600).await.unwrap();
    assert_eq!(failed_over.len(), 1);
    assert_eq!(failed_over[0].virtual_shard_id, 42);
    assert_eq!(failed_over[0].owner_node_id, "sched-az-b");
    assert_eq!(failed_over[0].owner_az, "us-central1-b");
    assert_eq!(failed_over[0].fencing_token, 2);

    // Verify Delta-xDS pushed the update immediately
    let delta2 = xds_rx.recv().await.unwrap();
    assert_eq!(delta2.upserted[0].owner_node_id, "sched-az-b");
    assert_eq!(delta2.upserted[0].fencing_token, 2);

    // Verify NACK rollback safety retains last-known-good ACKed version (v1)
    let rollback = coord
        .xds
        .handle_nack("envoy-az-a", delta2.version, "malformed endpoint");
    assert_eq!(rollback, delta1.version);
    assert_eq!(coord.xds.nack_count(), 1);
}

/// Verifies that `drain_node` migrates owned shards to a healthy cross-AZ peer
/// with a strictly incremented fencing token (`1 -> 2`).
#[tokio::test]
async fn e2e_graceful_maintenance_drain_migrates_cross_az_with_monotonic_token() {
    let elector = Arc::new(InMemoryTestLeaderElector::new());
    let store = Arc::new(InMemoryTestShardStore::new());
    let coord = make_coord("coord-a", "us-central1-a", elector, store.clone());
    assert!(coord.try_become_leader().await.unwrap());

    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-az-a".to_string(),
            availability_zone: "us-central1-a".to_string(),
            grpc_endpoint: "http://sched-az-a:50051".to_string(),
            max_shards_capacity: 10,
        },
        1_000,
    );
    coord.register_node(
        RegisterNodeRequest {
            node_id: "sched-az-c".to_string(),
            availability_zone: "us-central1-c".to_string(),
            grpc_endpoint: "http://sched-az-c:50051".to_string(),
            max_shards_capacity: 10,
        },
        1_000,
    );

    let init = coord.assign_shard(7, Some("sched-az-c"), None).await.unwrap();
    assert_eq!(init.owner_node_id, "sched-az-a");
    assert_eq!(init.fencing_token, 1);

    let migrated = coord.drain_node("sched-az-a").await.unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(migrated[0].virtual_shard_id, 7);
    assert_eq!(migrated[0].owner_node_id, "sched-az-c");
    assert_eq!(migrated[0].fencing_token, 2);
}
