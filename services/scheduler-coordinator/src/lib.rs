//! Regional Scheduler Coordinator control plane library.
//!
//! Coordinates virtual shard ownership across a fleet of Scheduler Nodes using
//! 3-AZ `etcd` Raft leader election, ScyllaDB Paxos LWT fencing tokens, AZ-aware
//! shard placement, and an embedded Envoy Delta-xDS routing server.

pub mod allocator;
pub mod coordinator;
pub mod drain_node_rpc;
pub mod election;
pub mod get_leader_rpc;
pub mod heartbeat_node_rpc;
pub mod in_memory_test_leader_elector;
pub mod register_node_rpc;
pub mod xds_ack_rpc;
pub mod xds_clusters_rpc;
pub mod xds_routes_rpc;
pub mod xds_server;
pub mod xds_snapshot_rpc;
