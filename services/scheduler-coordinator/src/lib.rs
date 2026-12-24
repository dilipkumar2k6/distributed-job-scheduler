//! Regional Scheduler Coordinator control plane library.
//!
//! Coordinates virtual shard ownership across a fleet of Scheduler Nodes using
//! 3-AZ `etcd` Raft leader election, ScyllaDB Paxos LWT fencing tokens, AZ-aware
//! shard placement, and an embedded Envoy Delta-xDS routing server.

pub mod allocator;
pub mod coordinator;
pub mod election;
pub mod in_memory_test_leader_elector;
pub mod xds_server;
