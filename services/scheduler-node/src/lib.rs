//! Regional Scheduler Node data-plane library.
//!
//! Combines a cache-line-aligned `HierarchicalTimingWheel`, monotonic-watchdog
//! `ShardTable`, Band 2/3 push & Band 4 frontier/recovery `feeders`, and WFQ-shaped
//! Kafka `Dispatcher` with 500ms ScyllaDB Paxos LWT watermark checkpointing.

pub mod cascade_pool;
pub mod coordinator_heartbeat_client;
pub mod dispatcher;
pub mod evict_from_wheel_rpc;
pub mod feeders;
pub mod node;
pub mod prepare_handoff_rpc;
pub mod shard_table;
pub mod stage_task_batch_rpc;
pub mod wfq_drf;
pub mod wheel;
