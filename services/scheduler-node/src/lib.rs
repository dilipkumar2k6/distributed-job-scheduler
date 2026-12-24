//! Regional Scheduler Node data-plane library.
//!
//! Combines a cache-line-aligned `HierarchicalTimingWheel`, monotonic-watchdog
//! `ShardTable`, Band 2/3 push & Band 4 frontier/recovery `feeders`, and WFQ-shaped
//! Kafka `Dispatcher` with 500ms ScyllaDB Paxos LWT watermark checkpointing.

pub mod dispatcher;
pub mod feeders;
pub mod node;
pub mod shard_table;
pub mod wheel;
