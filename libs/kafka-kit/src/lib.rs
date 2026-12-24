//! Kafka client configuration builders and worker runtime primitives:
//! dual-watermark flow control, contiguous offset tracking, and producer abstractions.

pub mod flow_control;
pub mod in_memory_test_dispatch_producer;
pub mod offset_tracker;
pub mod producer;

use common_types::PriorityTier;
use rdkafka::ClientConfig;

/// Builds a rack-aware, anti-OOM Kafka consumer ClientConfig matching Section 4.1 of the design doc.
pub fn build_consumer_config(
    tier: PriorityTier,
    brokers: &str,
    group_id: &str,
    client_rack: &str,
) -> ClientConfig {
    let profile = tier.defaults();
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", brokers)
        .set("group.id", group_id)
        // Enable AZ-local follower fetching to eliminate cross-AZ network egress charges.
        .set("client.rack", client_rack)
        // Manual commits only: offsets are committed strictly via `PartitionOffsetTracker`
        // so out-of-order async task completion never silently skips uncommitted messages.
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        // Incremental cooperative rebalancing avoids stop-the-world pauses during pod rollouts.
        .set("partition.assignment.strategy", "cooperative-sticky")
        // Cap per-fetch payload size to bound worker heap usage under bursty traffic.
        .set("fetch.max.bytes", profile.fetch_max_bytes.to_string())
        // Align consumer group liveness and poll-interval timeouts with the tier profile.
        .set(
            "max.poll.interval.ms",
            profile.max_poll_interval_ms.to_string(),
        )
        .set("session.timeout.ms", profile.session_timeout_ms.to_string())
        .set(
            "heartbeat.interval.ms",
            profile.heartbeat_interval_ms.to_string(),
        );
    cfg
}

/// Builds a reliable Kafka producer config (`acks=all`, idempotent producer, compression).
pub fn build_producer_config(brokers: &str) -> ClientConfig {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", brokers)
        // Wait for full ISR durability and enable broker-side sequence deduplication.
        .set("acks", "all")
        .set("enable.idempotence", "true")
        // LZ4 + 2ms micro-batching improves throughput with negligible tail-latency impact.
        .set("compression.type", "lz4")
        .set("linger.ms", "2")
        .set("message.timeout.ms", "10000");
    cfg
}
