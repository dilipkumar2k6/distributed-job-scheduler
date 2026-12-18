pub mod flow_control;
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
        .set("client.rack", client_rack)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("partition.assignment.strategy", "cooperative-sticky")
        .set("fetch.max.bytes", profile.fetch_max_bytes.to_string())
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
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", "lz4")
        .set("linger.ms", "2")
        .set("message.timeout.ms", "10000");
    cfg
}
