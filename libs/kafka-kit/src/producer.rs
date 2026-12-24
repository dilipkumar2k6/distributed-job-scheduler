//! Kafka producer abstraction for dispatch, deferred, DLQ, lifecycle, and BYOW tenant topics.
//!
//! Provides a production `rdkafka::FutureProducer` implementation alongside a
//! deterministic in-memory test double (`crate::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer`).

use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Abstract Kafka producer for `.deferred`, `jobs.dlq.<tier>`, `jobs.events.lifecycle`,
/// `jobs.dispatch.<tier>`, and BYOW `jobs.tenant.<tenant>.<activity>` topics.
#[async_trait]
pub trait DispatchProducer: Send + Sync {
    /// Produces a single keyed message with custom headers to `topic`.
    async fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<()>;
}

/// Production Kafka producer backed by `rdkafka::FutureProducer` (`acks=all`, idempotent).
pub struct KafkaDispatchProducer {
    inner: FutureProducer,
}

impl KafkaDispatchProducer {
    /// Initializes an idempotent Kafka producer connected to `brokers`.
    pub fn new(brokers: &str) -> Result<Self> {
        let cfg = crate::build_producer_config(brokers);
        let inner: FutureProducer = cfg.create()?;
        Ok(Self { inner })
    }
}

#[async_trait]
impl DispatchProducer for KafkaDispatchProducer {
    async fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<()> {
        // Marshal custom Kafka headers (partition class, defer metadata, fencing token) onto the record.
        let mut exact_headers = OwnedHeaders::new();
        for (k, v) in headers {
            exact_headers = exact_headers.insert(Header {
                key: k.as_str(),
                value: Some(v.as_bytes()),
            });
        }
        let record = FutureRecord::to(topic)
            .key(key)
            .payload(payload)
            .headers(exact_headers);
        // Bound local producer queue wait to 5s so a stalled broker surfaces backpressure
        // to the caller rather than hanging worker tasks indefinitely.
        self.inner
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(err, _)| anyhow::anyhow!("kafka produce to {topic} failed: {err}"))?;
        Ok(())
    }
}

/// Topic-aware dual-cluster producer implementing our 2-cluster-per-region isolation architecture:
/// - Routes `jobs.dispatch.tier0` and `jobs.staging.ephemeral` to `kafka-realtime` (zero bulk I/O contention).
/// - Routes all remaining 11 topics (`tier1`, `tier2`, `*.deferred`, `jobs.dlq.*`, `jobs.ingress.buffered`,
///   `jobs.recurring.project`, `jobs.events.lifecycle`) to `kafka-bulk`.
pub struct DualClusterDispatchProducer {
    realtime: Arc<dyn DispatchProducer>,
    bulk: Arc<dyn DispatchProducer>,
}

impl DualClusterDispatchProducer {
    /// Wraps two physically isolated producers (`kafka-realtime` and `kafka-bulk`).
    pub fn new(realtime: Arc<dyn DispatchProducer>, bulk: Arc<dyn DispatchProducer>) -> Self {
        Self { realtime, bulk }
    }

    /// Returns `true` for latency-critical hot-path topics hosted on `kafka-realtime`.
    pub fn is_realtime_topic(topic: &str) -> bool {
        matches!(topic, "jobs.dispatch.tier0" | "jobs.staging.ephemeral")
    }
}

#[async_trait]
impl DispatchProducer for DualClusterDispatchProducer {
    async fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<()> {
        // Route latency-critical Tier 0 & ephemeral staging topics to `kafka-realtime`;
        // all other dispatch, deferred, DLQ, and lifecycle topics go to `kafka-bulk`.
        if Self::is_realtime_topic(topic) {
            self.realtime.send(topic, key, payload, headers).await
        } else {
            self.bulk.send(topic, key, payload, headers).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;

    #[tokio::test]
    async fn dual_cluster_producer_isolates_realtime_from_bulk_topics() {
        let rt = Arc::new(InMemoryTestDispatchProducer::new());
        let bulk = Arc::new(InMemoryTestDispatchProducer::new());
        let dual = DualClusterDispatchProducer::new(rt.clone(), bulk.clone());
        let h = HashMap::new();

        dual.send("jobs.dispatch.tier0", "t:j1", b"p0", &h).await.unwrap();
        dual.send("jobs.staging.ephemeral", "42", b"b2", &h).await.unwrap();
        dual.send("jobs.dispatch.tier1", "t:j2", b"p1", &h).await.unwrap();
        dual.send("jobs.events.lifecycle", "t:j1", b"ev", &h).await.unwrap();

        assert_eq!(rt.messages().len(), 2);
        assert_eq!(bulk.messages().len(), 2);
        assert_eq!(rt.messages_for_topic("jobs.dispatch.tier0").len(), 1);
        assert_eq!(rt.messages_for_topic("jobs.staging.ephemeral").len(), 1);
        assert_eq!(bulk.messages_for_topic("jobs.dispatch.tier1").len(), 1);
        assert_eq!(bulk.messages_for_topic("jobs.events.lifecycle").len(), 1);
    }
}
