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
    async fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<()>;
}

pub struct KafkaDispatchProducer {
    inner: FutureProducer,
}

impl KafkaDispatchProducer {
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
        self.inner
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(err, _)| anyhow::anyhow!("kafka produce to {topic} failed: {err}"))?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct RecordedMessage {
    pub topic: String,
    pub key: String,
    pub payload: Vec<u8>,
    pub headers: HashMap<String, String>,
}

/// Deterministic in-memory producer for fast unit & integration tests.
#[derive(Default, Clone)]
pub struct InMemoryProducer {
    messages: Arc<Mutex<Vec<RecordedMessage>>>,
}

impl InMemoryProducer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn messages(&self) -> Vec<RecordedMessage> {
        self.messages.lock().clone()
    }

    pub fn messages_for_topic(&self, topic: &str) -> Vec<RecordedMessage> {
        self.messages
            .lock()
            .iter()
            .filter(|m| m.topic == topic)
            .cloned()
            .collect()
    }
}

#[async_trait]
impl DispatchProducer for InMemoryProducer {
    async fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<()> {
        self.messages.lock().push(RecordedMessage {
            topic: topic.to_string(),
            key: key.to_string(),
            payload: payload.to_vec(),
            headers: headers.clone(),
        });
        Ok(())
    }
}
