//! In-memory test doubles for `kafka-kit`, kept separate from production `rdkafka` code.

use crate::producer::DispatchProducer;
use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

/// Captured Kafka message stored by [`InMemoryTestDispatchProducer`] for assertions in tests.
#[derive(Debug, Clone)]
pub struct RecordedMessage {
    pub topic: String,
    pub key: String,
    pub payload: Vec<u8>,
    pub headers: HashMap<String, String>,
}

/// Deterministic in-memory test double for [`DispatchProducer`].
/// Used exclusively by unit/E2E tests (and empty-config local dev runs). Production always uses
/// [`crate::producer::KafkaDispatchProducer`] / [`crate::producer::DualClusterDispatchProducer`].
#[derive(Default, Clone)]
pub struct InMemoryTestDispatchProducer {
    messages: Arc<Mutex<Vec<RecordedMessage>>>,
}

impl InMemoryTestDispatchProducer {
    /// Creates an empty in-memory test dispatch producer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a snapshot of all messages produced across all topics.
    pub fn messages(&self) -> Vec<RecordedMessage> {
        self.messages.lock().clone()
    }

    /// Returns all captured messages targeting `topic` in produce order.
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
impl DispatchProducer for InMemoryTestDispatchProducer {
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
