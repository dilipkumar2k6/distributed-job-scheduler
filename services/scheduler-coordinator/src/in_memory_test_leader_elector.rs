//! In-memory test doubles for `scheduler-coordinator`, kept separate from production `etcd` code.

use crate::election::LeaderElector;
use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Deterministic in-memory test double for [`LeaderElector`] with instant push Watch notifications.
/// Used exclusively by unit/E2E tests (and empty-config local dev runs). Production always uses
/// [`crate::election::EtcdLeaderElector`].
#[derive(Clone)]
pub struct InMemoryTestLeaderElector {
    leaders: Arc<Mutex<HashMap<String, String>>>,
    watch_tx: broadcast::Sender<String>,
}

impl Default for InMemoryTestLeaderElector {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryTestLeaderElector {
    /// Creates an empty in-memory test elector with a broadcast watch channel.
    pub fn new() -> Self {
        let (watch_tx, _) = broadcast::channel(128);
        Self {
            leaders: Arc::new(Mutex::new(HashMap::new())),
            watch_tx,
        }
    }

    /// Simulates sudden leader crash / lease expiry (`etcd` Raft deletes the ephemeral key
    /// and pushes a `DELETE` watch event to standby replicas in other AZs).
    pub fn force_expire_leader(&self, group_id: &str) {
        if let Some(old) = self.leaders.lock().remove(group_id) {
            let _ = self.watch_tx.send(format!("expired:{group_id}:{old}"));
        }
    }
}

#[async_trait]
impl LeaderElector for InMemoryTestLeaderElector {
    async fn try_acquire_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        _ttl_ms: u64,
    ) -> Result<bool> {
        // Idempotent if `candidate_id` already holds the lock; otherwise strictly
        // single-leader per `group_id` to mirror etcd Compare-And-Swap semantics.
        let mut map = self.leaders.lock();
        match map.get(group_id) {
            Some(existing) if existing == candidate_id => Ok(true),
            Some(_) => Ok(false),
            None => {
                map.insert(group_id.to_string(), candidate_id.to_string());
                let _ = self
                    .watch_tx
                    .send(format!("elected:{group_id}:{candidate_id}"));
                Ok(true)
            }
        }
    }

    async fn renew_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        _ttl_ms: u64,
    ) -> Result<bool> {
        let map = self.leaders.lock();
        Ok(map
            .get(group_id)
            .map(|l| l == candidate_id)
            .unwrap_or(false))
    }

    async fn resign_leadership(&self, group_id: &str, candidate_id: &str) -> Result<()> {
        // Release the group lock and notify watchers only if `candidate_id` currently owns it.
        let mut map = self.leaders.lock();
        if map
            .get(group_id)
            .map(|l| l == candidate_id)
            .unwrap_or(false)
        {
            map.remove(group_id);
            let _ = self
                .watch_tx
                .send(format!("resigned:{group_id}:{candidate_id}"));
        }
        Ok(())
    }

    async fn current_leader(&self, group_id: &str) -> Result<Option<String>> {
        Ok(self.leaders.lock().get(group_id).cloned())
    }

    fn subscribe_watch(&self) -> broadcast::Receiver<String> {
        self.watch_tx.subscribe()
    }
}
