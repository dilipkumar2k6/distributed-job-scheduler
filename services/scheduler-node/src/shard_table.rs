//! Thread-safe virtual shard ownership table with a 1,500ms monotonic watchdog.
//!
//! Uses `std::time::Instant` (`CLOCK_MONOTONIC_RAW`) rather than wall-clock time so
//! NTP slews or clock jumps cannot delay self-revocation during a network partition.

use dashmap::DashMap;
use parking_lot::RwLock;
use std::time::{Duration, Instant};

/// Lifecycle state of a virtual shard owned by this Scheduler Node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardState {
    /// Transient Band 4 rehydration / failover loading in progress.
    Loading,
    /// Healthy active ownership; accepting pushes and firing dispatches.
    Active,
    /// Graceful `PrepareHandoff` maintenance drain in progress.
    Draining,
    /// Revoked due to watchdog timeout, LWT conflict, or completed handoff.
    Revoked,
}

/// Snapshot of a locally tracked virtual shard's fencing token and lifecycle state.
#[derive(Debug, Clone)]
pub struct OwnedShard {
    pub virtual_shard_id: u32,
    pub fencing_token: u64,
    pub state: ShardState,
}

/// Thread-safe ownership table with a strict `CLOCK_MONOTONIC_RAW` (`std::time::Instant`)
/// 1,500ms watchdog. If coordinator heartbeat ACKs stall beyond `watchdog_timeout`,
/// the node self-revokes all shards so a zombie node can NEVER keep firing.
pub struct ShardTable {
    node_id: String,
    watchdog_timeout: Duration,
    last_heartbeat_ack: RwLock<Instant>,
    shards: DashMap<u32, OwnedShard>,
}

impl ShardTable {
    /// Creates an empty ownership table with a live monotonic watchdog seeded at `Instant::now()`.
    pub fn new(node_id: impl Into<String>, watchdog_timeout: Duration) -> Self {
        Self {
            node_id: node_id.into(),
            watchdog_timeout,
            last_heartbeat_ack: RwLock::new(Instant::now()),
            shards: DashMap::new(),
        }
    }

    /// Returns the unique identifier of this Scheduler Node.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Records a successful 500ms heartbeat ACK from the Scheduler Coordinator.
    pub fn record_heartbeat_ack(&self) {
        *self.last_heartbeat_ack.write() = Instant::now();
    }

    /// Test helper to simulate a network partition / coordinator heartbeat stall.
    pub fn backdate_heartbeat_ack_for_test(&self, ago: Duration) {
        let now = Instant::now();
        *self.last_heartbeat_ack.write() = now.checked_sub(ago).unwrap_or(now);
    }

    /// Returns `true` iff the monotonic watchdog is still within `watchdog_timeout` (1,500ms).
    pub fn is_watchdog_alive(&self) -> bool {
        self.last_heartbeat_ack.read().elapsed() <= self.watchdog_timeout
    }

    /// Checks the monotonic watchdog; if expired, self-revokes ALL owned shards immediately
    /// and returns the list of revoked `virtual_shard_id`s.
    pub fn enforce_watchdog(&self) -> Vec<u32> {
        // Fast-path when coordinator heartbeats/lease syncs are within the 1,500ms monotonic window.
        if self.is_watchdog_alive() {
            return Vec::new();
        }
        // Watchdog expired: self-revoke every non-revoked shard to guarantee zero zombie dispatches.
        let mut revoked = Vec::new();
        for mut entry in self.shards.iter_mut() {
            if entry.state != ShardState::Revoked {
                entry.state = ShardState::Revoked;
                revoked.push(*entry.key());
            }
        }
        revoked
    }

    /// Assigns or updates a virtual shard lease with its committed `fencing_token` and `state`.
    pub fn assign_shard(&self, virtual_shard_id: u32, fencing_token: u64, state: ShardState) {
        self.shards.insert(
            virtual_shard_id,
            OwnedShard {
                virtual_shard_id,
                fencing_token,
                state,
            },
        );
    }

    /// Transitions an already-tracked virtual shard to a new lifecycle `ShardState`.
    pub fn set_state(&self, virtual_shard_id: u32, state: ShardState) {
        if let Some(mut s) = self.shards.get_mut(&virtual_shard_id) {
            s.state = state;
        }
    }

    /// Immediately marks `virtual_shard_id` as `Revoked` (e.g., on Paxos LWT rejection or handoff).
    pub fn revoke_shard(&self, virtual_shard_id: u32) {
        if let Some(mut s) = self.shards.get_mut(&virtual_shard_id) {
            s.state = ShardState::Revoked;
        }
    }

    /// Returns a cloned ownership record for `virtual_shard_id`, if present.
    pub fn get(&self, virtual_shard_id: u32) -> Option<OwnedShard> {
        self.shards.get(&virtual_shard_id).map(|s| s.clone())
    }

    /// Returns `Some(fencing_token)` iff this node actively owns `virtual_shard_id`
    /// AND the monotonic watchdog is alive.
    pub fn active_token(&self, virtual_shard_id: u32) -> Option<u64> {
        // Fail closed on watchdog expiry even before the 500ms background sweep runs,
        // guaranteeing zero zombie dispatches after 1,500ms without Coordinator ACKs.
        if !self.is_watchdog_alive() {
            return None;
        }
        self.shards.get(&virtual_shard_id).and_then(|s| {
            if s.state == ShardState::Active || s.state == ShardState::Loading {
                Some(s.fencing_token)
            } else {
                None
            }
        })
    }

    /// Returns all shards currently in `ShardState::Active`, or an empty list if the watchdog expired.
    pub fn active_shards(&self) -> Vec<OwnedShard> {
        // Fail closed on watchdog expiry so background loops never act on stale shard ownership.
        if !self.is_watchdog_alive() {
            return Vec::new();
        }
        self.shards
            .iter()
            .filter(|e| e.state == ShardState::Active)
            .map(|e| e.value().clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monotonic_watchdog_self_revokes_all_shards_after_1500ms() {
        let table = ShardTable::new("sched-a", Duration::from_millis(1_500));
        table.assign_shard(42, 1, ShardState::Active);
        assert_eq!(table.active_token(42), Some(1));

        // Simulate 2,000ms partition (> 1,500ms watchdog)
        table.backdate_heartbeat_ack_for_test(Duration::from_millis(2_000));
        assert!(!table.is_watchdog_alive());
        assert_eq!(table.active_token(42), None);

        let revoked = table.enforce_watchdog();
        assert_eq!(revoked, vec![42]);
        assert_eq!(table.get(42).unwrap().state, ShardState::Revoked);
    }
}
