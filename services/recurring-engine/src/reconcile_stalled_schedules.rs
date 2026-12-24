//! Section 5.7 Self-Healing Reconciliation Daemon for stalled recurring schedules.
//!
//! Runs every `30s` to detect active schedules whose last projected timestamp is in the past
//! (e.g., due to a lost Kafka baton pass during a broker/pod outage) and idempotently re-projects them.

use crate::engine::{RecurringBaton, RecurringEngine, ScheduleStatus};
use anyhow::Result;

impl RecurringEngine {
    /// Scans active schedules whose last projected occurrence is older than `now_ms`
    /// and idempotently re-projects them via `handle_baton`.
    pub async fn reconcile_stalled_schedules(&self, now_ms: i64) -> Result<usize> {
        // Snapshot active schedules whose last projected timestamp is behind `now_ms`
        // so DashMap shard guards are released before awaiting baton processing.
        let stalled: Vec<(String, i64)> = self
            .schedules
            .iter()
            .filter(|e| e.status == ScheduleStatus::Active)
            .filter_map(|e| {
                let last = e.last_projected_epoch_ms?;
                if last < now_ms {
                    Some((e.schedule_id.clone(), last))
                } else {
                    None
                }
            })
            .collect();

        // Synthesize a recovery baton for each stalled schedule and count newly projected children.
        let mut recovered = 0usize;
        for (schedule_id, last_ms) in stalled {
            let projected = self
                .handle_baton(
                    RecurringBaton {
                        schedule_id,
                        fired_epoch_ms: last_ms,
                    },
                    now_ms,
                )
                .await?;
            if projected.iter().any(|r| !r.deduplicated) {
                recovered += 1;
            }
        }
        Ok(recovered)
    }
}
