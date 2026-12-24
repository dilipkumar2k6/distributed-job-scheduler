//! Schedule expression parser, occurrence projector, misfire/overlap policies, and deterministic
//! UUIDv5 child job ID generator for the Recurring Engine.

use anyhow::{anyhow, Result};
use chrono::{DateTime, Datelike, Timelike, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Overlap policy when a previous child run is still executing when the next tick arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OverlapPolicy {
    /// Drop the new tick if the previous child job is still running.
    Skip,
    /// Allow the new tick to be scheduled concurrently alongside the active child.
    Queue,
    /// Cancel the still-running child via 4-phase cancellation before projecting the new tick.
    Replace,
}

impl Default for OverlapPolicy {
    fn default() -> Self {
        Self::Skip
    }
}

/// Misfire policy when one or more scheduled ticks were missed (e.g., outage or pause).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MisfirePolicy {
    /// Discard all missed ticks and jump straight to the next future tick after `now_ms`.
    SkipMissed,
    /// Coalesce any number of missed ticks into a single immediate catch-up execution at `now_ms`.
    FireOne,
    /// Replay missed ticks in chronological order, capped by `max_catchup` to prevent thundering herds.
    CatchUpAll { max_catchup: usize },
}

impl Default for MisfirePolicy {
    fn default() -> Self {
        Self::FireOne
    }
}

/// Parsed schedule expression: either fixed interval (`every:30s`, `every:5m`, `every:1h`)
/// or standard 5-field cron (`minute hour dom month dow`).
#[derive(Debug, Clone)]
pub enum ScheduleSpec {
    IntervalMs(i64),
    Cron {
        minutes: Vec<u32>,
        hours: Vec<u32>,
        doms: Vec<u32>,
        months: Vec<u32>,
        dows: Vec<u32>,
    },
}

impl ScheduleSpec {
    /// Parses either a fixed-interval syntax (`every:<N><s|m|h>`) or a standard 5-field UTC cron string.
    pub fn parse(expr: &str) -> Result<Self> {
        let trimmed = expr.trim();
        // Parse fixed-interval syntax (`every:<N><s|m|h>`) into a positive millisecond step.
        if let Some(rest) = trimmed.strip_prefix("every:") {
            if let Some(s) = rest.strip_suffix('s') {
                let n: i64 = s.parse()?;
                if n <= 0 {
                    return Err(anyhow!("interval must be positive"));
                }
                return Ok(Self::IntervalMs(n * 1_000));
            }
            if let Some(m) = rest.strip_suffix('m') {
                let n: i64 = m.parse()?;
                if n <= 0 {
                    return Err(anyhow!("interval must be positive"));
                }
                return Ok(Self::IntervalMs(n * 60_000));
            }
            if let Some(h) = rest.strip_suffix('h') {
                let n: i64 = h.parse()?;
                if n <= 0 {
                    return Err(anyhow!("interval must be positive"));
                }
                return Ok(Self::IntervalMs(n * 3_600_000));
            }
            return Err(anyhow!("unsupported interval syntax: {trimmed}"));
        }

        // Fall back to standard 5-field UTC cron syntax (`min hour dom month dow`).
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(anyhow!(
                "cron expression must have 5 fields (min hour dom month dow): {trimmed}"
            ));
        }

        Ok(Self::Cron {
            minutes: parse_field(parts[0], 0, 59)?,
            hours: parse_field(parts[1], 0, 23)?,
            doms: parse_field(parts[2], 1, 31)?,
            months: parse_field(parts[3], 1, 12)?,
            dows: parse_field(parts[4], 0, 6)?,
        })
    }

    /// Computes the next occurrence strictly after `after_epoch_ms`.
    pub fn next_after(&self, after_epoch_ms: i64) -> Option<i64> {
        match self {
            Self::IntervalMs(step) => Some(after_epoch_ms + *step),
            Self::Cron {
                minutes,
                hours,
                doms,
                months,
                dows,
            } => {
                // Advance to the start of the next whole minute so `next_after` is strictly > `after_epoch_ms`.
                let start_sec = (after_epoch_ms.div_euclid(60_000) + 1) * 60;
                // Bound search to 366 days (a full leap year) to prevent infinite loops on impossible dates (e.g., Feb 30).
                for m_offset in 0..(366 * 24 * 60) {
                    let ts = start_sec + m_offset * 60;
                    let dt = DateTime::<Utc>::from_timestamp(ts, 0)?;
                    let dow = dt.weekday().num_days_from_sunday();
                    if months.contains(&dt.month())
                        && doms.contains(&dt.day())
                        && dows.contains(&dow)
                        && hours.contains(&dt.hour())
                        && minutes.contains(&dt.minute())
                    {
                        return Some(ts * 1_000);
                    }
                }
                None
            }
        }
    }

    /// Computes target occurrence(s) given `last_fired_ms`, current `now_ms`, and `MisfirePolicy`.
    pub fn project_occurrences(
        &self,
        last_fired_ms: i64,
        now_ms: i64,
        misfire: MisfirePolicy,
    ) -> Vec<i64> {
        // Compute the first tick after `last_fired_ms`; return immediately when no tick was missed.
        let Some(first_next) = self.next_after(last_fired_ms) else {
            return Vec::new();
        };
        if first_next >= now_ms {
            return vec![first_next];
        }

        // We have missed at least one occurrence (`first_next < now_ms`); cap scan at 1,000 ticks
        // to bound memory and CPU time even after prolonged outages or long pauses.
        let mut missed = vec![first_next];
        let mut cursor = first_next;
        while let Some(n) = self.next_after(cursor) {
            if n < now_ms {
                missed.push(n);
                cursor = n;
                if missed.len() >= 1_000 {
                    break;
                }
            } else {
                break;
            }
        }

        // Apply the configured misfire policy to the collected overdue occurrences.
        match misfire {
            MisfirePolicy::SkipMissed => self.next_after(now_ms).into_iter().collect(),
            MisfirePolicy::FireOne => {
                // Coalesce all missed runs into a single immediate catch-up + schedule next future tick
                vec![now_ms]
            }
            MisfirePolicy::CatchUpAll { max_catchup } => {
                missed.into_iter().take(max_catchup.max(1)).collect()
            }
        }
    }
}

// Parses a single cron field supporting `*`, `*/step`, `a-b` ranges, and comma-separated lists.
fn parse_field(field: &str, min: u32, max: u32) -> Result<Vec<u32>> {
    // Expand comma-separated tokens (wildcards, `*/step`, `a-b` ranges, or single values).
    let mut vals = Vec::new();
    for part in field.split(',') {
        if part == "*" {
            vals.extend(min..=max);
        } else if let Some(step_s) = part.strip_prefix("*/") {
            let step: u32 = step_s.parse()?;
            if step == 0 {
                return Err(anyhow!("cron step cannot be 0"));
            }
            let mut v = min;
            while v <= max {
                vals.push(v);
                v += step;
            }
        } else if let Some((a, b)) = part.split_once('-') {
            let start: u32 = a.parse()?;
            let end: u32 = b.parse()?;
            vals.extend(start..=end);
        } else {
            let v: u32 = part.parse()?;
            vals.push(v);
        }
    }
    // Normalize into a sorted, deduplicated list for deterministic cron matching.
    vals.sort();
    vals.dedup();
    Ok(vals)
}

/// Deterministic UUIDv5 child job ID (`schedule_id + target_epoch_ms`) guaranteeing
/// exact-once idempotent projection even when duplicate baton passes arrive.
/// Derives a deterministic child `job_id` (`job_rec_<uuidv5>`) for a recurring occurrence
/// `(schedule_id, target_epoch_ms)`.
///
/// ## Why UUIDv5 (instead of UUIDv7, UUIDv3, or a raw concatenated string)?
/// - **4-Layer Crash/Rebalance Idempotency**: Multiple `recurring-engine` pods can legitimately
///   project the same cron tick concurrently (e.g., Kafka redelivery on `jobs.recurring.project`,
///   consumer rebalance, or the 30s stall reconciler overlapping with a normal baton pass). If
///   random UUIDv7 were used, an Edge Redis failover/eviction would allow two distinct `job_id`s
///   to create 2 ScyllaDB rows, 2 Timing Wheel entries, and 2 Worker leases (double execution).
///   With deterministic UUIDv5, every pod derives the **exact same `job_id`**, collapsing duplicates
///   independently at Edge Redis, ScyllaDB `PRIMARY KEY`, Timing Wheel dedup, and Worker Redis.
/// - **Fixed 128-bit UUID Format**: Matches ScyllaDB's `uuid` column type and uniform `job_id`
///   format across logs/metrics (unlike variable-length strings such as `sched_id#epoch_ms`).
/// - **SHA-1 over MD5**: RFC 9562 defines two hash-based deterministic UUIDs (v3/MD5 and v5/SHA-1)
///   and recommends UUIDv5 over legacy MD5-based UUIDv3.
pub fn deterministic_child_job_id(schedule_id: &str, target_epoch_ms: i64) -> String {
    let name = format!("{schedule_id}:{target_epoch_ms}");
    let id = Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes());
    format!("job_rec_{id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cron_and_interval_projection_and_misfire_policies() {
        let interval = ScheduleSpec::parse("every:60s").unwrap();
        // Missed 3 ticks between t=0 and t=200_000
        let fire_one = interval.project_occurrences(0, 200_000, MisfirePolicy::FireOne);
        assert_eq!(fire_one, vec![200_000]);

        let catchup = interval.project_occurrences(
            0,
            200_000,
            MisfirePolicy::CatchUpAll { max_catchup: 10 },
        );
        assert_eq!(catchup, vec![60_000, 120_000, 180_000]);

        let skip = interval.project_occurrences(0, 200_000, MisfirePolicy::SkipMissed);
        assert_eq!(skip, vec![260_000]);

        // Standard 5-field cron: every 15 minutes
        let cron = ScheduleSpec::parse("*/15 * * * *").unwrap();
        let next = cron.next_after(0).unwrap();
        assert_eq!(next, 15 * 60 * 1_000);
    }

    #[test]
    fn uuidv5_child_id_is_deterministic() {
        let a = deterministic_child_job_id("sched_billing", 1_700_000_060_000);
        let b = deterministic_child_job_id("sched_billing", 1_700_000_060_000);
        let c = deterministic_child_job_id("sched_billing", 1_700_000_120_000);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }
}
