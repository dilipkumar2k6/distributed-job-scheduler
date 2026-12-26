//! Durable ClickHouse HTTP analytics & lifecycle backend for `ops-dashboard` (Section 15).
//!
//! Uses ClickHouse's native HTTP interface (`:8123`) with `FORMAT JSONEachRow` for writes and
//! `FORMAT JSON` for OLAP aggregations so `GET /api/v1/analytics/summary`,
//! `GET /api/v1/analytics/slos`, and Tier 4 `GetJobStatus` survive `ops-dashboard` pod restarts
//! and scale across replicas without contending with ScyllaDB or Scheduler Node RAM.

use crate::store::{AnalyticsSummary, DlqEntry, JobRecord};
use anyhow::{anyhow, Result};
use chrono::Utc;
use common_types::{JobLifecycleState, LifecycleEvent, PriorityTier};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

/// Canonical ClickHouse DDL matching `CONTROL_PLANE_DASHBOARD_DESIGN.md`.
pub const CLICKHOUSE_SCHEMA_SQL: &[&str] = &[
    r#"CREATE TABLE IF NOT EXISTS jobs_lifecycle_events (
        event_id String,
        job_id String,
        tenant_id String,
        idempotency_key String,
        priority_tier LowCardinality(String),
        state LowCardinality(String),
        event_epoch_ms Int64,
        worker_id String,
        fencing_token UInt64,
        attempt UInt32,
        error_fingerprint Nullable(String),
        error_message Nullable(String),
        availability_zone LowCardinality(String)
    ) ENGINE = MergeTree()
    ORDER BY (tenant_id, job_id, event_epoch_ms)"#,
    r#"CREATE TABLE IF NOT EXISTS jobs_dlq_entries (
        job_id String,
        tenant_id String,
        priority_tier LowCardinality(String),
        error_fingerprint LowCardinality(String),
        error_message String,
        envelope_json String,
        replayed UInt8,
        updated_at_ms Int64
    ) ENGINE = ReplacingMergeTree(updated_at_ms)
    ORDER BY (job_id)"#,
];

#[derive(Debug, Serialize, Deserialize)]
struct ChLifecycleRow {
    event_id: String,
    job_id: String,
    tenant_id: String,
    idempotency_key: String,
    priority_tier: String,
    state: String,
    event_epoch_ms: i64,
    worker_id: String,
    fencing_token: u64,
    attempt: u32,
    error_fingerprint: Option<String>,
    error_message: Option<String>,
    availability_zone: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct ChDlqRow {
    job_id: String,
    tenant_id: String,
    priority_tier: String,
    error_fingerprint: String,
    error_message: String,
    envelope_json: String,
    replayed: u8,
    updated_at_ms: i64,
}

#[derive(Debug, Deserialize)]
struct ChJsonResponse<T> {
    data: Vec<T>,
}

#[derive(Debug, Deserialize)]
struct ChStateCountRow {
    latest_state: String,
    latest_tier: String,
    cnt: String,
}

#[derive(Debug, Deserialize)]
struct ChDlqFpRow {
    error_fingerprint: String,
    cnt: String,
}

/// Async ClickHouse HTTP client backing `ops-dashboard` analytics, SLO burn-rate evaluation,
/// DLQ persistence, and Tier 4 historical job lifecycle lookups.
#[derive(Clone)]
pub struct ClickHouseAnalyticsStore {
    base_url: String,
    client: reqwest::Client,
}

impl ClickHouseAnalyticsStore {
    /// Creates a ClickHouse HTTP client targeting `base_url` (e.g. `http://clickhouse:8123`).
    pub fn new(base_url: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(32)
            .build()?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            client,
        })
    }

    /// Creates the ClickHouse lifecycle and DLQ tables idempotently on startup.
    pub async fn ensure_schema(&self) -> Result<()> {
        for ddl in CLICKHOUSE_SCHEMA_SQL {
            self.exec_sql(ddl).await?;
        }
        Ok(())
    }

    /// Executes a raw DDL or DML statement against ClickHouse HTTP.
    async fn exec_sql(&self, sql: &str) -> Result<String> {
        let resp = self
            .client
            .post(&self.base_url)
            .body(sql.to_string())
            .send()
            .await?;
        let status = resp.status();
        let body = resp.text().await?;
        if !status.is_success() {
            return Err(anyhow!("ClickHouse HTTP {status}: {body}"));
        }
        Ok(body)
    }

    /// Persists a single `LifecycleEvent` into `jobs_lifecycle_events` via `FORMAT JSONEachRow`.
    pub async fn insert_lifecycle_event(&self, ev: &LifecycleEvent) -> Result<()> {
        let row = ChLifecycleRow {
            event_id: ev.event_id.clone(),
            job_id: ev.job_id.clone(),
            tenant_id: ev.tenant_id.clone(),
            idempotency_key: ev.idempotency_key.clone(),
            priority_tier: ev.priority_tier.as_slug().to_string(),
            state: format_state(ev.state).to_string(),
            event_epoch_ms: ev.event_epoch_ms,
            worker_id: ev.worker_id.clone(),
            fencing_token: ev.fencing_token,
            attempt: ev.attempt,
            error_fingerprint: ev.error_fingerprint.clone(),
            error_message: ev.error_message.clone(),
            availability_zone: ev.availability_zone.clone(),
        };
        let json_line = serde_json::to_string(&row)?;
        let payload = format!("INSERT INTO jobs_lifecycle_events FORMAT JSONEachRow\n{json_line}\n");
        let _ = self.exec_sql(&payload).await?;
        Ok(())
    }

    /// Persists or updates a `DlqEntry` into `jobs_dlq_entries` (`ReplacingMergeTree`).
    pub async fn upsert_dlq_entry(&self, entry: &DlqEntry) -> Result<()> {
        let row = ChDlqRow {
            job_id: entry.job_id.clone(),
            tenant_id: entry.tenant_id.clone(),
            priority_tier: entry.priority_tier.as_slug().to_string(),
            error_fingerprint: entry.error_fingerprint.clone(),
            error_message: entry.error_message.clone(),
            envelope_json: serde_json::to_string(&entry.envelope)?,
            replayed: u8::from(entry.replayed),
            updated_at_ms: Utc::now().timestamp_millis(),
        };
        let json_line = serde_json::to_string(&row)?;
        let payload = format!("INSERT INTO jobs_dlq_entries FORMAT JSONEachRow\n{json_line}\n");
        let _ = self.exec_sql(&payload).await?;
        Ok(())
    }

    /// Runs live OLAP aggregations in ClickHouse to build [`AnalyticsSummary`] for
    /// `GET /api/v1/analytics/summary` and `GET /api/v1/analytics/slos`.
    pub async fn query_analytics_summary(&self) -> Result<AnalyticsSummary> {
        // 1. Aggregate latest state & tier per distinct `job_id` using ClickHouse `argMax`.
        let state_sql = r#"
            SELECT latest_state, latest_tier, count() AS cnt
            FROM (
                SELECT
                    job_id,
                    argMax(state, event_epoch_ms) AS latest_state,
                    argMax(priority_tier, event_epoch_ms) AS latest_tier
                FROM jobs_lifecycle_events
                GROUP BY job_id
            )
            GROUP BY latest_state, latest_tier
            FORMAT JSON
        "#;
        let state_body = self.exec_sql(state_sql).await?;
        let state_resp: ChJsonResponse<ChStateCountRow> = serde_json::from_str(&state_body)?;

        let mut summary = AnalyticsSummary::default();
        for row in state_resp.data {
            let n = row.cnt.parse::<usize>().unwrap_or(0);
            summary.total_jobs += n;
            *summary.by_tier.entry(row.latest_tier).or_insert(0) += n;
            match parse_state(&row.latest_state) {
                JobLifecycleState::Submitted => summary.submitted += n,
                JobLifecycleState::Completed => summary.completed += n,
                JobLifecycleState::Failed => summary.failed += n,
                JobLifecycleState::DeadLettered => summary.dead_lettered += n,
                JobLifecycleState::Cancelled => summary.cancelled += n,
                JobLifecycleState::Replayed => summary.replayed += n,
                _ => {}
            }
        }

        // 2. Tally remaining un-replayed DLQ entries grouped by `error_fingerprint`.
        let dlq_sql = r#"
            SELECT error_fingerprint, count() AS cnt
            FROM (
                SELECT
                    job_id,
                    argMax(error_fingerprint, updated_at_ms) AS error_fingerprint,
                    argMax(replayed, updated_at_ms) AS replayed
                FROM jobs_dlq_entries
                GROUP BY job_id
            )
            WHERE replayed = 0
            GROUP BY error_fingerprint
            FORMAT JSON
        "#;
        let dlq_body = self.exec_sql(dlq_sql).await?;
        let dlq_resp: ChJsonResponse<ChDlqFpRow> = serde_json::from_str(&dlq_body)?;
        let mut by_fp: HashMap<String, usize> = HashMap::new();
        for row in dlq_resp.data {
            let n = row.cnt.parse::<usize>().unwrap_or(0);
            *by_fp.entry(row.error_fingerprint).or_insert(0) += n;
        }
        summary.dlq_by_fingerprint = by_fp;

        Ok(summary)
    }

    /// Queries the full historical lifecycle timeline for a single `job_id` from ClickHouse
    /// (Tier 4 fallback for `GetJobStatus` after pod restarts or Redis/ScyllaDB TTL expiry).
    pub async fn query_job_record(&self, job_id: &str) -> Result<Option<JobRecord>> {
        // Escape single quotes defensively before interpolating into the ClickHouse query.
        let escaped = job_id.replace('\'', "''");
        let sql = format!(
            "SELECT event_id, job_id, tenant_id, idempotency_key, priority_tier, state, \
             event_epoch_ms, worker_id, fencing_token, attempt, error_fingerprint, \
             error_message, availability_zone \
             FROM jobs_lifecycle_events \
             WHERE job_id = '{escaped}' \
             ORDER BY event_epoch_ms ASC \
             FORMAT JSON"
        );
        let body = self.exec_sql(&sql).await?;
        let resp: ChJsonResponse<ChLifecycleRow> = serde_json::from_str(&body)?;
        if resp.data.is_empty() {
            return Ok(None);
        }

        let events: Vec<LifecycleEvent> = resp
            .data
            .into_iter()
            .map(|r| LifecycleEvent {
                event_id: r.event_id,
                job_id: r.job_id,
                tenant_id: r.tenant_id,
                idempotency_key: r.idempotency_key,
                priority_tier: r
                    .priority_tier
                    .parse::<PriorityTier>()
                    .unwrap_or(PriorityTier::Tier1),
                state: parse_state(&r.state),
                event_epoch_ms: r.event_epoch_ms,
                worker_id: r.worker_id,
                fencing_token: r.fencing_token,
                attempt: r.attempt,
                error_fingerprint: r.error_fingerprint,
                error_message: r.error_message,
                availability_zone: r.availability_zone,
            })
            .collect();

        let last = events.last().unwrap();
        Ok(Some(JobRecord {
            job_id: last.job_id.clone(),
            tenant_id: last.tenant_id.clone(),
            priority_tier: last.priority_tier,
            current_state: last.state,
            last_updated_ms: last.event_epoch_ms,
            events,
        }))
    }
}

fn format_state(s: JobLifecycleState) -> &'static str {
    match s {
        JobLifecycleState::Submitted => "SUBMITTED",
        JobLifecycleState::Staged => "STAGED",
        JobLifecycleState::Dispatched => "DISPATCHED",
        JobLifecycleState::Executing => "EXECUTING",
        JobLifecycleState::Completed => "COMPLETED",
        JobLifecycleState::Retrying => "RETRYING",
        JobLifecycleState::Failed => "FAILED",
        JobLifecycleState::DeadLettered => "DEAD_LETTERED",
        JobLifecycleState::Cancelled => "CANCELLED",
        JobLifecycleState::Replayed => "REPLAYED",
    }
}

fn parse_state(raw: &str) -> JobLifecycleState {
    match raw.trim().to_ascii_uppercase().as_str() {
        "SUBMITTED" => JobLifecycleState::Submitted,
        "STAGED" | "SCHEDULED" => JobLifecycleState::Staged,
        "DISPATCHED" => JobLifecycleState::Dispatched,
        "EXECUTING" | "CLAIMED" => JobLifecycleState::Executing,
        "COMPLETED" => JobLifecycleState::Completed,
        "RETRYING" => JobLifecycleState::Retrying,
        "FAILED" => JobLifecycleState::Failed,
        "DEAD_LETTERED" => JobLifecycleState::DeadLettered,
        "CANCELLED" => JobLifecycleState::Cancelled,
        "REPLAYED" => JobLifecycleState::Replayed,
        _ => JobLifecycleState::Submitted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_clickhouse_json_aggregation_response() {
        let sample = r#"{
            "data": [
                {"latest_state": "COMPLETED", "latest_tier": "tier0", "cnt": "42"},
                {"latest_state": "DEAD_LETTERED", "latest_tier": "tier1", "cnt": "3"}
            ]
        }"#;
        let parsed: ChJsonResponse<ChStateCountRow> = serde_json::from_str(sample).unwrap();
        assert_eq!(parsed.data.len(), 2);
        assert_eq!(parse_state(&parsed.data[0].latest_state), JobLifecycleState::Completed);
        assert_eq!(
            parse_state(&parsed.data[1].latest_state),
            JobLifecycleState::DeadLettered
        );
    }
}
