# Operational Control Plane & Job Management Dashboard (`services/control-plane-api` + `lifecycle-sink` + `dlq-replayer`) — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 9.7, 14.5, 15.1–15.3).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Purpose & Decoupled Read-Path Architecture

To deliver **job submission, job cancellation, live progress tracking, analytics, DLQ triage, and 3-AZ cluster administration** across **100+ Billion jobs** without ever touching Scheduler Node RAM or burdening ScyllaDB's 1.5M QPS write path, the Control Plane is built on **four decoupled components**:

```text
Kafka jobs.events.lifecycle (Zstd micro-batches, acks=1)
   ├──► services/lifecycle-sink (ClickHouse Group) ──► Regional ClickHouse OLAP (jobs_lifecycle_latest, <30ms)
   └──► services/lifecycle-sink (S3 Archive Group) ──► Regional S3/Parquet (90–365d sovereign compliance)

Operators / Tenant Engineers (OIDC / mTLS + RBAC)
   │
   ▼
web/console (React / TypeScript Dashboard) ──► services/control-plane-api (Rust / Axum)
                                                 ├── Submit Job (1-Off/Cron) ──► BatchSubmitJobs() / SubmitRecurringJob()
                                                 ├── Cancel Job (Single/Bulk)──► CancelJob() (4-Phase Revocation)
                                                 ├── Live Job Progress       ──► GetJobStatus() 3-Tier Waterfall + ClickHouse
                                                 ├── Analytics View          ──► ClickHouse OLAP + Regional Prometheus
                                                 ├── DLQ Triage & Replay     ──► services/dlq-replayer ──► BatchSubmitJobs()
                                                 └── SRE Policy & Cluster    ──► Regional etcd + Zonal Coordinator APIs
```

---

## 2. Core Services & Storage Schemas

### 2.1. `services/lifecycle-sink` (ClickHouse OLAP + Cold S3/Parquet Archiver)
* **ClickHouse Consumer Group (`lifecycle-clickhouse-sink`)**: Consumes `jobs.events.lifecycle` in `5,000`-event / `1s` batches and bulk-inserts into regional ClickHouse:
  ```sql
  -- Append-only event lineage (full stage transitions)
  CREATE TABLE jobs_lifecycle_events (
      tenant_id String, job_id UUID, parent_job_id Nullable(UUID),
      state LowCardinality(String), band UInt8, priority_tier UInt8,
      az LowCardinality(String), worker_id String, fencing_token UInt64,
      attempt UInt16, error_fingerprint String, error_reason String,
      event_ts_ms Int64
  ) ENGINE = MergeTree()
  PARTITION BY toYYYYMM(fromUnixTimestamp64Milli(event_ts_ms))
  ORDER BY (tenant_id, job_id, event_ts_ms)
  TTL fromUnixTimestamp64Milli(event_ts_ms) + INTERVAL 30 DAY;

  -- Latest-state materialized view for < 30ms faceted search & GetJobStatus Tier 3
  CREATE TABLE jobs_lifecycle_latest ( ... )
  ENGINE = ReplacingMergeTree(event_ts_ms)
  ORDER BY (tenant_id, state, priority_tier, job_id);
  ```
* **S3/Parquet Consumer Group (`lifecycle-s3-archiver`)**: Writes hourly Zstd-compressed Parquet partitions (`s3://<regional-audit-bucket>/lifecycle/dt=YYYY-MM-DD/hr=HH/`) pinned strictly inside the sovereign region (`90–365d` retention).

### 2.2. `services/dlq-replayer` (`ReplayDLQJobs` — Rate-Limited Safe Replay)
* Consumes matching records from `jobs.dlq.<tier>` filtered by `tenant_id`, `job_id`, `error_fingerprint`, or `[start_ts, end_ts]`.
* Resets `retry_count = 0`, mints a **fresh `job_id`** while preserving `parent_job_id` for lineage, and optionally rotates `idempotency_key` (`replay#<attempt_id>`).
* Re-submits through standard **`BatchSubmitJobs()`** behind a **token-bucket replay rate limiter** (e.g., `500 tasks/sec` default) so replaying 100K DLQ jobs never triggers a thundering-herd outage on a recovering downstream service.
* Emits an immutable `REPLAYED` audit event to `jobs.events.lifecycle`.

### 2.3. `services/control-plane-api` (REST/gRPC + RBAC + Audit Log)
* **Strict Multi-Tenant RBAC**: Validates OIDC JWT claims (`roles`: `TENANT_VIEWER`, `TENANT_OPERATOR`, `PLATFORM_SRE`). Tenant roles are hard-scoped by `WHERE tenant_id = jwt.tenant_id` on every ClickHouse query, `CancelJob`, and `ReplayDLQJobs` call.
* **Immutable Audit Trail**: Every mutating operator action (`CancelJob`, `ReplayDLQJobs`, `UpdateTenantCap` in `etcd`, `DrainSchedulerNode`, `PauseRecurringRule`) records `{actor_sub, role, tenant_id, action, payload_hash, timestamp_ms}` into ClickHouse `control_plane_audit_log`.

### 2.4. `web/console` — Complete Dashboard Feature Specification

| Dashboard Module | Core User Capabilities | Backend API & Data Source |
| :--- | :--- | :--- |
| **1. Submit Job (One-Off & Recurring Cron)** | Interactive form + raw JSON editor to submit one-off jobs (showing live **Band 1–4 preview** from `scheduled_epoch_ms`), priority tier selector (`tier0/1/2` clamped by tenant entitlement), auto/custom `idempotency_key`, `execution_target` builder (HTTP/2, gRPC, BYOW, Sandbox, CloudEvent), automatic `> 2 KB` S3 Claim-Check upload, and **Recurring Cron builder** showing the next 5 DST-aware fire times. | `POST /api/v1/jobs` → `BatchSubmitJobs()`<br>`POST /api/v1/recurring` → `SubmitRecurringJob()` |
| **2. Cancel Job (Single & Bulk)** | One-click cancel from any job detail page or multi-select bulk cancel by `job_id` list, `tenant_id`, or `recurring_job_id`; displays exact cancellation phase (`Phase 1–3` revoked vs. `Phase 4: 409 Conflict` if already completed) and requires a mandatory audit `reason`. | `DELETE /api/v1/jobs/{job_id}` → `CancelJob()`<br>`POST /api/v1/jobs/bulk-cancel` |
| **3. Live Job Explorer & Progress Waterfall** | Real-time table of submitted jobs filterable by `job_id`, `idempotency_key`, `tenant_id`, `state`, `band`, `tier`, and time range. Clicking any job opens a **live progress waterfall** (`SUBMITTED → SCHEDULED → LOADING → IN_WHEEL → DISPATCHED → CLAIMED → EXECUTING → COMPLETED/FAILED`) with per-attempt latency, worker pod ID, fencing token $\tau$, HTTP/gRPC response status, and a deep-link to its W3C `traceparent` distributed trace. | `GET /api/v1/jobs` (ClickHouse `jobs_lifecycle_latest`)<br>`GET /api/v1/jobs/{id}` (`GetJobStatus()` 3-Tier Waterfall + `jobs_lifecycle_events`) |
| **4. Analytics View** | Interactive charts across selectable windows (`15m`, `1h`, `24h`, `7d`, `30d`): **(a)** throughput by Band (`1–4`) and Tier (`0–2`); **(b)** scheduling precision drift ($P50/P95/P99$ vs. Tier 0 `< 20ms` SLO); **(c)** success vs. retry vs. DLQ error rates; **(d)** top tenants by QPS, concurrency saturation, and `.deferred` deflection rate; **(e)** regional SLO error-budget burn rate. | `GET /api/v1/analytics/*` (ClickHouse rollups + Regional Prometheus PromQL proxy) |
| **5. DLQ Triage & Safe Replay** | Groups dead-lettered poison pills by `error_fingerprint` (showing count, first/last seen, affected tenant, and sample stack trace). Lets operators inspect/patch payloads, run **single or bulk `ReplayDLQJobs`** with a configurable rate limit (`tasks/sec`) and optional `idempotency_key` rotation, and follow `parent_job_id → child_job_id` replay lineage. | `GET /api/v1/dlq` (ClickHouse + `jobs.dlq.<tier>`)<br>`POST /api/v1/dlq/replay` → `services/dlq-replayer` |
| **6. Recurring Cron Manager** *(Bonus)* | List all active/paused recurring rules, toggle `Pause`/`Resume`/`Terminate`, trigger an on-demand **"Run Now"** test occurrence, inspect catch-up/concurrency policy (`FORBID`/`REPLACE`), and view occurrence history. | `GET/POST /api/v1/recurring/*` → `services/recurring-engine` |
| **7. Platform SRE Cluster & Policy Console** *(Bonus — `PLATFORM_SRE` only)* | Live **3-AZ Cluster Health & Shard Heatmap** (Zonal Coordinator leaders, Scheduler Node shard counts & wheel depth, Kafka ISR & consumer lag, `scheduler-idemp-redis` cluster slots), one-click **Graceful Node Drain (`DrainNode`)**, **Live `etcd` Policy Editor** (adjust `max_inflight_per_tenant`, toggle `SHARED`/`DEDICATED` partitions, canary rollout + 1-click rollback), and **Immutable RBAC Audit Log** search. | `GET /api/v1/cluster/topology` + `PUT /api/v1/policies/*` (`etcd`) + `GET /api/v1/audit` (ClickHouse `control_plane_audit_log`) |

---

## 3. Monorepo Blueprint & Verification

```text
services/
├── lifecycle-sink/       # Rust: Kafka jobs.events.lifecycle -> ClickHouse + S3/Parquet
├── dlq-replayer/         # Rust: Kafka jobs.dlq.<tier> -> token-bucket -> BatchSubmitJobs()
└── control-plane-api/    # Rust (Axum): RBAC, ClickHouse search, etcd policy API, Prometheus proxy
web/
└── console/              # React + TypeScript + Vite operational dashboard
```

* **Verification**: Unit tests for RBAC tenant-isolation enforcement, DLQ token-bucket rate limiter, and `parent_job_id` lineage preservation; E2E `kind` test inserting ClickHouse + proving `DLQ → ReplayDLQJobs → COMPLETED` end-to-end.
