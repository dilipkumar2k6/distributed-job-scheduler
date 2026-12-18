# Recurring & Cron Job Lifecycle Engine (`services/recurring-engine`) — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 5.1–5.7, 14.4).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Purpose & Decoupled Single-Occurrence Projection Invariant

Never pre-materialize infinite cron occurrences into ScyllaDB. Our **Recurring & Cron Engine** maintains **at most 1 active projected future occurrence ($T_{\text{next}}$)** per recurring rule in `scheduled_jobs`, using an **asynchronous baton-pass** via Kafka **`jobs.recurring.project`** so the Hierarchical Timing Wheel stays 100% DB-free and Redis-free.

```text
SubmitRecurringJob() ──► ScyllaDB recurring_job_definitions (ACTIVE)
                     ──► Kafka jobs.recurring.project (trigger: T_base = Now())
                                   │
                                   ▼
Scheduler HTW Dispatch (T_k) ──► jobs.recurring.project (async baton pass, zero HTW DB I/O)
                                   │
                                   ▼
               services/recurring-engine (Projection Consumer + Reconciler Daemon)
                 1. Load rule from recurring_job_definitions (skip if PAUSED/TERMINATED)
                 2. Evaluate T_{k+1} = CronEvaluator(cron, T_k, IANA timezone + DST rules)
                 3. Mint deterministic idempotency_key = "{recurring_job_id}#{T_{k+1}}"
                    & deterministic job_id = UUIDv5(NAMESPACE, idempotency_key)
                 4. Call BatchSubmitJobs() gRPC (auto-routes to Band 1/2/3/4!)
                 5. Advance next_scheduled_epoch_ms = T_{k+1} via ScyllaDB Paxos LWT
```

---

## 2. Core Components Inside `services/recurring-engine`

### 2.1. Rule Management gRPC API (`SubmitRecurringJob`, `Pause`, `Resume`, `Delete`)
* Persists rules to `async_tier_global.recurring_job_definitions` (`PRIMARY KEY (tenant_id, recurring_job_id)`): `cron_expression`, `timezone` (canonical IANA e.g. `America/New_York`), `catchup_policy` (`SKIP | RUN_ONCE | RUN_ALL`), `concurrency_policy` (`ALLOW | FORBID | REPLACE`), `priority`, `status` (`ACTIVE | PAUSED | TERMINATED`), `target_config`, `last_scheduled_epoch_ms`, `next_scheduled_epoch_ms`.
* On `SubmitRecurringJob`: validates cron syntax & IANA timezone via `croner` + `chrono-tz`, writes `ACTIVE` row (`LOCAL_QUORUM`), and publishes initial projection trigger `(tenant_id, recurring_job_id, Now())` to `jobs.recurring.project`.
* On `Pause` / `Delete`: updates `status = 'PAUSED'|'TERMINATED'` and invokes `CancelJob` on the single currently projected `job_id = UUIDv5(recurring_job_id#next_scheduled_epoch_ms)` so zero ghost occurrences fire.

### 2.2. Timezone & Daylight Saving Time (DST) Engine (`chrono-tz`)
* **Spring Forward (Non-Existent Local Time, e.g., `02:30` skipped)**: Deterministically shifts forward to the first valid wall-clock instant post-transition (`03:00` EDT) — never silently drops a daily job.
* **Fall Back (Ambiguous Local Time, e.g., `01:30` occurs twice)**: Always resolves to the **first occurrence** (`earliest()`) so billing/reconciliation jobs never double-fire on DST fallback nights.

### 2.3. Catch-Up & Backfill Policies (Post-Pause / Outage Recovery)
When `Resume` or the Reconciler detects `next_scheduled_epoch_ms < Now()`:
* **`SKIP`**: Compute `T_next = CronEvaluator(cron, Now(), tz)` and project only the next future run.
* **`RUN_ONCE`**: Project `1` immediate Band 1 catch-up run (`T_now`) + advance chain to the next future run.
* **`RUN_ALL`**: Sequentially materialize missed runs from `last_scheduled_epoch_ms` up to `Now()`, hard-capped at `MAX_BACKFILL_ITERATIONS = 50` per cycle to prevent self-inflicted backfill storms.

### 2.4. Execution Concurrency Gate (`scheduler-idemp-redis`)
Shared key: `lock:recurring:{tenant_id}:{recurring_job_id}` (TTL = `job.timeout_ms + 30s`, released by `dispatch-worker` on terminal completion):
* **`ALLOW`**: Bypass lock; concurrent occurrences run in parallel.
* **`FORBID`**: At dispatch time, if `lock:recurring:` is held, suppress publishing to `jobs.dispatch.<tier>`, emit `SKIPPED_CONCURRENT` to `jobs.events.lifecycle`, and **still** emit the baton pass to `jobs.recurring.project` so $T_{k+1}$ never stalls.
* **`REPLACE`**: Issue `CancelJob` against the currently running `job_id` stored in `lock:recurring:`, overwrite lock with the new `job_id`, and dispatch the fresh occurrence.

### 2.5. Self-Healing Reconciliation Daemon (`60s` Sweeper)
If a Scheduler Node crashes mid-dispatch before emitting the baton pass to `jobs.recurring.project`, the recurring chain could stall. A distributed **Reconciliation Daemon** (leader-elected via `etcd` lease) scans `recurring_job_definitions` every `60s` for `status = 'ACTIVE' AND next_scheduled_epoch_ms < Now() - 120s`, applies the rule's `catchup_policy`, and re-injects the baton pass into `jobs.recurring.project` (deduplicated safely by `UUIDv5(recurring_job_id#T_next)` + Paxos LWT `IF next_scheduled_epoch_ms = :old`).

---

## 3. Monorepo Blueprint & Verification

```text
services/recurring-engine/
├── Cargo.toml            # croner, chrono-tz, uuid(v5), tonic, rdkafka, scylla-kit, redis-kit
└── src/
    ├── main.rs           # gRPC rule API + Kafka projection consumer + etcd-elected reconciler
    ├── cron_tz.rs        # IANA timezone + DST Spring-Forward / Fall-Back deterministic evaluator
    ├── projector.rs      # jobs.recurring.project consumer + UUIDv5 idempotency + LWT advance
    ├── concurrency.rs    # ALLOW / FORBID / REPLACE Redis gate helpers
    └── reconciler.rs     # 60s self-healing stalled-chain sweeper
```

* **Verification**: Unit tests covering DST Spring-Forward (`2026-03-08 02:30 America/New_York`) and Fall-Back (`2026-11-01 01:30 America/New_York`), `SKIP`/`RUN_ONCE`/`RUN_ALL` (50-cap), deterministic `UUIDv5` duplicate suppression, `FORBID`/`REPLACE` lock behavior, and Reconciler stalled-chain recovery.
