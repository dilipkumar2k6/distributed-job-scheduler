# The 4-Phase Distributed Job Cancellation Protocol (`services/cancellation-api`) — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 11, 11.1–11.2, 14.3).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Purpose & Zero Ghost Dispatches Invariant

Cancelling a job across a 4-band, multi-AZ asynchronous pipeline cannot rely on deleting Kafka messages or scanning 1,000 Scheduler Nodes' timing wheels. Instead, **`services/cancellation-api`** (`CancelJob(tenant_id, job_id, reason)`) enforces a deterministic **4-Phase Hierarchical Revocation Protocol** anchored on the **`24h` Redis Tombstone (`cancelled:{job_id}`)** in `scheduler-idemp-redis`.

```text
CancelJob(tenant_id, job_id, reason)
   │
   ├── 1. Parallel Stage Discovery (< 2ms):
   │       • scheduler-idemp-redis: GET job:term:{t}:{id}, EXISTS lease:{id}, EXISTS cancelled:{id}
   │       • scheduler-edge-redis:  GET job:raw:{t}:{id}
   │       • ScyllaDB:              SELECT * FROM job_lookup WHERE tenant_id=? AND job_id=?
   │
   ├── 2. Phase 4 Guard (Already Terminal?):
   │       • If job:term == COMPLETED/FAILED (or ClickHouse >7d hit) ──► return HTTP 409 / FAILED_PRECONDITION
   │
   └── 3. Coordinated Non-Terminal Revocation (All 4 Bands):
           ├── [ALWAYS] SET cancelled:{job_id} "1" EX 86400 in scheduler-idemp-redis  (Zero Ghost Dispatches!)
           ├── [ALWAYS] Emit CANCELLED audit event to Kafka jobs.events.lifecycle
           ├── [Phase 1: job:raw hit]      SET job:raw:{t}:{id} status=CANCELLED (Band 3/4 Ingestion drops before DB write)
           ├── [Phase 2: job_lookup hit]   CQL UPDATE scheduled_jobs SET job_status='CANCELLED' (Loader skips at T-30m)
           └── [Phase 3: Δt ≤ 30m]         Best-effort Smart LB RPC EvictFromWheel(shard_id, job_id) (frees HTW RAM)
```

---

## 2. Exact Phase-by-Phase Execution Semantics

| Phase | Lifecycle Window | Action Performed by `cancellation-api` | Downstream Enforcement Point |
| :--- | :--- | :--- | :--- |
| **Phase 1: Immediate In-Flight** | `0 < t <= 10s` post-submit (**All 4 Bands**) | Write `SET cancelled:{job_id} "1" EX 86400` (`scheduler-idemp-redis`) + mark `job:raw:{t}:{id}` `CANCELLED` (`scheduler-edge-redis`). | Band 1 Workers & Band 2 Ephemeral Consumers drop on `cancelled:{job_id}`; Band 3/4 Ingestion Consumers drop before ScyllaDB write (**0 disk writes**). |
| **Phase 2: Dormant Scheduled** | `10s < t < T_sched - 30m` (**Band 4 NVMe**) | Resolve `(time_bucket, virtual_shard_id, scheduled_epoch_ms)` via `job_lookup`; execute idempotent CQL `UPDATE scheduled_jobs SET job_status = 'CANCELLED'`. | Scheduler Node Loader skips `job_status != 'SCHEDULED'` at $T_{\text{sched}} - 30\text{m}$ (**0 RAM loaded**). |
| **Phase 3: Active Horizon / Staged** | `T_sched - 30m <= t <= T_sched` (**Bands 2–4**) | `cancelled:{job_id}` tombstone already set + fire-and-forget `EvictFromWheel` via Envoy Smart LB (`x-shard-id`). | Even if the best-effort eviction hint misses or job is already in Kafka, Worker pre-flight pipeline sees `cancelled:{job_id}` and drops with **0 execution**. |
| **Phase 4: Post-Execution Terminal** | `t > T_sched` (**All 4 Bands**) | Hit on `job:term:{t}:{id}` / `idemp:` (or ClickHouse `jobs_lifecycle_latest` fallback if `> 7d`). | Reject with `gRPC FAILED_PRECONDITION` / `HTTP 409 Conflict` (idempotent `OK` if already `CANCELLED`). |

---

## 3. Active In-Flight Lease Handling (Optional Cooperative Abort)
* If `lease:{job_id}` is already held (status = `EXECUTING`), `CancelJob` still sets `cancelled:{job_id}` (preventing any future retry if the current attempt fails) and returns `CANCELLING_IN_FLIGHT` (or `409 Conflict` when strict `cancel_only_if_not_started=true` is requested).
* Future `dispatch-worker` heartbeat renewals can optionally check `EXISTS cancelled:{job_id}` in the 1.5s Lua heartbeat script to trigger cooperative `CancellationToken::cancel()` on long-running jobs.

---

## 4. Monorepo Blueprint & Verification

```text
services/cancellation-api/   # Or hosted alongside ingress-api as a dedicated tonic service
├── Cargo.toml               # tonic, redis-kit, scylla-kit, kafka-kit, telemetry-kit
└── src/
    ├── main.rs              # gRPC CancelJob() + HTTP DELETE /v1/jobs/{id}
    ├── discovery.rs         # Parallel 3-store stage discovery (Redis + ScyllaDB + ClickHouse fallback)
    └── revoker.rs           # Atomic 4-phase revocation + best-effort Smart LB EvictFromWheel client
```

* **Verification**: Unit & E2E tests proving all 4 phases: (1) Band 1 job in Kafka drops with `0` downstream HTTP calls; (2) Band 3/4 in `jobs.ingress.buffered` writes `0` rows to ScyllaDB; (3) Band 4 dormant row marked `CANCELLED` is skipped by Loader; (4) `COMPLETED` job returns `409 Conflict`; (5) repeated `CancelJob` is idempotent.
