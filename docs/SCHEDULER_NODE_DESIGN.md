# Unified Scheduler Node Pod (`services/scheduler-node`) — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 4, 7, 8.2–8.5, 12.1.5, 13.2).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Purpose, Scope & Compute-Only Invariant

Each **Unified Scheduler Node Pod** is a **purely in-memory, compute-only Rust process** (`tokio` + `tonic` + `scylla` + `rdkafka`) with **zero durable local disk state** and **zero cross-AZ RAM replication** (`README.md` Section 12.1.5). It owns a dynamically assigned subset of logical compute shards `ShardID = (tenant_id, time_bucket, virtual_shard_id)` granted by the **Zonal Coordinator** with a monotonic fencing token $\tau$.

```text
                BAND 2 & 3 (Push via Smart LB)                   BAND 4 & RECOVERY (Pull)
           ┌──────────────────────────────────────┐       ┌────────────────────────────────────┐
           │  Envoy Smart LB (xDS < 50ms sync)    │       │  ScyllaDB NVMe (LOCAL_QUORUM)      │
           │  x-shard-id + x-fencing-token: τ     │       │  scheduled_jobs / shard_progress   │
           └──────────────────┬───────────────────┘       └─────────────────┬──────────────────┘
                              │ gRPC StageTaskBatch()                       │ 1m Sliding Frontier
                              ▼                                             ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                             UNIFIED SCHEDULER NODE POD (Rust / Tokio)                           │
│                                                                                                 │
│  ┌──────────────────────────────┐                     ┌──────────────────────────────────────┐  │
│  │ Feeder A: Hosted gRPC Server │                     │ Feeder B: In-Process Loader Engine   │  │
│  │ • Validates shard + token τ  │                     │ • [T+30m, T+31m) LIMIT 5000 paging   │  │
│  │ • STALE_FENCING_TOKEN reject │                     │ • Band 3 ingest_mode='COLD_SCAN'     │  │
│  └──────────────┬───────────────┘                     │ • Recovery: Redis MGET pre-filter    │  │
│                 │                                     └──────────────────┬───────────────────┘  │
│                 └────────────────────┐                 ┌─────────────────┘                      │
│                                      ▼                 ▼                                        │
│                        ┌──────────────────────────────────────────────┐                         │
│                        │   Per-Shard Dedup Set + 4-Tier HTW Core      │                         │
│                        │   • wheel.insert_if_absent() (< 50ns)        │                         │
│                        │   • Wheel 0 (100×10ms, Tier 0 P99 < 20ms)    │                         │
│                        │   • Wheel 1 (60×1s) ← Wheel 2 (60×1m) ← W3/4 │                         │
│                        └──────────────────────┬───────────────────────┘                         │
│                                               │ O(1) Atomic Swap (< 50ns)                       │
│                                               ▼                                                 │
│                        ┌──────────────────────────────────────────────┐                         │
│                        │   Lock-Free MPMC Cascade Pool + WFQ Dispatch │                         │
│                        │   • 1,000-task chunks, T-5s pre-roll         │                         │
│                        │   • 500ms Heartbeat + 1.5s Monotonic Watchdog│                         │
│                        └──────┬──────────────────────────┬────────────┘                         │
└───────────────────────────────┼──────────────────────────┼──────────────────────────────────────┘
                                │ Kafka (x-shard-fencing-token: τ)         │ Paxos LWT (500ms)
                                ▼                                          ▼
              jobs.dispatch.<tier> + jobs.recurring.project     ScyllaDB shard_progress
```

### Core Architectural Invariants
1. **Zero Kafka Consumers Inside Scheduler Pods**: Scheduler pods never consume Kafka; Band 2 (`Ephemeral Consumers`) and Band 3 (`Ingestion Consumers`) push into the pod's single Hosted gRPC `StageTaskBatch()` endpoint via the Shard-Aware Smart LB.
2. **Single Source of Truth for Shard Ownership**: A pod only accepts RPCs, scans ScyllaDB, or ticks wheels for shards present in its local `ShardTable` with an unexpired `1,500ms` `CLOCK_MONOTONIC_RAW` watchdog lease.
3. **Zero GC Pauses & Tiny Memory Footprint**: Compact 64-byte task entries (`~13.3 MB` RAM per node at 1,000 nodes / 208M active horizon tasks) eliminate stop-the-world pauses that cause false lease expirations.

---

## 2. In-Memory Hierarchical Timing Wheel (`Wheel 0..4`) & Cascade Pool

### 2.1. Wheel Ring Geometry & Priority Precision

| Wheel Tier | Buckets | Tick Resolution | Coverage | Role |
| :--- | :--- | :--- | :--- | :--- |
| **`Wheel 0` (Sub-Second)** | `100` | `10 ms` | `1 second` | **Tier 0 only** (`T - 1s` cascade from Wheel 1) → guarantees **$P50 < 5\text{ms}, P99 < 20\text{ms}$** dispatch precision. |
| **`Wheel 1` (Seconds)** | `60` | `1 second` | `60 seconds` | Active execution ring (Tier 1 dispatches on `100ms` sub-buckets; Tier 2 on `1s` tick). |
| **`Wheel 2` (Minutes)** | `60` | `1 minute` | `60 minutes` | Holds 100% of steady-state `30m` lookahead window (slots `0..30`). |
| **`Wheel 3` (Hours)** | `24` | `1 hour` | `24 hours` | Dormant (`< 1 KB` overhead); activated for ephemeral timers or DB-maintenance `LOADER_HORIZON` expansion. |
| **`Wheel 4` (Days)** | `30` | `1 day` | `30 days` | Dormant (`< 1 KB` overhead); emergency horizon buffer. |

### 2.2. Compact In-Memory Representation (`64 bytes` per Entry)

```rust
/// 64-byte cache-line-aligned in-memory timer entry (zero heap payload copy on hot path).
#[repr(C, align(64))]
pub struct CompactTaskEntry {
    pub job_id: [u8; 16],          // UUIDv7 (16B)
    pub scheduled_epoch_ms: i64,   // Target execution timestamp (8B)
    pub shard_idx: u32,            // Dense local index into ShardTable (4B)
    pub priority_tier: u8,         // 0=Tier0, 1=Tier1, 2=Tier2 (1B)
    pub flags: u8,                 // bit0=recurring, bit1=overdue, bit2=claim_check (1B)
    pub retry_count: u16,          // (2B)
    pub fencing_token: u64,        // Shard generation τ at insertion (8B)
    pub payload_handle: u64,       // Arena slab offset for envelope metadata (8B)
    pub next_ptr: *mut CompactTaskEntry, // Intrusive singly-linked list pointer (8B)
    pub _pad: [u8; 8],             // Pad to exact 64B cache line (8B)
}
```

* **Per-Shard $O(1)$ Deduplication**: Each active shard maintains `active_wheel_jobs: DashSet<Uuid>` (`< 50ns` lookup). `wheel.insert_if_absent(entry)` atomically checks/inserts the `job_id` before linking into the target slot, guaranteeing zero duplicate wheel entries across Band 3 gRPC pushes, Band 4 frontier scans, and CDC failsafe sweeps.
* **Lock Striping**: Each wheel bucket has its own fine-grained `parking_lot::Mutex` (`60` independent locks on Wheel 1, `60` on Wheel 2, `100` on Wheel 0) so parallel gRPC staging, Loader ingestion, and cascade workers never serialize on a global wheel lock.

### 2.3. Lock-Free Background Cascade Worker Pool (`T - 5s` Pre-Roll)
To prevent a minute bucket holding `100,000+` tasks from stalling the `10ms`/`1s` tick thread:
1. **$O(1)$ Atomic Bucket Detachment (`< 50ns`)**: At `$T - 5\text{s}$` before the next minute boundary, the tick thread atomically swaps the Wheel 2 slot head (`AtomicPtr::swap(null_mut(), AcqRel)`) and immediately resumes ticking.
2. **Cache-Line-Padded Vyukov MPMC Ring Buffer**: The detached chain is sliced into `1,000`-task `TaskChunkBatch` blocks and pushed into a power-of-two, 64-byte-padded lock-free MPMC queue (`crossbeam_queue::ArrayQueue` / custom Vyukov ring).
3. **Adaptive 3-Phase Worker Backoff**: Cascade workers spin `0..32` iterations (`std::hint::spin_loop()`, `~10–40ns`), yield `33..64` (`std::thread::yield_now()`), then park on `tokio::sync::Notify` until the next detach.
4. **Tiered Shedding**: Under burst load (`> 80%` ring occupancy), cascade workers prioritize Tier 0/1 chunks and dynamically expand concurrency up to `4×` CPU cores.

---

## 3. Dual Feeders: Hosted gRPC (`StageTaskBatch`) & In-Process Loader

### 3.1. Feeder A: Hosted gRPC Service (`StageTaskBatch` — Bands 2 & 3)
* **Endpoint**: `tonic` HTTP/2 gRPC server (`:50051`) implementing `InternalStagingService::StageTaskBatch`.
* **Fencing Validation (First Line of Defense)**:
  1. Look up `shard_id` in local `ShardTable` (`DashMap<ShardId, ShardState>`).
  2. Verify `shard.is_lease_alive()` (monotonic watchdog `< 1,500ms`) AND `req.fencing_token >= shard.fencing_token`.
  3. On mismatch or revoked shard, immediately return `Status::failed_precondition("STALE_FENCING_TOKEN")` with metadata headers `x-current-owner` and `x-current-token` so Envoy Smart LB retries against the new owner in `< 5ms`.
* **O(1) Insertion**: For each task in the batch, call `wheel.insert_if_absent()` (`< 1μs` per task) into `Wheel 0` (if Tier 0 & $\Delta t \le 1\text{s}$), `Wheel 1` ($\Delta t < 60\text{s}$), or `Wheel 2` ($60\text{s} \le \Delta t \le 30\text{m}$).

### 3.2. Feeder B: In-Process Loader Engine (Band 4 Steady-State & Recovery)
* **Driver**: Async Rust `scylla` driver (`LOCAL_QUORUM` consistency, shard-aware token routing to local-AZ ScyllaDB nodes).
* **1-Minute Sliding Frontier (`STEADY_STATE` mode)**:
  * Fires every `60s` for each active shard owned by the node, scanning strictly $[T_{\text{frontier}}, T_{\text{frontier}} + 60\text{s})$ where $T_{\text{frontier}} = \lfloor T / 60\text{s} \rfloor \times 60\text{s} + 30\text{m}$.
  * **Cursor Pagination (`LIMIT 5000`)**: Uses ScyllaDB `PagingState` tokens so dense batch minutes never OOM the node.
  * **Cross-Hour Rollover**: Automatically switches `time_bucket` (`YYYY-MM-DD-HH`) when the `+30m` frontier crosses the top of the hour (`14:30` → `15:00`), unlinking exhausted `$H_0$` shard cursors in $O(1)$ at `$H_1$`.
  * **Band 3 Isolation (Zero Redundant Pulls)**: In `STEADY_STATE` mode, skips any row where `ingest_mode == "ACTIVE_PUSH"` in memory (no `ALLOW FILTERING`). In `RECOVERY` mode, disables this filter so all Band 3 + Band 4 rows reload cleanly.
  * **Adaptive Backpressure**: Pauses frontier pre-fetching whenever local MPMC ring occupancy exceeds `75%` or heap RSS crosses `80%`, protecting live Wheel 0/1 dispatch SLOs.

---

## 4. Crash-Recovery Rehydration Protocol (`< 2.0s`)

When **Zonal Coordinator** reassigns an orphaned shard to replacement **Node B** with bumped fencing token $\tau_{\text{new}} = \tau_{\text{prev}} + 1$:

1. **Step 1 — Paxos LWT Storage Lease Barrier**: Before scanning or ticking, Node B executes conditional CAS on `async_tier_global.shard_leases` (`IF fencing_token < :tau_new`). Only on `[applied] == true` does it proceed.
2. **Step 2 — Watermark-Anchored Query (Never `Now()`)**:
   * Fetch `last_dispatched_watermark_ms` from `async_tier_global.shard_progress` (handles cross-hour crash boundaries like `14:59:58` → `15:00:03`).
   * Scan ScyllaDB `[T_watermark, Now() + 30m)` in `RECOVERY` mode (reloading both `ACTIVE_PUSH` and `COLD_SCAN`).
3. **Step 3 — Split Window Reconciliation**:
   * **Future Zone (`scheduled_epoch_ms > Now() + 10s`)**: Definitely never dispatched by dead Node A → insert directly into Wheel 2 with **zero Redis calls**.
   * **Vulnerability Window (`[T_watermark, Now() + 10s]`)**: Issue a single pipelined `scheduler-idemp-redis` batch lookup (`EXISTS cancelled:{id}`, `EXISTS lease:{id}`, `GET idemp:{t}:{k}`, `GET job:term:{t}:{id}`):
     * Hit on `cancelled:`, active `lease:`, or terminal `idemp:`/`job:term:` → **DISCARD** (already cancelled, in-flight, or completed).
     * Miss on all → **LOAD**: if `scheduled_epoch_ms <= Now()`, mark **Overdue** and dispatch immediately to Kafka `jobs.dispatch.<tier>` (or Wheel 1 Slot 0); otherwise insert into Wheel 0/1.
4. **Step 4 — Activate & Ack**: Register shard in `ShardTable`, activate `StageTaskBatch()` acceptance, and send `ShardAssignedAck(shard_id, tau_new)` to Zonal Coordinator (`< 2.0s` total failover).

---

## 5. Dispatch Pipeline, Watermark Checkpoints & Watchdog Self-Fencing

### 5.1. Async Kafka Dispatch + Per-Tenant WFQ Fair-Share
* **Non-Blocking Dispatch**: Expired timer entries from `Wheel 0`/`Wheel 1` are handed to an async `KafkaDispatchProducer` (`rdkafka`, `acks=all`, `lz4`, `linger.ms=1` for Tier 0 / `5ms` for Tier 1–2) routing to `jobs.dispatch.tier0|1|2`.
* **Fencing Header Propagation**: Every Kafka record carries `x-shard-fencing-token: <tau>` and `x-partition-class: shared|dedicated` so downstream workers drop stale zombie dispatches (`token < highest_seen`).
* **Upstream WFQ Deferral**: When Prometheus/Kafka lag feedback signals downstream saturation, a per-tenant Weighted Fair Queuing (WFQ) shaper caps noisy tenants to their fair share $C_i = w_i / \sum w_j$, holding excess Tier 1/2 dispatches in a bounded local deferral ring while keeping Tier 0 unthrottled.
* **Recurring Baton Pass (Zero DB I/O on Tick Thread)**: If `entry.flags & RECURRING != 0`, the dispatcher asynchronously publishes `(tenant_id, parent_recurring_job_id, scheduled_epoch_ms)` to `jobs.recurring.project` so the Recurring Projection Consumer computes $T_{k+1}$ off the hot path.

### 5.2. 500ms ScyllaDB Watermark Checkpointing (Paxos LWT)
Every `500ms` per active shard, a background checkpointer persists `last_dispatched_watermark_ms` to `async_tier_global.shard_progress` via ScyllaDB Paxos LWT:
```sql
UPDATE async_tier_global.shard_progress
SET last_dispatched_watermark_ms = ?, lease_fencing_token = ?, lease_owner = ?
WHERE tenant_id = ? AND shard_id = ?
IF lease_fencing_token <= ?;
```
If `[applied] == false`, the node immediately detects it has been fenced and revokes the shard locally.

### 5.3. 500ms Heartbeat, 1.5s Monotonic Watchdog & Graceful Drain
* **Coordinator Heartbeat (`500ms`)**: Sends active shard list, fencing tokens, CPU/RAM/lag telemetry to Zonal Coordinator via bidirectional gRPC stream.
* **Hardware Watchdog (`CLOCK_MONOTONIC_RAW`, `1,500ms`)**: Uses `std::time::Instant` (Linux `CLOCK_MONOTONIC_RAW`, immune to NTP clock jumps). If `1,500ms` elapse without a Coordinator heartbeat ACK, the watchdog immediately halts the Loader, rejects `StageTaskBatch()` RPCs, and unlinks all in-memory wheel shards **before** the Coordinator grants $\tau + 1$ to another node.
* **Graceful Handoff (`PrepareHandoff` / `SIGTERM`)**: Stops Loader for the migrating shard, drains the current `1s` Wheel 1 tick, commits the final LWT watermark, and drops Wheel 2–4 entries in $O(1)$ (zero network state transfer—Node B rehydrates cleanly from ScyllaDB).

---

## 6. Monorepo Codebase Blueprint (`services/scheduler-node`)

Integrates seamlessly into the existing Cargo workspace (`Cargo.toml`) alongside `services/dispatch-worker` and `services/deferred-forwarder`:

```text
distributed-jobs-schedular-design/
├── proto/scheduler/v1/
│   ├── internal_stage.proto          # StageTaskBatch(), PrepareHandoff() (already scaffolded)
│   └── coordinator.proto             # [New] RegisterSchedulerNode(), HeartbeatStream(), ShardAssignedAck()
├── crates/
│   ├── common-types/                 # [Reuse] PriorityTier, TaskExecutionEnvelope, ShardId
│   ├── kafka-kit/                    # [Reuse] KafkaDispatchProducer + fencing headers
│   ├── redis-kit/                    # [Reuse] ClusterConnection pre-flight MGET pipeline
│   ├── telemetry-kit/                # [Reuse] Prometheus /metrics, /healthz, /readyz
│   └── scylla-kit/                   # [New] Async scylla driver wrapper: frontier scan, shard_leases & shard_progress LWTs
└── services/scheduler-node/
    ├── Cargo.toml
    └── src/
        ├── main.rs                   # CLI/env bootstrap, tonic server, watchdog, graceful SIGTERM
        ├── shard_table.rs            # Active ShardTable, monotonic lease watchdog, graceful drain
        ├── wheel/
        │   ├── mod.rs                # 4-Tier HTW + Wheel 0 (10ms) + active_wheel_jobs dedup
        │   ├── entry.rs              # 64-byte CompactTaskEntry + slab arena
        │   └── cascade_pool.rs       # AtomicPtr detach + Vyukov MPMC ring + 3-phase backoff
        ├── feeders/
        │   ├── grpc_stage.rs         # Hosted tonic StageTaskBatch() + STALE_FENCING_TOKEN guard
        │   └── loader.rs             # 1m Sliding Frontier, LIMIT 5000 paging, Band 3 isolation, Rehydration
        ├── dispatch/
        │   ├── dispatcher.rs         # Async Kafka emitter + recurring baton pass + WFQ shaper
        │   └── watermark.rs          # 500ms ScyllaDB Paxos LWT checkpoint loop
        └── coordinator_client.rs     # Bidirectional heartbeat stream + assignment/handoff handlers
```

---

## 7. Telemetry, Deployment & Automated Verification

### 7.1. Key Prometheus Metrics (`/metrics` on `:9093`)
* `scheduler_dispatch_drift_ms{az, tier, band}` (Histogram: alerts if Tier 0 $P99 > 20\text{ms}$ or Tier 1 $P99 > 200\text{ms}$)
* `scheduler_wheel_active_tasks{wheel="0|1|2|3|4"}` & `scheduler_cascade_detach_ns` (Histogram)
* `scheduler_loader_frontier_lag_ms{shard}` & `scheduler_rehydration_duration_ms` (Target `< 2,000ms`)
* `scheduler_stale_fencing_rejections_total` & `scheduler_watchdog_self_revocations_total`
* `scheduler_lwt_watermark_conflicts_total`

### 7.2. Kubernetes Deployment (`deploy/k8s/services/scheduler-node/`)
* **Stateless `Deployment` (`replicas: 3` in `local-kind`, `1,000+` in `gke-prod`)** with strict 3-AZ `topologySpreadConstraints` (`maxSkew: 1` on `topology.kubernetes.io/zone`), Guaranteed QoS (`requests == limits`), `terminationGracePeriodSeconds: 15`, and HPA (`minReplicas: 3`, CPU `65%`, `300s` scale-down stabilization).
* Local 3-AZ `kind` infra adds a 3-node ScyllaDB `StatefulSet` (or single-node ScyllaDB dev mode in `local-kind` with 3-AZ StatefulSet in `gke-prod`) + `cql-schema-init` Job creating `scheduled_jobs`, `job_lookup`, `shard_leases`, and `shard_progress`.

### 7.3. Automated Testing Pyramid
1. **Unit Tests (`cargo test -p scheduler-node`)**: `Wheel 0` 10ms precision, `Wheel 2 → Wheel 1` 100K-task cascade under `< 50ns` tick detach, `insert_if_absent` dedup, Band 3 `ACTIVE_PUSH` skip in `STEADY_STATE` vs. reload in `RECOVERY`, `1,500ms` watchdog self-revocation, and `STALE_FENCING_TOKEN` gRPC rejection.
2. **Integration & Chaos Tests (`local-kind`)**: Crash Node A (`SIGKILL`) mid-second → verify Node B rehydrates from `shard_progress`, filters completed/active jobs via `scheduler-idemp-redis`, dispatches overdue tasks immediately, and rejects Node A's stale LWT watermark write (`IF lease_fencing_token <= τ`).

---

## 8. Pre-Implementation Sign-Off

1. **Language & Runtime**: Rust (`tokio` + `tonic` + `scylla` + `rdkafka`), reusing `common-types`, `kafka-kit`, `redis-kit`, and `telemetry-kit` inside the existing Cargo monorepo. **Confirmed?**
2. **Wheel Core**: Lean production profile (`Wheel 0` 10ms for Tier 0 + `Wheel 1` 1s + `Wheel 2` 1m, with dormant `Wheel 3/4` hooks for horizon expansion). **Confirmed?**
3. **Local `kind` ScyllaDB**: Add ScyllaDB + `cql-schema-init` Job to `deploy/k8s/infra/base.yaml` so `scheduler-node` and `scheduler-coordinator` run full end-to-end tests locally. **Confirmed?**
