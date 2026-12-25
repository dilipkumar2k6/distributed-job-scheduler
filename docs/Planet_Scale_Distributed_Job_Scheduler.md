# Planet-Scale Distributed Job Scheduler (Async Tier)

## Table of Contents

- [1. Goal & Architectural Mission](#1-goal)
- [2. Scale Targets & Workload Volume](#2-scale-targets--workload-volume)
- [3. Service Level Objectives (SLOs) & Latency Budgets](#3-service-level-objectives-slos--latency-budgets)
- [4. End-to-End System Architecture](#4-end-to-end-system-architecture)
  - [4.1 Architectural Pipeline Walkthrough](#41-architectural-pipeline-walkthrough)
  - [4.2 End-to-End 4-Band Job Execution Sequence Flows](#42-end-to-end-4-band-job-execution-sequence-flows)
- [5. Recurring & Cron Job Lifecycle Engine](#5-recurring--cron-job-lifecycle-engine)
  - [5.1 Decoupled Single-Occurrence Forward Projection Pattern](#51-decoupled-single-occurrence-forward-projection-pattern)
  - [5.2 Inside the Recurring Projection Consumer: Algorithm & Worked Example](#52-inside-the-recurring-projection-consumer-algorithm--worked-example)
  - [5.3 Autonomous Re-queuing Loop (Dispatch-Phase Projection)](#53-autonomous-re-queuing-loop-dispatch-phase-projection)
  - [5.4 Timezone & Daylight Saving Time (DST) Transition Engine](#54-timezone--daylight-saving-time-dst-transition-engine)
  - [5.5 Downtime Recovery, Catch-Up & Backfill Policies](#55-downtime-recovery-catch-up--backfill-policies)
  - [5.6 Execution Concurrency Policies](#56-execution-concurrency-policies)
  - [5.7 Self-Healing Reconciliation Daemon (Availability & Crash Recovery)](#57-self-healing-reconciliation-daemon-availability--crash-recovery)
- [6. Unified 4-Band Tiered Ingress & Execution Architecture](#6-unified-4-band-tiered-ingress--execution-architecture)
  - [6.1 Fast-Path & Ephemeral Protocols: Complete ScyllaDB Bypass (Bands 1 & 2)](#61-fast-path--ephemeral-protocols-complete-scylladb-bypass-bands-1--2)
  - [6.2 Read-After-Write (RAW) Consistency Barrier & Dual-Redis Ingress](#62-read-after-write-raw-consistency-barrier--dual-redis-ingress)
  - [6.3 High-Throughput Buffered Ingestion at 100B Scale (Bands 3 & 4)](#63-high-throughput-buffered-ingestion-at-100b-scale-bands-3--4)
- [7. The In-Memory Scheduling Core: Lean 2-Tier Hierarchical Timing Wheel](#7-the-in-memory-scheduling-core-lean-2-tier-hierarchical-timing-wheel)
  - [7.1 Multi-Tier Cascade Mechanics](#71-multi-tier-cascade-mechanics)
  - [7.2 Architectural Trade-Off: 2-Tier Lean Core vs. 4-Tier Generalized Core](#72-architectural-trade-off-2-tier-lean-core-vs-4-tier-generalized-core)
  - [7.3 Operation Lifecycle](#73-operation-lifecycle)
  - [7.4 Background Cascade Worker Pool Architecture](#74-background-cascade-worker-pool-architecture)
  - [7.5 ScyllaDB-to-Timing-Wheel Loader Engine (Steady-State Staging)](#75-scylladb-to-timing-wheel-loader-engine-steady-state-staging)
  - [7.6 Crash-Recovery Rehydration Protocol (Node Failover & Duplicate Prevention)](#76-crash-recovery-rehydration-protocol-node-failover--duplicate-prevention)
- [8. The Scheduler Coordinator: Dynamic Compute Partition Orchestration](#8-the-scheduler-coordinator-dynamic-compute-partition-orchestration)
  - [8.1 What is a "Shard"? (Storage Shards vs. Compute Shards)](#81-what-is-a-shard-storage-shards-vs-compute-shards)
  - [8.2 Scheduler Coordinator Operational Lifecycle (Sequence Protocol Flow)](#82-scheduler-coordinator-operational-lifecycle-sequence-protocol-flow)
  - [8.3 The Scheduler Coordinator Control Plane: Assignment & Split-Brain Defense](#83-the-scheduler-coordinator-control-plane-assignment--split-brain-defense)
  - [8.4 Comprehensive Fencing Token Architecture: Multi-Tier Use Cases & Invariants](#84-comprehensive-fencing-token-architecture-multi-tier-use-cases--invariants)
  - [8.5 Graceful Shard Draining during Planned Maintenance](#85-graceful-shard-draining-during-planned-maintenance)
  - [8.6 Decentralized Zonal Coordinator Hierarchy for Planet Scale](#86-decentralized-zonal-coordinator-hierarchy-for-planet-scale)
  - [8.7 Build vs. Buy Architectural Analysis: Custom Scheduler Coordinator vs. Off-the-Shelf Solutions](#87-build-vs-buy-architectural-analysis-custom-scheduler-coordinator-vs-off-the-shelf-solutions)
  - [8.8 Shard-Aware Smart Load Balancer: Single Source of Truth Routing Architecture](#88-shard-aware-smart-load-balancer-single-source-of-truth-routing-architecture)
- [9. Dispatch Fabric & Worker Execution Tier](#9-dispatch-fabric--worker-execution-tier)
  - [9.1 Architectural Philosophy: Universal Generic Workers vs. Specialized Worker Pools](#91-architectural-philosophy-universal-generic-workers-vs-specialized-worker-pools)
  - [9.2 Hybrid Push-to-Queue Architecture](#92-hybrid-push-to-queue-architecture)
  - [9.3 Self-Describing Task Execution Envelope & Payload Architecture](#93-self-describing-task-execution-envelope--payload-architecture)
  - [9.4 Pluggable Execution Adapters & Invocation Protocol](#94-pluggable-execution-adapters--invocation-protocol)
  - [9.5 Multi-Tenant Worker Isolation & Noisy Neighbor Defense](#95-multi-tenant-worker-isolation--noisy-neighbor-defense)
  - [9.6 The Distributed Worker Lease & Heartbeat Protocol](#96-the-distributed-worker-lease--heartbeat-protocol)
  - [9.7 Handling Crashes, Zombies, and Poison Pills](#97-handling-crashes-zombies-and-poison-pills)
- [10. Execution Semantics & The End-to-End Idempotency Protocol](#10-execution-semantics--the-end-to-end-idempotency-protocol)
  - [10.1 The Fallacy of Distributed "Exactly-Once" Delivery](#101-the-fallacy-of-distributed-exactly-once-delivery)
  - [10.2 The Distributed Idempotency Barrier](#102-the-distributed-idempotency-barrier)
- [11. The 4-Phase Distributed Job Cancellation Protocol](#11-the-4-phase-distributed-job-cancellation-protocol)
  - [11.1 Cancellation Routing & Lifecycle Decision Tree](#111-cancellation-routing--lifecycle-decision-tree)
  - [11.2 Zero Ghost Dispatches Guarantee](#112-zero-ghost-dispatches-guarantee)
- [12. Multi-Availability Zone Architecture, Global Topology & Planet-Scale Time Synchronization](#12-multi-availability-zone-architecture-global-topology--planet-scale-time-synchronization)
  - [12.1 The Multi-Availability Zone Design: Fault Domain Isolation within a Region](#121-the-multi-availability-zone-design-fault-domain-isolation-within-a-region)
  - [12.2 Availability Zone Outage & Automated Self-Healing Protocol](#122-availability-zone-outage--automated-self-healing-protocol)
  - [12.3 Global Multi-Region Federation & Disaster Recovery](#123-global-multi-region-federation--disaster-recovery)
  - [12.4 The Physics of Time at Planet Scale: Clock Skew Mitigation](#124-the-physics-of-time-at-planet-scale-clock-skew-mitigation)
  - [12.5 Global Edge Routing Deep Dive: Geo-DNS vs. Anycast & Regional External NLB](#125-global-edge-routing-deep-dive-geo-dns-vs-anycast--regional-external-nlb)
- [13. Multi-Tenant Isolation, Fair Scheduling & Flow Control](#13-multi-tenant-isolation-fair-scheduling--flow-control)
  - [13.1 Multi-Tier Priority Classification](#131-multi-tier-priority-classification)
  - [13.2 Dominant Resource Fairness (DRF) & Weighted Fair Queuing (WFQ)](#132-dominant-resource-fairness-drf--weighted-fair-queuing-wfq)
- [14. Core API Specification (gRPC Ingress) & Multi-Zone Storage Read-Path Implementation](#14-core-api-specification-grpc-ingress--multi-zone-storage-read-path-implementation)
  - [14.1 BatchSubmitJobs (Vectorized Submission)](#141-batchsubmitjobs-vectorized-submission)
  - [14.2 GetJobStatus (Query Job State Across All Stages)](#142-getjobstatus-query-job-state-across-all-stages)
  - [14.3 CancelJob (Revoke Scheduled Job)](#143-canceljob-revoke-scheduled-job)
  - [14.4 SubmitRecurringJob (Cron & Recurring Schedule API)](#144-submitrecurringjob-cron--recurring-schedule-api)
  - [14.5 Per-Service & Per-Stage Storage Read/Write Matrix (Streamlined for APIs & Dashboard)](#145-per-service--per-stage-storage-readwrite-matrix-streamlined-for-apis--dashboard)
- [15. Operational Control Plane & Job Management Dashboard](#15-operational-control-plane--job-management-dashboard)
  - [15.1 Core Operator & Tenant Management Capabilities](#151-core-operator--tenant-management-capabilities)
  - [15.2 Unified Lifecycle Event Bus (`jobs.events.lifecycle`) & Dashboard Data Access Topology](#152-unified-lifecycle-event-bus-jobseventslifecycle--dashboard-data-access-topology)
  - [15.3 Security, Multi-Tenant RBAC & Audit Logging](#153-security-multi-tenant-rbac--audit-logging)
- [16. Failure Modes & Automated Recovery (FMEA Matrix)](#16-failure-modes--automated-recovery-fmea-matrix)
- [17. Observability, SLIs/SLOs & Multi-Zone Operational Runbooks](#17-observability-slisslos--multi-zone-operational-runbooks)
  - [17.1 Multi-Zone Observability Architecture (Per-Zone Collectors & Sovereign Aggregation)](#171-multi-zone-observability-architecture-per-zone-collectors--sovereign-aggregation)
  - [17.2 Zone-Aware Service Level Indicators (SLIs) & Error-Budget SLOs](#172-zone-aware-service-level-indicators-slis--error-budget-slos)
  - [17.3 Multi-Zone Distributed Tracing with OpenTelemetry](#173-multi-zone-distributed-tracing-with-opentelemetry)
  - [17.4 Multi-Zone Operational Runbooks (Incident Playbooks)](#174-multi-zone-operational-runbooks-incident-playbooks)
- [18. Comprehensive Architectural Trade-Offs & Alternative Deep Dives](#18-comprehensive-architectural-trade-offs--alternative-deep-dives)
  - [18.1 Why Kafka Alone Fails for 100B Delayed Scheduling](#181-why-kafka-alone-fails-for-100b-delayed-scheduling)
  - [18.2 Pure Cloud Spanner vs. Tiered Hybrid Architecture](#182-pure-cloud-spanner-vs-tiered-hybrid-architecture)
  - [18.3 Ingress & Storage Engine Selection (Why Kafka + ScyllaDB)](#183-ingress--storage-engine-selection-why-kafka--scylladb)
  - [18.4 In-Memory Scheduling: Hierarchical Timing Wheels vs. Min-Heap](#184-in-memory-scheduling-hierarchical-timing-wheels-vs-min-heap)
- [19. Summary & Architectural Validation](#19-summary--architectural-validation)

## 1. Goal

Modern hyperscale platforms depend on an asynchronous execution backbone—commonly called the **Async Tier**—to process massive volumes of delayed, recurring, and event-driven workloads (10+ billion jobs per day, peaking at 1.5 million job submissions per second across thousands of microservices and system pipelines).

These asynchronous jobs originate from both user actions and automated system processes:
* **User-Triggered Workloads**: Transactional email dispatches, delayed push notifications, and payment settlement confirmations.
* **System-Triggered Workloads**: Periodic fraud detection scoring, video transcoding pipelines, recurring database cleanups, and batch data aggregations.

---

---

## 2. Scale Targets & Workload Volume
* **Daily Ingress Volume**: 10 Billion tasks submitted / 24 hours.
* **Average Ingress QPS**: $\approx 115,740\text{ tasks/sec}$.
* **Peak Ingress QPS (10x burst / flash events)**: 1,500,000 tasks/sec.
* **Peak Dispatch Throughput**: 1,200,000 tasks/sec.
* **Active Pending Tasks (State Store)**: 100 Billion tasks scheduled across a 30-day lookahead horizon.
* **Registered Tenants**: 15,000+ internal engineering services across **3 priority tiers** (**Tier 0**: Mission-Critical Real-Time, $P99 < 20\text{ms}$; **Tier 1**: Standard Async, $P99 < 200\text{ms}$; **Tier 2**: Bulk Batch / Best Effort, $P99 < 5\text{s}$—orthogonal to lead-time Bands 1–4; see [Section 13.1](#131-multi-tier-priority-classification)).

---

## 3. Service Level Objectives (SLOs) & Latency Budgets
* **Durability SLO**: $99.9999999\%$ (9 nines). Once an API returns `HTTP 202 Accepted` / `gRPC OK`, the task must never be dropped.
* **Availability SLO**: $99.999\%$ (5 nines) global API availability ($\le 5.26\text{ minutes}$ downtime/year).
* **Scheduling Precision by Priority Tier (Drift from Scheduled Time $T_{\text{sched}}$ to Dispatch)**:

| Priority Tier | Target Drift SLO | How the Design Enforces This SLO (Related Sections) |
| :--- | :--- | :--- |
| **Priority Tier 0** *(Mission-Critical Real-Time)* | **$P50 < 5\text{ms}$, $P99 < 20\text{ms}$** | **Band 1 Fast-Path** bypasses DB & wheel ($2\text{--}8\text{ms}$ $P50$, [Section 6.1](#61-fast-path--ephemeral-protocols-complete-scylladb-bypass-bands-1--2)); **10ms Sub-Second `Wheel 0` Ring** eliminates 1-second quantization drift for delayed Tier-0 jobs ([Section 7.1](#71-multi-tier-cascade-mechanics)); **Async Cascade Pool + $T-5\text{s}$ Pre-Roll** prevents tick stalls ([Section 7.4](#74-background-cascade-worker-pool-architecture)); dedicated `jobs.dispatch.tier0` topic & **Tier-0 Dedicated Worker Fleet** ([Sections 9.2 & 10.5](#92-hybrid-push-to-queue-architecture)); **HLC / Chrony $\epsilon \le 1\text{ms}$** clock sync ([Section 12.4](#124-the-physics-of-time-at-planet-scale-clock-skew-mitigation)); preemption over Tier 2 ([Section 13.1](#131-multi-tier-priority-classification)). |
| **Priority Tier 1** *(Standard Async)* | **$P50 < 25\text{ms}$, $P99 < 200\text{ms}$** | **100ms sub-second / 1s Wheel 1** dispatch with priority-ordered bucket flush ([Section 7.1](#71-multi-tier-cascade-mechanics)), isolated `jobs.dispatch.tier1` topic ([Section 9.2](#92-hybrid-push-to-queue-architecture)), and **WFQ / DRF fair-share queuing** ([Section 13.2](#132-dominant-resource-fairness-drf--weighted-fair-queuing-wfq)). |
| **Priority Tier 2** *(Bulk Batch / Best Effort)* | **$P99 < 5.0\text{s}$** | **1s Wheel 1** cadence, isolated `jobs.dispatch.tier2` topic, shed-first cascade pre-fetching under burst load ([Section 7.4](#74-background-cascade-worker-pool-architecture)), and elastic Kafka buffering + token-bucket throttling ([Section 13.2](#132-dominant-resource-fairness-drf--weighted-fair-queuing-wfq)). |

---

## 4. End-to-End System Architecture

The following diagram illustrates the complete end-to-end architecture across the Ingress Gateway, Kafka Ingress Buffer, Ingestion Consumer Fleet, Sharded Storage, Stateful Shard Management, Hierarchical Timing Wheels, Streaming Dispatch Fabric, and Worker Execution Tier.

![Planet-Scale Distributed Job Scheduler Architecture](assets/distributed_job_scheduler_architecture.png)

### 4.1. Architectural Pipeline Walkthrough
As a job moves through the pipeline below, it transitions deterministically across canonical lifecycle state enums: `SUBMITTED` $\to$ `SCHEDULED` $\to$ `LOADING` $\to$ `IN_WHEEL` $\to$ `DISPATCHED` $\to$ `CLAIMED` $\to$ `EXECUTING` $\to$ `COMPLETED` / `FAILED` (with exceptional paths `RETRYING`, `DEAD_LETTERED`, and `CANCELLED`):

1. **Ingress & Admission Control (`→ SUBMITTED`)**: Client microservices submit tasks via the **`BatchSubmitJobs()`** gRPC API through an Envoy API Gateway cluster. The gateway enforces authentication, tenant validation, sliding-window rate limiting via `envoy-rls-redis`, and records lightweight in-flight metadata (`job:raw:{tenant_id}:{job_id}`, status **`SUBMITTED`**, 10s TTL) to the **Edge RAW cache (`scheduler-edge-redis`) for all 4 bands**—providing instant Read-After-Write visibility during Kafka in-flight transit for Bands 1–2 (which bypass ScyllaDB) and during the $50\text{--}500\text{ms}$ async ingestion lag before ScyllaDB commit for Bands 3–4.
2. **Unified 4-Band Ingress Routing (`SUBMITTED → DISPATCHED / IN_WHEEL / SCHEDULED`)**: Ingress traffic bifurcates cleanly based on execution lead-time ($\Delta t = T_{\text{sched}} - \text{Now}()$):
   * **Band 1 — Immediate Fast-Path ($\Delta t \le 1\text{s}$, `SUBMITTED → DISPATCHED`)**: Captures immediate and sub-second tasks (absorbs ~70%–85% of hyperscale traffic). Because Kafka produce + consumer poll + worker handover alone spans $10\text{--}100\text{ms}$ under load and Wheel 1 operates at 1-second resolution, targeting $\le 1\text{s}$ ensures sub-second jobs bypass ScyllaDB and Timing Wheels completely, routing 1-hop straight into `jobs.dispatch.<tier>`.
   * **Band 2 — Short Ephemeral Delay ($1\text{s} < \Delta t \le 10\text{s}$, `SUBMITTED → IN_WHEEL`)**: Bypasses ScyllaDB to eliminate short-lived LSM tombstones while honoring exact second-level timer delays. Envoy API Gateways produce to replicated Kafka (`jobs.staging.ephemeral`, $R=3, \text{acks=all}$); lightweight stateless **Ephemeral Consumers** pull from Kafka and push tasks via the **Shard-Aware Smart Load Balancer (Envoy xDS)** into the owning Scheduler Node's **Hosted gRPC Service (`StageTaskBatch`)**—keeping timing wheel and Kafka consumer state completely decoupled.
   * **Band 3 — Active Horizon Near-Term ($10\text{s} < \Delta t \le 30\text{m}$, `SUBMITTED → SCHEDULED → IN_WHEEL`)**: Enters the Kafka Ingress Buffer (`jobs.ingress.buffered`), where Ingestion Consumers perform a **Dual-Write**: (A) commit the **`SCHEDULED`** row to ScyllaDB (`LOCAL_QUORUM` WAL strictly for crash-recovery durability—steady-state Band 3 is **never** read from ScyllaDB), **AND** (B) invoke the **exact same Hosted gRPC `StageTaskBatch()` service** on the owning Unified Scheduler Node pod via the **Shard-Aware Smart Load Balancer (Envoy xDS)** for immediate $O(1)$ Timing Wheel injection (**`IN_WHEEL`**).
   * **Band 4 — Cold Historical Frontier ($\Delta t > 30\text{m}$ to months/years, `SUBMITTED → SCHEDULED`)**: Enters the Kafka Ingress Buffer (`jobs.ingress.buffered`), where Ingestion Consumers bulk-write the row **solely to ScyllaDB TWCS SSTables on NVMe** (`job_status = 'SCHEDULED'`, stamped `ingest_mode = 'COLD_SCAN'`). Unlike Band 3, it consumes **zero scheduler RAM** and triggers **zero scheduler RPCs** until $T_{\text{sched}} - 30\text{m}$ arrives, when the Scheduler Node pod's **In-Process Loader Engine** smoothly pulls it off disk (`SCHEDULED → LOADING → IN_WHEEL`) via the 1-Minute Sliding Frontier (guaranteeing Band 3 exclusion via disjoint $+30\text{m}$ frontier timestamps, `ingest_mode` filtering, and $O(1)$ in-memory wheel deduplication; see [Section 7.3](#753-guaranteeing-band-3-isolation-preventing-redundant-loader-pulls)).
   * **Clarification — `SUBMITTED` vs. `SCHEDULED` vs. `IN_WHEEL` vs. `DISPATCHED` Across All 4 Bands**:
     * **`SUBMITTED`** = Accepted by Envoy Gateway + recorded in `scheduler-edge-redis` (`10s` RAW cache). **Every band starts here.**
     * **`SCHEDULED`** = Durably persisted in **ScyllaDB (`scheduled_jobs`)** waiting on disk (**Bands 3 & 4 only**; Bands 1 & 2 bypass ScyllaDB).
     * **`LOADING`** = Transient in-memory fetch phase (**Band 4 & crash-recovery only**, never written to ScyllaDB/Redis) while the Scheduler Node's **In-Process Loader Engine** pulls a due `[T+30m, T+31m)` batch off ScyllaDB NVMe and runs the Redis pre-filter before wheel insertion.
     * **`IN_WHEEL`** = Staged in a **Scheduler Node's in-memory Hierarchical Timing Wheel**, actively ticking down to $T_{\text{sched}}$ (**Bands 2, 3 & 4**; Band 1 bypasses the wheel).
     * **`DISPATCHED`** = Published to Kafka **`jobs.dispatch.<tier>`** and ready for a Worker pod to claim (`CLAIMED → EXECUTING`). **Every band converges here.**

     | Band | Lead Time ($\Delta t$) | Exact State Progression (Pre-Execution → Worker) | States Skipped & Why |
     | :--- | :--- | :--- | :--- |
     | **Band 1 (Immediate)** | $\Delta t \le 1\text{s}$ | **`SUBMITTED`** $\to$ **`DISPATCHED`** $\to$ `CLAIMED` $\to$ `EXECUTING` | Skips **`SCHEDULED`** & **`IN_WHEEL`** (due now; 1-hop straight to Kafka `jobs.dispatch.<tier>`). |
     | **Band 2 (Ephemeral)** | $1\text{s} < \Delta t \le 10\text{s}$ | **`SUBMITTED`** $\to$ **`IN_WHEEL`** $\to$ **`DISPATCHED`** $\to$ `CLAIMED` $\to$ `EXECUTING` | Skips **`SCHEDULED`** (bypasses ScyllaDB to avoid 10s LSM tombstones; backed by `jobs.staging.ephemeral`). |
     | **Band 3 (Active Push)** | $10\text{s} < \Delta t \le 30\text{m}$ | **`SUBMITTED`** $\to$ **`SCHEDULED`** $\to$ **`IN_WHEEL`** $\to$ **`DISPATCHED`** $\to$ `CLAIMED` $\to$ `EXECUTING` | Skips **`LOADING`** (dual-writes ScyllaDB WAL + pushes directly into HTW RAM via gRPC). |
     | **Band 4 (Cold Frontier)** | $\Delta t > 30\text{m}$ | **`SUBMITTED`** $\to$ **`SCHEDULED`** $\to$ **`LOADING`** $\to$ **`IN_WHEEL`** $\to$ **`DISPATCHED`** $\to$ `CLAIMED` $\to$ `EXECUTING` | **None** (stays cold on ScyllaDB NVMe until $T_{\text{sched}} - 30\text{m}$, then Loader pulls into HTW RAM). |

   * **Do Redis, Kafka, and ScyllaDB All Hold the Same State? — No (Single-Owner Per Phase)**:
     We **never** fan out state updates across old stores (which would cause 1.2M writes/sec of write amplification and LSM tombstones in ScyllaDB). Each store owns **only its own phase**, and `GetJobStatus()` resolves the live state via a deterministic precedence waterfall ([Section 14.2](#142-getjobstatus-query-job-state-across-all-stages)): `scheduler-idemp-redis` (`CANCELLED` / `COMPLETED` / `FAILED` / `EXECUTING`) **>** `scheduler-edge-redis` (`SUBMITTED`) **>** `ScyllaDB` (`SCHEDULED`) **>** `ClickHouse` (historical).

     | Store / Runtime | Exact States Stored Here | Who Writes It | Updated Later? |
     | :--- | :--- | :--- | :--- |
     | **`scheduler-edge-redis`** (`job:raw:`, `10s` TTL) | **`SUBMITTED`** (all 4 bands; cancellations for all bands go to `scheduler-idemp-redis`) | **Envoy API Gateway** at ingress | **No** — expires automatically in `10s`. |
     | **ScyllaDB** (`scheduled_jobs`) | **`SCHEDULED`** (or `CANCELLED`) — **Bands 3 & 4 only** | **Ingestion Consumers** (and Cancel API) | **Never updated by Workers** — stays `SCHEDULED` until Time Window Compaction Strategy (TWCS) Time-To-Live (TTL) drops the partition. |
     | **Scheduler Node RAM (Loader + HTW)** | **`LOADING`** (transient Band 4/recovery scan, never persisted) $\to$ **`IN_WHEEL`** (Bands 2, 3 & 4) | **Hosted gRPC `StageTaskBatch`** (Bands 2–3) / **In-Process Loader** (Band 4) | Evicted from RAM the moment the timer fires. |
     | **Kafka `jobs.dispatch.<tier>`** | **`DISPATCHED`** (transient queue, not a query DB) | **Envoy Gateway** (Band 1) / **Scheduler Node HTW** (Bands 2–4) | Consumed by Worker pods; offset committed after completion. |
     | **`scheduler-idemp-redis`** | **`CLAIMED`/`EXECUTING`** (`lease:`, 5s), **`CANCELLED`** (`cancelled:`, all 4 bands incl. Band 1, 24h), **`COMPLETED`/`FAILED`/`DEAD_LETTERED`** (`job:term:`, 24h–7d) | **Worker Pods** (and Cancel API for `cancelled:`) | **Yes** — authoritative live & terminal state (overrides older stores in `GetJobStatus`). |
     | **Kafka `jobs.events.lifecycle` → ClickHouse** | **Full transition history** (all states) | **Async emitters** (Envoy, Scheduler, Workers) | Append-only audit log for dashboards & `GetJobStatus` after Redis TTL (`> 7d`). |

   * **Concrete Band 1 Example (`SUBMITTED → DISPATCHED` — Durability-First Order Inside `BatchSubmitJobs` Ingress Service)**:
     *(Why we never ACK after Redis alone: `scheduler-edge-redis` is a volatile `10s` cache, not a durable WAL. Kafka and Redis do not need a slow 2PC transaction because Kafka `acks=all` is the sole durable commit point, executed **before** returning `gRPC OK / HTTP 202`.)*
     1. **Step 1 — Optional S3 Claim-Check (`> 2 KB` only) + Durable Kafka Commit (`→ DISPATCHED`)**: Client calls `BatchSubmitJobs` ($\Delta t \le 1\text{s}$). After Envoy Gateway validates auth/quotas, if the payload exceeds `2 KB` (~8% of jobs; [Section 9.3.4](#934-the-claim-check-pattern-for-payloads-at-planet-scale)), the stateless **`BatchSubmitJobs` Ingress Service** first writes the content-addressed payload blob to **regional S3/GCS** and puts only its `claim_check_uri` in the envelope (`≤ 2 KB` payloads stay inline with zero S3 I/O). It then **synchronously produces** the envelope directly to Kafka **`jobs.dispatch.<tier>`** (`acks=all, R=3, min.insync.replicas=2`). If the service crashes before Kafka `acks=all`, the client gets an error/timeout and safely retries with the same `idempotency_key` (**zero silent job loss**; any unreferenced S3 blob expires via lifecycle TTL).
     2. **Step 2 — Best-Effort Edge RAW Cache (`SUBMITTED`) + Client ACK (`gRPC OK / HTTP 202`)**: **Only after** Kafka `acks=all` succeeds, `BatchSubmitJobs` writes `job:raw:{tenant}:{job_id} = SUBMITTED` (`10s` TTL) to **`scheduler-edge-redis`** (best-effort Read-After-Write visibility; if Redis or the pod fails here, the job is already durably committed in Kafka and still executes), emits async `DISPATCHED` to **`jobs.events.lifecycle`** (→ ClickHouse & cold S3/Parquet 90–365d archive off the hot path), and **then** returns `gRPC OK / HTTP 202` to the client. Within `2–8ms`, a Worker pod pulls from Kafka and writes `lease:{job_id}` (`CLAIMED`/`EXECUTING`) and then `job:term:` (`COMPLETED`) to **`scheduler-idemp-redis`**, which immediately takes precedence in `GetJobStatus()`.
3. **Ingestion & Ephemeral Consumer Fleets + Shard-Aware Smart Load Balancer (xDS)**:
   * **Ingestion Consumer Fleet (Bands 3 & 4)**: Lightweight, stateless Rust consumer pods pull batches of 1,000–2,000 buffered tasks from `jobs.ingress.buffered`, group them by composite partition keys, and execute pipelined bulk writes into ScyllaDB (`> 75%` coordinator CPU reduction). For **Band 3**, consumers simultaneously invoke `StageTaskBatch()` through the **Shard-Aware Smart Load Balancer**.
   * **Ephemeral Consumer Fleet (Band 2)**: Stateless Rust consumers pull short-delay tasks from `jobs.staging.ephemeral` (zero ScyllaDB writes) and invoke the **exact same `StageTaskBatch()` RPC** through the **Shard-Aware Smart Load Balancer**, committing Kafka offsets only after `OK` (and replaying `Now() - 10s` on Scheduler Coordinator failover).
   * **Shard-Aware Smart Load Balancer (Envoy xDS / Slicer Clerk Pattern)**: Standard round-robin L7 load balancers cannot route stateful shard traffic. **Scheduler Coordinator** first computes shard-range assignments and persists the canonical mapping (`shard_range → SchedulerNode_IP, τ`) into its durable **`shard_leases`** store (ScyllaDB/Raft). The Smart Load Balancer bootstraps from that **exact same `shard_leases` store** and receives real-time **xDS delta streams** from Scheduler Coordinator (`< 50ms` convergence)—routing `StageTaskBatch()` by `x-shard-id` in `< 100ns` from local RAM with zero per-request DB lookups while guaranteeing identical shard-range parity with the Loader Engine (see [Section 8.8](#88-shard-aware-smart-load-balancer-single-source-of-truth-routing-architecture)).
4. **Durable Persistence for Bands 3 & 4 (`SCHEDULED` Source of Truth)**: Buffered records reside durably in a distributed, sharded LSM-tree storage cluster (**ScyllaDB on NVMe**) using time-bucketed composite keys and Time Window Compaction Strategy (TWCS) with `W = LOCAL_QUORUM`. (Bands 1 and 2 bypass ScyllaDB completely, relying on Kafka $R=3, \text{acks=all}$ quorum durability and Redis idempotency).
5. **Dynamic Shard Assignment & Failover Across Bands 2, 3 & 4 (Scheduler Coordinator)**: Logical shard ranges (`(tenant_id, virtual_shard_id)`) are assigned exclusively by **Scheduler Coordinator** to physical **Unified Scheduler Node pods** with monotonic fencing tokens $\tau$. Scheduler Coordinator drives **both** the push path (**xDS Shard-Range Routing Map** pushed to the Smart Load Balancer for Bands 2 & 3 `StageTaskBatch()` RPCs) and the pull path (**Loader Engine** ScyllaDB range scans for Band 4). During failover ($\tau \to \tau + 1$), stale RPCs hitting the previous owner fail fast with `STALE_FENCING_TOKEN` and automatically retry against the new owner via the updated Smart LB route, while Band 2 replays its 10s Kafka window and Bands 3 & 4 rehydrate from ScyllaDB WAL + Redis Pre-Filter.
6. **Unified Scheduler Node Pod (`SCHEDULED → LOADING → IN_WHEEL`)**: Scheduler Node pods never run Kafka consumers or leak timing wheel logic outside the pod. Each pod runs **one unified runtime** containing: (a) a single **Hosted gRPC Service (`StageTaskBatch`)** serving **both Band 2 and Band 3** push insertions (validating `fencing_token` + shard ownership once), (b) an **In-Process Loader Engine** polling ScyllaDB's 1-minute sliding frontier `[T+30m, T+31m)` for Band 4 (`LOADING`) and crash-recovery rehydration, and (c) the shared local **Hierarchical Timing Wheel**, with both feeders inserting via `wheel.InsertIfAbsent()` in $< 1\mu\text{s}$ (**`IN_WHEEL`**).
7. **In-Memory Hierarchical Timing Wheel (`IN_WHEEL`)**: Inside the Scheduler Node pod, both internal feeders (Hosted gRPC Service for Bands 2–3 and In-Process Loader Engine for Band 4/recovery) stage **`IN_WHEEL`** tasks via `wheel.InsertIfAbsent()` into a single volatile in-memory timing wheel, executing $O(1)$ timer advance and cascade operations.
8. **Dispatch Fabric (`IN_WHEEL → DISPATCHED`)**: As timing wheels tick, tasks reaching their execution timestamp are wrapped into execution envelopes and published to Kafka dispatch topics (`jobs.dispatch.<tier>`), transitioning to **`DISPATCHED`**.
9. **Worker Execution & Lease Heartbeating (`DISPATCHED → CLAIMED → EXECUTING`)**: Polyglot worker pools pull **`DISPATCHED`** tasks from Kafka, claim an atomic execution lease with monotonic fencing tokens in `scheduler-idemp-redis` (**`CLAIMED`**), and execute business logic (**`EXECUTING`**) while emitting periodic heartbeats.
10. **Idempotency, Finalization & Exceptional Paths (`→ COMPLETED / FAILED / RETRYING / DEAD_LETTERED / CANCELLED`)**: The worker validates the task against the distributed **Redis Idempotency Barrier**, completes processing, and writes the terminal state (**`COMPLETED`** or **`FAILED`**) directly to `scheduler-idemp-redis` (`idemp:` + `job:term:`, 24h–7d retention TTL) while asynchronously emitting the terminal lifecycle event to Kafka **`jobs.events.lifecycle`** ([Section 15.2](#152-unified-lifecycle-event-bus-jobseventslifecycle--dashboard-data-access-topology)). Transient execution errors or expired leases transition **`EXECUTING → RETRYING`** (exponential backoff with full jitter) until `max_retries` exhausts into **`DEAD_LETTERED`** (`jobs.dlq.<tier>`), while mid-flight revocations transition any pre-terminal stage to **`CANCELLED`** via the 4-Phase Cancellation Protocol ([Section 11](#11-the-4-phase-distributed-job-cancellation-protocol)). Workers **intentionally do not write back to ScyllaDB**, eliminating 1.2M writes/sec of terminal write amplification and LSM tombstones on append-only TWCS SSTables. After the Redis TTL expires (> 7 days) or ScyllaDB drops expired partitions (> 30 days), `GetJobStatus` and the Control Plane Dashboard read historical terminal states directly from **ClickHouse OLAP (`jobs_lifecycle_latest`, `< 30ms`)** and cold **S3/Parquet** archives (90–365d; see [Section 14.2](#142-getjobstatus-query-job-state-across-all-stages)).

### 4.2. End-to-End 4-Band Job Execution Sequence Flows

The following sequential flow diagram traces the exact chronological hop-by-hop execution path of a job across all four scheduling bands—from initial client gRPC submission through ingress routing, persistence/staging, timing-wheel dispatch, worker lease execution, and terminal ClickHouse materialization:

![End-to-End Job Execution Sequence Flows Across All 4 Bands](assets/all_4_bands_end_to_end_sequence_flow.png)

| Band & Lead-Time ($\Delta t$) | Chronological Hop Sequence | ScyllaDB Touch | Timing Wheel Entry |
| :--- | :--- | :--- | :--- |
| **Band 1 — Immediate Fast-Path** ($\Delta t \le 1\text{s}$) | `Client` $\to$ `Envoy (+ Edge Redis job:raw)` $\to$ `Kafka jobs.dispatch.<tier>` (1-Hop Bypass) $\to$ `Workers (+ Redis Lease/Term + ClickHouse)` | **None** (Bypassed) | **None** (Bypassed) |
| **Band 2 — Short Ephemeral** ($1\text{s} < \Delta t \le 10\text{s}$) | `Client` $\to$ `Envoy (+ job:raw)` $\to$ `Kafka jobs.staging.ephemeral` $\to$ `Ephemeral Consumers + Smart LB (xDS)` $\to$ `Scheduler HTW (Wheel 1)` $\to$ `jobs.dispatch.<tier>` $\to$ `Workers` | **None** (Bypassed) | **Push gRPC** (`StageTaskBatch`) |
| **Band 3 — Active Horizon** ($10\text{s} < \Delta t \le 30\text{m}$) | `Client` $\to$ `Envoy (+ job:raw)` $\to$ `Kafka jobs.ingress.buffered` $\to$ `Ingestion Consumers` **Dual-Write**: (a) `ScyllaDB WAL (ACTIVE_PUSH)` **AND** (b) `Smart LB (xDS) → Scheduler HTW` $\to$ `jobs.dispatch.<tier>` $\to$ `Workers` | **Write-Only WAL** (Crash-recovery only) | **Push gRPC** (`StageTaskBatch`) |
| **Band 4 — Cold Historical** ($\Delta t > 30\text{m}$) | `Client` $\to$ `Envoy (+ job:raw)` $\to$ `Kafka jobs.ingress.buffered` $\to$ `Ingestion Consumers` $\to$ `ScyllaDB TWCS (COLD_SCAN, 0 RAM)` $\to$ *Wait until $T_{\text{sched}} - 30\text{m}$* $\to$ `Scheduler Loader (1m Frontier)` $\to$ `HTW` $\to$ `jobs.dispatch.<tier>` $\to$ `Workers` | **Write + 1m Frontier Scan** | **Pull Loader** (`T - 30m`) |

---

## 5. Recurring & Cron Job Lifecycle Engine

A fundamental capability of the Async Tier is scheduling **recurring workloads** (e.g., executing a fraud detection reconciliation job every day at 8:00 PM EST, generating hourly telemetry rollups, or triggering billing sweeps on the 1st of every month). When a user submits a recurring schedule, they submit it **exactly once** via `SubmitRecurringJob()`. The distributed scheduler is responsible for perpetually and autonomously maintaining the execution cadence, handling timezone boundaries, and preventing execution drift without requiring periodic external client invocations.

![Recurring & Cron Job Scheduling Engine Architecture (Decoupled Next-Run Forward Projection)](assets/recurring_job_scheduling_lifecycle_architecture.png)

### 5.1. Decoupled Single-Occurrence Forward Projection Pattern
To eliminate storage amplification and prevent broken execution chains, the scheduler separates the **perpetual schedule specification** from its **ephemeral execution instances** through a single-occurrence forward projection model:

1. **Perpetual Rule Storage (`recurring_job_definitions`)**:
   * The user-defined cron expression, timezone, task payload contract, and recovery policies reside permanently in the dedicated ScyllaDB table `async_tier_global.recurring_job_definitions`. This table represents the canonical, durable source of truth for the recurring rule.

```sql
-- Canonical recurring rule definitions and projection state (ScyllaDB)
CREATE TABLE async_tier_global.recurring_job_definitions (
    tenant_id              text,
    recurring_job_id       uuid,
    cron_expression        text,          -- Standard 5-field cron (e.g., "0 20 * * *")
    timezone               text,          -- Canonical IANA Time Zone (e.g., "America/New_York")
    catchup_policy         text,          -- SKIP, RUN_ONCE, RUN_ALL
    concurrency_policy     text,          -- ALLOW, FORBID, REPLACE
    priority               int,           -- 0 = Critical, 1 = Standard, 2 = Bulk
    status                 text,          -- ACTIVE, PAUSED, TERMINATED
    target_config          text,          -- JSON task execution contract (job_type, payload, timeout, retry_policy)
    last_scheduled_epoch_ms bigint,       -- Monotonic checkpoint of previous scheduled execution
    next_scheduled_epoch_ms bigint,       -- Epoch ms of immediate projected next run (T_next)
    created_at             bigint,
    updated_at             bigint,
    PRIMARY KEY (tenant_id, recurring_job_id)
);
```
2. **Single-Occurrence Forward Projection ($T_{\text{next}}$ via Unified `BatchSubmitJobs()`)**:
   * At any point in time, the system materializes **exactly one execution instance**—the immediate next run ($T_{\text{next}}$)—and submits it through the standard **`BatchSubmitJobs()`** gRPC ingress API.
   * **Seamless 4-Band Alignment**: Delegating materialized occurrences to `BatchSubmitJobs()` guarantees that recurring schedules automatically inherit the exact Unified 4-Band routing rules based on lead time ($\Delta t = T_{\text{next}} - \text{Now}()$):
     * **Every-1s recurring job ($\Delta t \le 1\text{s}$)** $\implies$ **Band 1** (1-hop fast-path straight to `jobs.dispatch.<tier>`, zero ScyllaDB writes, zero HTW).
     * **Every-5s recurring job ($1\text{s} < \Delta t \le 10\text{s}$)** $\implies$ **Band 2** (`jobs.staging.ephemeral` → Smart LB → HTW, zero ScyllaDB writes).
     * **Every-5m recurring job ($10\text{s} < \Delta t \le 30\text{m}$)** $\implies$ **Band 3** (ScyllaDB WAL + Smart LB → HTW).
     * **Daily 8:00 PM recurring job ($\Delta t > 30\text{m}$)** $\implies$ **Band 4** (`scheduled_jobs` TWCS `COLD_SCAN`, $O(1)$ database footprint and zero Scheduler RAM until $T - 30\text{m}$).
3. **Deterministic Idempotency Key Formulation**:
   * Each projected task instance is assigned a deterministic, monotonically unique idempotency key combining the parent recurring rule ID and the planned execution epoch:
     $$\text{idempotency\_key} = \text{recurring\_job\_id} + \text{"#"} + T_{\text{next}}$$
   * This guarantees that even under network retries, coordinator failover, or concurrent projection attempts, `BatchSubmitJobs()` and the Redis/ScyllaDB deduplication barriers ensure each occurrence executes **at most once** *(for the full breakdown of who generates `idempotency_key` across one-off, recurring, and gateway-fallback jobs, see [Section 10.1](#1021-who-generates-idempotency_key--how))*.

#### Concrete Payload Examples: Recurring Definition vs. Projected Single Instance

**1. Perpetual Recurring Job Definition (`SubmitRecurringJob` → `async_tier_global.recurring_job_definitions`)**:
```json
{
  "tenant_id": "fraud-detection-service",
  "recurring_job_id": "rec_01JC90FRD00001",
  "cron_expression": "0 20 * * *",
  "timezone": "America/New_York",
  "catchup_policy": "RUN_ONCE",
  "concurrency_policy": "FORBID",
  "priority": 1,
  "status": "ACTIVE",
  "last_scheduled_epoch_ms": 1794704400000,
  "next_scheduled_epoch_ms": 1794790800000,
  "target_config": {
    "job_type": "DAILY_FRAUD_RECONCILIATION",
    "execution_target": {
      "protocol": "GRPC",
      "service_endpoint": "fraud-recon.internal.svc:8443",
      "method": "fraud.v1.Reconciler/RunDailySweep"
    },
    "payload": {
      "region": "us-east",
      "ledger_window_hours": 24,
      "notify_on_anomaly": true
    },
    "timeout_ms": 120000,
    "retry_policy": {
      "max_retries": 5,
      "initial_backoff_ms": 2000,
      "backoff_multiplier": 2.0
    }
  }
}
```

**2. Materialized Single-Instance Job Payload (Projected for $T_{\text{next}}$ → `async_tier_global.scheduled_jobs`)**:
```json
{
  "tenant_id": "fraud-detection-service",
  "job_id": "job_01JC90INST9921A",
  "parent_recurring_job_id": "rec_01JC90FRD00001",
  "idempotency_key": "rec_01JC90FRD00001#1794790800000",
  "time_bucket": "2026-11-16-01",
  "virtual_shard_id": 42,
  "scheduled_epoch_ms": 1794790800000,
  "priority": 1,
  "job_status": "SCHEDULED",
  "ingest_mode": "COLD_SCAN",
  "retry_count": 0,
  "max_retries": 5,
  "timeout_ms": 120000,
  "execution_target": {
    "protocol": "GRPC",
    "service_endpoint": "fraud-recon.internal.svc:8443",
    "method": "fraud.v1.Reconciler/RunDailySweep"
  },
  "inline_payload": {
    "region": "us-east",
    "ledger_window_hours": 24,
    "notify_on_anomaly": true,
    "occurrence_epoch_ms": 1794790800000
  }
}
```

---

### 5.2. Inside the Recurring Projection Consumer: Algorithm & Worked Example

To eliminate any ambiguity about how a perpetual cron rule turns into concrete, duplicate-free job executions, think of the **Recurring Projection Consumer** (the stateless Kafka consumer fleet subscribed to **`jobs.recurring.project`**) as a **relay baton pass**: instead of pre-populating 365 future rows for a daily schedule, it maintains **exactly one active future instance** ($T_{\text{next}}$) in flight through the standard **`BatchSubmitJobs()`** pipeline at any moment.

> **Two Core Invariants (Single Entry Point + Unified 4-Band Reuse)**:
> 1. **`ProjectNextOccurrence()` has exactly ONE caller**: the **`Recurring Projection Consumer`** fleet consuming from Kafka **`jobs.recurring.project`**. All trigger sources (`SubmitRecurringJob()`, Async Dispatcher, and Reconciler) simply publish a uniform trigger event `(tenant_id, recurring_job_id, trigger_epoch_ms)` to **`jobs.recurring.project`**.
> 2. **Zero Duplicated Band Routing & Cron-Agnostic HTW**: The **Recurring Projection Consumer** never writes directly to `scheduled_jobs` or `SmartLB`—it simply submits the projected occurrence to **`BatchSubmitJobs()`**, which automatically routes Band 1 ($\le 1\text{s}$), Band 2 ($1\text{--}10\text{s}$), Band 3 ($10\text{s}\text{--}30\text{m}$), and Band 4 ($> 30\text{m}$) identically to one-off jobs. Meanwhile, the HTW stays $O(1)$ and 100% cron-agnostic.

In steady-state healthy operation, **`jobs.recurring.project`** receives trigger events from **two uniform producers** *(for crash-recovery re-triggers via the Self-Healing Reconciler Daemon, see [Section 5.7](#57-self-healing-reconciliation-daemon-availability--crash-recovery))*:
1. **Initial Registration Producer (`SubmitRecurringJob`)**: Persists the rule to `recurring_job_definitions` and emits the initial trigger `(tenant_id, recurring_job_id, Now())` to **`jobs.recurring.project`**. The **Recurring Projection Consumer** consumes this event and invokes `ProjectNextOccurrence()` to submit occurrence #1 ($T_1$) via `BatchSubmitJobs()`.
2. **Dispatch-Time Baton-Pass Producers (Bands 2–4 Async Dispatcher + Band 1 `BatchSubmitJobs`)**:
   * **Bands 2–4 ($\Delta t > 1\text{s}$)**: When the Scheduler Node's Async Dispatch Pipeline publishes $T_k$ (`parent_recurring_job_id != null`) to `jobs.dispatch.<tier>`, it emits `(tenant_id, parent_recurring_job_id, T_k)` to **`jobs.recurring.project`**.
   * **Band 1 ($\Delta t \le 1\text{s}$ — Bypasses Unified Scheduler Node & HTW)**: Because Band 1 jobs skip the Scheduler Node completely and route 1-hop straight to `jobs.dispatch.<tier>`, **`BatchSubmitJobs()` itself** directly emits `(tenant_id, parent_recurring_job_id, T_k)` to **`jobs.recurring.project`** alongside the `jobs.dispatch.<tier>` publish (see [Section 14.1](#141-batchsubmitjobs-vectorized-submission)).
   * In both cases, the **Recurring Projection Consumer** consumes the trigger and invokes the exact same `ProjectNextOccurrence()` function to submit $T_{k+1}$ via `BatchSubmitJobs()`.

#### Step-by-Step Consumer Algorithm (Healthy Path)
```text
// Executed exclusively by the Recurring Projection Consumer Fleet (Kafka group: jobs.recurring.project)
function ProjectNextOccurrence(tenant_id, recurring_job_id, trigger_epoch_ms):
    // Step 1: Load authoritative rule from ScyllaDB
    rule = ScyllaDB.Read("recurring_job_definitions", tenant_id, recurring_job_id)
    if rule.status != "ACTIVE":
        return NO_OP   // Paused or Terminated — cleanly halts the relay chain

    // Step 2: Compute next wall-clock timestamp in tenant's IANA timezone (DST-aware)
    T_next = CronEvaluator.NextAfter(
        cron     = rule.cron_expression,
        after_ms = max(trigger_epoch_ms, rule.last_scheduled_epoch_ms),
        tz       = rule.timezone
    )

    // Step 3: Derive deterministic identity (guarantees zero duplicates across retries)
    idemp_key = rule.recurring_job_id + "#" + T_next
    job_id    = DeterministicUUIDv5(idemp_key)

    // Step 4: Delegate to standard BatchSubmitJobs() gRPC API
    //         Automatically routes via Unified 4-Band Ingress based on Δt = T_next - Now():
    //         Band 1 (<=1s) -> jobs.dispatch.<tier> (no ScyllaDB, no HTW)
    //         Band 2 (1-10s) -> jobs.staging.ephemeral -> SmartLB -> HTW (no ScyllaDB)
    //         Band 3 (10s-30m) -> ScyllaDB WAL + SmartLB -> HTW
    //         Band 4 (>30m) -> ScyllaDB TWCS COLD_SCAN (0 RAM until T - 30m)
    IngressClient.BatchSubmitJobs([{
        tenant_id, job_id, parent_recurring_job_id: recurring_job_id,
        idempotency_key: idemp_key, scheduled_epoch_ms: T_next,
        priority: rule.priority, target_config: rule.target_config
    }])

    // Step 5: Atomically advance rule checkpoint via Paxos LWT (CAS monotonic guard)
    ScyllaDB.ExecuteLWT("""
        UPDATE recurring_job_definitions
        SET last_scheduled_epoch_ms = :trigger_epoch_ms,
            next_scheduled_epoch_ms = :T_next,
            updated_at = Now()
        WHERE tenant_id = :tenant_id AND recurring_job_id = :recurring_job_id
        IF next_scheduled_epoch_ms <= :trigger_epoch_ms
    """)
```

#### Worked End-to-End Example (Daily 8:00 PM EST Fraud Reconciliation — Healthy Path)
Tracing `rec_01JC90FRD00001` (`cron = "0 20 * * *"`, `timezone = "America/New_York"`) across normal steady-state execution *(a high-frequency 1s or 5s recurring rule executes the exact same steps, with Step 4 automatically routing to Band 1 or Band 2 instead of Band 4)*:

| Timeline Event | Component & Trigger | What Happens | System State After Step |
| :--- | :--- | :--- | :--- |
| **Nov 15, 10:00 AM EST** *(Registration)* | `SubmitRecurringJob()` → `jobs.recurring.project` → Recurring Projection Consumer → `BatchSubmitJobs()` | API persists rule and publishes `(fraud-detection-service, rec_01JC90FRD00001, Now())` to `jobs.recurring.project`. Consumer computes $T_1 = \text{Nov 15, 8:00 PM EST}$ (`1794790800000`), derives `idemp_key = rec_01JC90FRD00001#1794790800000`, calls **`BatchSubmitJobs()`** ($\Delta t = 10\text{h} \implies$ **Band 4** `COLD_SCAN`), and advances `next_scheduled_epoch_ms = T_1` via LWT. | `scheduled_jobs` holds **1 row** ($T_1$). **0 Scheduler RAM** used. |
| **Nov 15, 7:30 PM EST** *(Lookahead)* | Scheduler Loader (1m Frontier) | *(No projection)* — Loader pulls $T_1$ from `2026-11-16-01` into the Hierarchical Timing Wheel as an ordinary timed task. | $T_1$ staged in HTW; `next_scheduled_epoch_ms == T_1`. |
| **Nov 15, 8:00:00 PM EST** *(Dispatch & Async Baton Pass)* | HTW Tick → Async Dispatcher → `jobs.recurring.project` → Recurring Projection Consumer → `BatchSubmitJobs()` | (A) HTW pops $T_1$ in $O(1)$ (zero DB I/O). (B) Dispatcher publishes $T_1$ to `jobs.dispatch.standard` **and** emits `(fraud-detection-service, rec_01JC90FRD00001, T_1)` to `jobs.recurring.project`. (C) Recurring Projection Consumer computes $T_2 = \text{Nov 16, 8:00 PM EST}$ (`1794877200000`), calls **`BatchSubmitJobs()`** ($\Delta t = 24\text{h} \implies$ **Band 4** into `2026-11-17-01`), and advances `next_scheduled_epoch_ms = T_2` via LWT. | $T_1$ executing on Workers; $T_2$ durably staged via standard Band 4 ingress with zero HTW blocking. |
| **Nov 15, 8:02 PM EST** *(Worker Retry / Slow Run)* | Worker Pool | *(No impact)* — Even if the Worker executing $T_1$ stalls or retries for 15 minutes, tomorrow's $T_2$ baton was already passed asynchronously at 8:00:00 PM. | $T_2$ unaffected; schedule chain continues uninterrupted. |

---

### 5.3. Autonomous Re-queuing Loop (Dispatch-Phase Projection)
The pivotal architectural decision that prevents broken recurring chains is **Dispatch-Phase Autonomous Projection**:

1. **Dispatch Trigger (Decoupled from HTW Tick Thread & Worker Outcome)**:
   * As the assigned Scheduler Node's Hierarchical Timing Wheel reaches $T_{\text{sched}}$ (e.g., 8:00:00 PM), it pops the task in $O(1)$ without touching ScyllaDB and hands it to the Async Dispatch Pipeline, which publishes the job envelope to `jobs.dispatch.<tier>`.
   * When `parent_recurring_job_id` is present on the envelope, the Dispatcher (or Envoy's Band 1 fast-path ingress for $\le 1\text{s}$ recurring rules) asynchronously emits a lightweight projection trigger to Kafka **`jobs.recurring.project`**. Stateless **Recurring Projection Consumer** pods consume the trigger, compute the subsequent execution timestamp:
     $$T_{\text{next+1}} = \text{CronEvaluator}(\text{cron\_expression}, T_{\text{next}}, \text{timezone})$$
     submit the $T_{\text{next+1}}$ instance through the standard **`BatchSubmitJobs()`** gRPC API (automatically selecting Band 1, 2, 3, or 4), and advance `next_scheduled_epoch_ms` in `recurring_job_definitions` via Paxos LWT.
2. **Immunity to Downstream Worker Failures**:
   * Because the next occurrence is committed at **dispatch time** by the reliable scheduler control plane, downstream worker behavior has zero impact on future scheduling.
   * If the worker crashes, runs for 3 hours, retries 5 times, or fails permanently, tomorrow's 8:00 PM run is already safely staged in ScyllaDB, guaranteeing unbreakable schedule continuity.

---

### 5.4. Timezone & Daylight Saving Time (DST) Transition Engine
Hyperscale global platforms serve tenants operating in hundreds of geographic jurisdictions. A job scheduled for "every day at 8:00 PM" in New York must execute at 8:00 PM local wall-clock time regardless of whether Eastern Standard Time (UTC-5) or Eastern Daylight Time (UTC-4) is in effect. Standard UTC cron triggers drift by $\pm 1$ hour across seasonal daylight saving shifts.

1. **IANA Time Zone Database (TZDB) Integration**:
   * The **Recurring Projection Consumer** integrates with the canonical IANA Time Zone Database (`America/New_York`, `Europe/London`, `Asia/Tokyo`).
   * Cron evaluations calculate local calendar time ($YYYY\text{-}MM\text{-}DD\ HH:mm:ss$) in the tenant's specified timezone before projecting to the UTC epoch millisecond timestamp stored in ScyllaDB.
2. **Handling Wall-Clock Anomalies**:
   * **Spring Forward (Non-Existent Hour / Gap)**: When local clocks jump from 01:59:59 directly to 03:00:00, a job scheduled for 02:30:00 technically does not exist in local time. The engine applies the `GAP_POLICY_FORWARD` rule, firing the job at the transition boundary (03:00:00 local time).
   * **Fall Back (Ambiguous Hour / Overlap)**: When local clocks repeat an hour (e.g., 01:00:00 to 01:59:59 occurs twice), the engine applies `AMBIGUOUS_POLICY_FIRST` by default, ensuring the job executes exactly once per calendar day rather than duplicating.

---

### 5.5. Downtime Recovery, Catch-Up & Backfill Policies
When a tenant pauses a recurring job, an account is temporarily suspended, or a major infrastructure partition occurs, real-world time advances beyond the projected $T_{\text{next}}$ without the job executing. When connectivity restores or the schedule is unpaused, the engine evaluates the configured **Catch-Up Policy**:

1. **`SKIP` (Default for Real-Time & Event Notifications)**:
   * *Behavior*: Discards all missed historical iterations.
   * *Evaluation*: The engine calculates $T_{\text{next}} = \text{CronEvaluator}(\text{cron\_expression}, \text{Now}(), \text{timezone})$, scheduling only the immediate future run.
   * *Use Cases*: Push notifications, real-time metrics scrapers, cache warmers, fraud telemetry snapshots.
2. **`RUN_ONCE` (Batch Rollup & State Synchronization)**:
   * *Behavior*: If multiple historical iterations were missed (e.g., system offline for 3 days), the engine compresses all missed runs into a single immediate catch-up execution.
   * *Payload Injection*: The execution envelope includes metadata indicating an aggregated run:
     ```json
     {
       "is_catchup": true,
       "missed_runs_count": 3,
       "catchup_window_start_ms": 1794500000000,
       "catchup_window_end_ms": 1794759200000
     }
     ```
   * *Use Cases*: Nightly partition compaction, data warehouse syncs, inactive session purges.
3. **`RUN_ALL` (Strict Sequential Financial Backfill)**:
   * *Behavior*: Sequentially materializes and executes every missed execution window from $T_{\text{last\_scheduled}}$ up to $\text{Now}()$, up to a safety ceiling (e.g., max 50 backfill iterations).
   * *Determinism*: Each backfill run receives its exact historical execution timestamp as its idempotency key, ensuring strict financial idempotency and ledger reconciliation.
   * *Use Cases*: Recurring subscription billing, payroll runs, financial interest accrual.

---

### 5.6. Execution Concurrency Policies
When a recurring job's execution duration exceeds its recurrence interval (e.g., a job running every 5 minutes takes 8 minutes to complete), overlapping executions can cause race conditions or data corruption.

#### Which Components Run Concurrency Enforcement?
Concurrency control is split cleanly across **two components** using the shared **Redis Concurrency Gate** (`lock:recurring:<tenant_id>:<recurring_job_id>`)—while keeping the **Hierarchical Timing Wheel (HTW) 100% Redis-free**:
* **Pre-Dispatch Gatekeeper (`Scheduler Async Dispatch Pipeline` for Bands 2–4; `BatchSubmitJobs()` for Band 1)**: Right before publishing a recurring occurrence (`parent_recurring_job_id != null`) to `jobs.dispatch.<tier>`, the Dispatcher (or `BatchSubmitJobs()` on the Band 1 bypass path) reads `concurrency_policy` from the task envelope and evaluates `lock:recurring:<tenant_id>:<recurring_job_id>` in Redis (`< 0.5ms`).
* **Lock Holder & Final Guard (`Worker Execution Fleet`)**: When a Worker begins executing a recurring occurrence, it acquires and heartbeat-renews `lock:recurring:<tenant_id>:<recurring_job_id>` (value: `{active_job_id, worker_id, lease_token}`) via an atomic Redis Lua `SET NX` (acting as a final race-condition guard) and deletes it on terminal completion (`COMPLETED` / `FAILED`).

Tenants configure one of three concurrency controls:
1. **`ALLOW`**: The Dispatcher bypasses the Redis Concurrency Gate and publishes new instances immediately regardless of whether previous instances are still running.
2. **`FORBID`**: The Dispatcher checks `lock:recurring:<tenant_id>:<recurring_job_id>` in Redis. If actively held by an in-flight worker, the Dispatcher suppresses publishing to `jobs.dispatch.<tier>`, emits `SKIPPED_CONCURRENT` to `jobs.events.lifecycle` (plus metric `recurring_execution_skipped_concurrent`), and **still emits the baton-pass trigger to `jobs.recurring.project`** so the future cadence ($T_{k+1}$) never stalls.
3. **`REPLACE`**: The Dispatcher reads `active_job_id` from `lock:recurring:<tenant_id>:<recurring_job_id>`, writes the cancellation tombstone (`cancelled:{active_job_id}`) and bumps/fences the running worker's lease in Redis (causing the old worker to abort on its next heartbeat or terminal commit), and immediately publishes the new instance to `jobs.dispatch.<tier>`.

---

### 5.7. Self-Healing Reconciliation Daemon (Availability & Crash Recovery)
To guarantee that no recurring schedule chain is ever broken by a Scheduler Node crash, Kafka broker hiccup, or a **Recurring Projection Consumer** pod crash mid-baton-pass, a low-priority background **Self-Healing Reconciliation Daemon** enforces availability across the cluster:
* **Watermark Scanning**: The reconciler periodically scans `recurring_job_definitions` using ScyllaDB token ranges.
* **Orphan & Mid-Projection Crash Detection (`reconcile_grace_window`, default `10 minutes`)**: If an `ACTIVE` recurring job has `next_scheduled_epoch_ms < Now() - reconcile_grace_window` (for example, `SubmitRecurringJob()` or the Dispatcher crashed before emitting to `jobs.recurring.project`, or a **Recurring Projection Consumer** pod crashed between Step 4 and Step 5 of `ProjectNextOccurrence()`), the reconciler evaluates the rule's Catch-Up Policy ([Section 5.5](#55-downtime-recovery-catch-up--backfill-policies)) and publishes a recovery trigger event back into **`jobs.recurring.project`** (preserving the single-entry-point invariant).
  * **Why 10 Minutes (and Adaptive Floor for High-Frequency Crons)?** Under normal operation, the baton-pass path (`jobs.recurring.project` → Consumer → `BatchSubmitJobs()` → LWT advance) finishes in `< 50ms`. The **10-minute default grace window** is chosen to sit safely above worst-case transient disruptions—Scheduler failover (`< 2s`), Kafka consumer group rebalances (`10–30s`), and brief `jobs.recurring.project` burst backlogs (`1–3m`)—eliminating false-positive reconciler triggers and unnecessary ScyllaDB Paxos LWT contention while keeping background token-range scan overhead negligible (`< 0.1%` of cluster IOPS). For **high-frequency sub-minute / 1-minute crons** (Bands 1 & 2), the grace window adapts via $\min(10\text{m},\ \max(30\text{s},\ 3 \times \text{interval}))$ (e.g., `30s` for a 5s cron, `3m` for a 1m cron) so fast schedules self-heal within seconds rather than waiting 10 minutes.
* **Zero-Duplicate Crash Healing**: When the **Recurring Projection Consumer** processes the recovery trigger, Step 3 derives the exact same deterministic `idempotency_key` (`recurring_job_id#T_next`) and `job_id = DeterministicUUIDv5(idemp_key)`, so re-calling **`BatchSubmitJobs()`** is 100% idempotent across all 4 bands (zero duplicates!) and completes Step 5's Paxos LWT (`IF next_scheduled_epoch_ms <= :trigger_epoch_ms`) to restore the forward projection relay loop.

---

## 6. Unified 4-Band Tiered Ingress & Execution Architecture

To decouple client ingestion (1.5M QPS peak $\approx 12\text{ Gbps}$) from persistent storage and handle divergent latency and timer requirements, Envoy Gateways route tasks across four distinct execution bands (see [Section 4.1](#41-architectural-pipeline-walkthrough)).

![Unified 4-Band Ingress & Staging Architecture](assets/tiered_ingress_architecture.png)

### 6.1. Fast-Path & Ephemeral Protocols: Complete ScyllaDB Bypass (Bands 1 & 2)
Both sub-10-second ingress bands bypass ScyllaDB completely, relying on replicated Kafka ($R=3, \text{min.insync.replicas}=2$) and Redis idempotency while acting as the **single authoritative terminal writer (Model B)**—eliminating out-of-order DB overwrite races and tombstone storms:

* **Band 1 — Immediate Fast-Path ($\Delta t \le 1\text{s}$)**: Captures ~70%–85% of hyperscale tasks (push alerts, webhooks). Because Kafka produce + consumer handover consumes $10\text{--}100\text{ms}+$ under burst load and Wheel 1 operates at 1-second resolution, tasks due $\le 1\text{s}$ bypass timing wheels and route 1-hop (`Envoy` $→$ `jobs.dispatch.tier0` $→$ `Worker`) in **$2\text{--}8\text{ms}$ ($P50$)**, shielding ScyllaDB from 1.5M QPS spikes and keeping Tier-0 $P99 < 20\text{ms}$ (versus 40–150ms+ through buffered consumer batching).
* **Band 2 — Short Ephemeral Delay ($1\text{s} < \Delta t \le 10\text{s}$)**: Because workers execute `jobs.dispatch` immediately without sleeping, Envoy produces short timers to Kafka (`jobs.staging.ephemeral`, $R=3, \text{acks=all}$). Stateless **Ephemeral Consumers** pull from Kafka and push tasks via the **Shard-Aware Smart Load Balancer (Envoy xDS)** into the owning Scheduler Node pod's **Hosted gRPC Service (`StageTaskBatch`)**—the exact same wheel-insertion RPC used by Band 3—staging them into **Wheel 1 (Seconds)** slots $1\dots 10$ without leaking timing wheel or Kafka consumer logic across boundaries. Offsets commit only after `StageTaskBatch` returns `OK`, and failover replays `Now() - 10s` (deduplicated against Redis), achieving 9-nines durability with zero ScyllaDB writes.

### 6.2. Read-After-Write (RAW) Consistency Barrier & Dual-Redis Ingress
At 1.5M+ QPS, the API Gateway isolates admission control from point-query state tracking across two dedicated Redis clusters:
1. **Envoy Rate Limiter (`envoy-rls-redis`)**: Synchronous pre-routing token-bucket quota checks via Lua scripts (`< 0.5ms`, zero payload storage).
2. **Edge Job RAW Cache (`scheduler-edge-redis`)**: Stores lightweight ingress metadata (`job_id -> {status: 'SUBMITTED', tenant_id, scheduled_at}`, **10s TTL**) so immediate `GetJobStatus()` calls see consistent state before async persistence finishes, isolating eviction blasts from RLS quotas.

```text
# 1. Rate Limiting (envoy-rls-redis — atomic fixed-window counters, < 0.5ms, TTL: 1s or 60s)
INCRBY rl:tenant_marketing:tier_1:1793500000 1
EXPIRE rl:tenant_marketing:tier_1:1793500000 1
```

```json
// 2. Edge Job RAW Cache (scheduler-edge-redis — Key: job:raw:{tenant_id}:{job_id}, TTL: 10s)
{
  "status": "SUBMITTED",
  "scheduled_at": 1793500000000,
  "target_tier": 1,
  "created_at": 1793499990000
}
```

### 6.3. High-Throughput Buffered Ingestion at 100B Scale (Bands 3 & 4)
Four mechanisms shield ScyllaDB across 100B+ buffered tasks:
1. **Kafka Shock Absorption (`jobs.ingress.buffered`)**: Absorbs 1.5M–5M QPS flash surges asynchronously before database writes.
2. **Bulk Pipelined Batching**: Rust Ingestion Consumers group 1,000–2,000 tasks per partition-aware unlogged batch, slashing coordinator CPU overhead by $> 75\%$.
3. **LSM Sequential NVMe Append**: ScyllaDB Seastar appends sequentially to Memtable/CommitLog ($115\text{ MB/s}$ avg, $15\text{ MB/s/node}$ peak across 100 nodes—operating at **$< 1\%$** of $3\text{--}7\text{ GB/s}$ NVMe write bandwidth).
4. **Time Window Compaction (TWCS)**: Groups SSTables by 1-hour `time_bucket` (`YYYY-MM-DD-HH`) + 64 virtual salts; expired partitions drop via $O(1)$ file unlinking after 30-day TTL with zero background re-compaction.

#### ScyllaDB Persistent Storage Schema (Bands 3 & 4)
A naive schema partitioning on `scheduled_time` creates a catastrophic **moving hotspot**: all 1.5M writes/sec would hit the single partition matching the current hour. To guarantee uniform distribution across hundreds of NVMe nodes, we implement **Composite Partition Keys with Virtual Salt Sharding**:

```sql
CREATE KEYSPACE async_tier_global WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'us-central1': 3,
    'europe-west3': 3
};

CREATE TABLE async_tier_global.scheduled_jobs (
    tenant_id          text,
    time_bucket        text,          -- Format: 'YYYY-MM-DD-HH' (Hourly bucket)
    virtual_shard_id   int,           -- Salt: hash(job_id) % VIRTUAL_SHARDS_COUNT (e.g., 64)
    scheduled_epoch_ms bigint,
    priority           int,           -- 0 = Critical, 1 = Standard, 2 = Bulk
    job_id             uuid,
    idempotency_key    text,
    job_status         text,          -- SCHEDULED | CANCELLED (pre-execution state only; worker leases live in Redis lease:{job_id} & shard leases in shard_leases)
    ingest_mode        text,          -- 'ACTIVE_PUSH' (Band 3) | 'COLD_SCAN' (Band 4)
    retry_count        int,
    max_retries        int,
    payload_uri        text,          -- Pointer to S3 / Blob store for payloads > 2KB
    inline_payload     blob,          -- Inline data for payloads <= 2KB
    created_at         bigint,
    PRIMARY KEY ((tenant_id, time_bucket, virtual_shard_id), scheduled_epoch_ms, priority, job_id)
) WITH CLUSTERING ORDER BY (scheduled_epoch_ms ASC, priority DESC, job_id ASC)
AND default_time_to_live = 2592000   -- 30 days automatic tombstone purge
AND compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'HOURS',
    'compaction_window_size': '1'
};

-- Streamlined secondary point-lookup uniting API status queries & Dashboard lineage
-- Written by Ingestion Consumer Fleet alongside scheduled_jobs (Bands 3 & 4 only; 30-day TTL)
CREATE TABLE async_tier_global.job_lookup (
    tenant_id          text,
    job_id             uuid,
    time_bucket        text,
    virtual_shard_id   int,
    scheduled_epoch_ms bigint,
    idempotency_key    text,          -- Enables direct Redis terminal/idempotency check without scanning scheduled_jobs
    ingest_band        int,           -- 3 = Active Horizon, 4 = Cold Historical
    updated_at         bigint,
    PRIMARY KEY ((tenant_id, job_id)) -- Composite partition key distributes point lookups uniformly across all nodes
) WITH default_time_to_live = 2592000;
```

##### Why This Schema Works at 100B Scale:
1. **No Hotspotting**: The partition key `((tenant_id, time_bucket, virtual_shard_id))` fans writes across $64$ independent shards per tenant per hour (nearly a million distinct partitions across 15,000 tenants).

![ScyllaDB Virtual Salt Sharding: Eliminating Moving Write Hotspots at 1.5M QPS](assets/scylladb_virtual_sharding_no_hotspots.png)

2. **Sequential NVMe Scanning**: The clustering key `(scheduled_epoch_ms ASC, priority DESC, job_id ASC)` physically sorts rows by execution time on disk so the Loader scans time ranges sequentially at peak NVMe bandwidth.

![ScyllaDB Clustering Key Architecture: High-Throughput Sequential NVMe Scanning](assets/scylladb_sequential_nvme_scanning.png)

3. **Zero Compaction Storms via TWCS**: Hourly `time_bucket` SSTables expire after 30 days via $O(1)$ filesystem unlinking—completely avoiding cascading background compaction across 100B+ rows.

![ScyllaDB Time Window Compaction Strategy (TWCS) Lifecycle](assets/scylladb_twcs_compaction_lifecycle.png)

4. **Why `job_lookup` Exists & Who Writes It**: The **Ingestion Consumer Fleet (Rust)** writes a lightweight (~120-byte) pointer row into `job_lookup` alongside each Band 3/4 `scheduled_jobs` write (`W = LOCAL_QUORUM`, 30-day TTL; Bands 1 & 2 bypass ScyllaDB). Keyed by `((tenant_id, job_id))`, `job_lookup` resolves exact shard coordinates, `scheduled_epoch_ms`, and `idempotency_key` in a single $< 2\text{ms}$ $O(1)$ point lookup for `GetJobStatus()` and `CancelJob()` without scatter-gathering hourly partitions.
5. **Storage Sizing (600 TB at 100B Scale)**: $100 \times 10^9 \text{ jobs} \times 1\text{ KB} = 100\text{ TB raw}$; with $3\times$ Multi-AZ replication and $2\times$ cross-region standby, total durable storage is $600\text{ TB}$.

---

---

## 7. The In-Memory Scheduling Core: Lean 2-Tier Hierarchical Timing Wheel

Once tasks enter the imminent execution horizon (the next **30 minutes**), disk-based polling becomes too slow and expensive. We migrate imminent tasks into an in-memory **Lean 2-Tier Hierarchical Timing Wheel (HTW)** (`services/scheduler-node/src/wheel.rs`).

![4-Tier Hierarchical Timing Wheel Data Structure & Memory Anatomy](assets/hierarchical_timing_wheel_architecture.png)

### 7.1. Production 2-Tier Wheel Mechanics (Why Only 2 Tiers — Not 4+)
Our production Scheduler Node intentionally implements **only 2 timing wheel tiers** (`Wheel 0` + `Wheel 1`) rather than a 4-tier (Seconds/Minutes/Hours/Days) hierarchy:
* **`Wheel 0` (Sub-Second Ring — Tier-0 Precision)**: `100` buckets × `10ms` tick = **`1 second`**. Only imminent tasks entering their final execution second ($T - 1\text{s}$) cascade from `Wheel 1` into `Wheel 0` (100 ticks/sec, negligible CPU), eliminating 500–1,000ms whole-second quantization drift and guaranteeing **$P50 < 5\text{ms},\ P99 < 20\text{ms}$** dispatch precision for Priority Tier 0.
* **`Wheel 1` (Seconds Ring — Full 60-Minute Horizon)**: `3,600` buckets × `1s` tick = **`60 minutes`** (`3,600s`). Holds 100% of Band 2 (`1s–10s`), Band 3 (`10s–30m`), and Band 4 (`T - 30m` pre-staged) tasks directly in RAM with **2× headroom** over our 30-minute staging window.

**Why We Only Need 2 Tiers (and NOT Hours/Days Wheels):**
1. **In-Memory Horizon Is Strictly 30 Minutes (`T_now → T_now + 30m`)**: Because `Wheel 0` (`1s`) + `Wheel 1` (`60m`) already covers **2× our entire in-memory staging window**, Hours (`Wheel 2`) and Days (`Wheel 3`) wheels would sit **100% empty** in steady state.
2. **Long-Horizon Jobs (`> 30m` up to `30 days`) Belong on ScyllaDB NVMe, Not RAM**: Holding 100B multi-day jobs in volatile RAM would explode memory cost and break our `< 1.5s` crash-recovery rehydration SLO. Instead, ScyllaDB (`scheduler.scheduled_jobs`) stores them cheaply on NVMe, and each Scheduler Node's **In-Process Band 4 Frontier Loader** (`services/scheduler-node/src/feeders.rs`) pulls upcoming jobs into `Wheel 1` at `T - 30m` strictly for the `virtual_shard_id`s that node owns.
3. **Single-Hop Cascade (Zero Cascade Storms)**: Every task cascades **at most once** (`Wheel 1 → Wheel 0` at `T - 1s`), eliminating multi-level cascade chains (`Days → Hours → Minutes → Seconds`) and keeping the Rust tick loop lock-free, 64-byte cache-aligned, and free of tail-latency spikes.

### 7.2. Architectural Trade-Off: 2-Tier Lean Core (Implemented) vs. 4-Tier Generalized Core

At any wall-clock time $T$, the steady-state Band 4 Loader scans ScyllaDB exclusively for the upcoming **30-minute window $(T, T + 30\text{m})$**. Because every staged task has $\Delta t \le 30\text{m}$, **`Wheel 0` (`10ms × 100 = 1s`) + `Wheel 1` (`1s × 3,600 = 60m`)** hold 100% of staged jobs with zero overflow.

![Hierarchical Timing Wheel: 30-Minute Lookahead Horizon & 2-Tier vs. 4-Tier Architecture](assets/timing_wheel_2tier_vs_4tier_lookahead_architecture.png)

| Architectural Dimension | **2-Tier Lean Core (`10ms` + `1s × 3,600`) — Implemented** | 4-Tier Generalized Core (+ Hours & Days) | Architectural Assessment |
| :--- | :--- | :--- | :--- |
| **Lookahead Window Supported** | Up to **$60\text{ minutes}$** ($\Delta t < 3,600\text{s}$) | Up to **$30\text{ days}$** | 2-Tier covers **2×** our 30m in-memory window. |
| **Cascade Complexity** | **Single hop**: `Wheel 1 → Wheel 0` at $T - 1\text{s}$ | **Multi-hop**: `W4 → W3 → W2 → W1 → W0` | Eliminates multi-tier cascade storms & lock contention. |
| **Long-Horizon (`> 30m`) Handling** | Stored on ScyllaDB NVMe; pulled by each node's **Band 4 Frontier Loader** at $T - 30\text{m}$ | Held in volatile RAM (high cost & slow failover) | Keeps RAM footprint small & crash recovery `< 1.5s`. |

* **Production Implementation**: We deploy the **2-Tier Lean Core (`Wheel 0` + `Wheel 1`)** in production (`services/scheduler-node/src/wheel.rs`). Upper Hours/Days tiers are unnecessary unless the in-memory horizon is ever expanded past 60 minutes (e.g., 4–12h DB-maintenance buffering).

### 7.3. Operation Lifecycle
1. **Insertion**: Calculate delay $\Delta t = T_{\text{sched}} - \text{Now}()$.
   * If $\Delta t < 1\text{s}$, insert directly into `Wheel 0` (`10ms` slot).
   * If $1\text{s} \le \Delta t < 3,600\text{s}$, insert directly into `Wheel 1` (`1s` slot: `(current_sec + Δt) % 3600`).
   * Tasks with $\Delta t > 30\text{m}$ remain on ScyllaDB NVMe (`ColdScan`) until the Band 4 Frontier Loader pulls them into `Wheel 1` at $T - 30\text{m}$.
2. **Ticking & Single-Hop Cascading**: A monotonic timer ticks `Wheel 0` every `10ms` and `Wheel 1` every `1s`.
   * On each 1-second `Wheel 1` tick, tasks in the expiring slot cascade once into `Wheel 0` (for Tier-0 `10ms` precision) or dispatch directly to Kafka (for Tiers 1 & 2).

### 7.4. Background Cascade Worker Pool Architecture

![Hierarchical Timing Wheel: Asynchronous Cascade Worker Pool Architecture](assets/htw_cascade_worker_pool.png)

When a 1-second `Wheel 1` Tier-0 sub-bucket holds **100,000+ burst tasks** at `T - 1s`, synchronous redistribution on the `10ms` tick thread would stall execution and violate Tier-0 `P99 < 20ms` SLOs. Cascading is therefore offloaded to a dedicated lock-free MPMC background cascade worker pool (`services/scheduler-node/src/cascade_pool.rs`):

1. **Per-Tier `Wheel 1` Sub-Buckets & $O(1)$ Tier-0-Only Detachment**: Each of the `3,600 × 1s` `Wheel 1` slots is partitioned into 3 independent per-tier sub-buckets (`[Tier 0, Tier 1, Tier 2]`). At `T - 1s` on each `1s` boundary, the `10ms` tick loop detaches **only `wheel1[next_slot][TIER_0]`** via `std::mem::take` (**`< 50ns`, $O(1)$**) and immediately resumes ticking. Tier 1 (`100ms` cadence) and Tier 2 (`1s` cadence) sub-buckets are never locked or scanned, keeping `Wheel 0` a dedicated Tier-0 express lane immune to bulk Tier-2 midnight spikes.
2. **Lock-Free MPMC Chunked Ring Buffer**: The detached Tier-0 vector is sliced into **1,000-task, 64-byte cache-line-aligned chunks** (`TaskChunkBatch`) and pushed onto a power-of-two bounded Vyukov MPMC ring buffer (`crossbeam_queue::ArrayQueue`, `4,096`-chunk capacity = `4M` in-flight Tier-0 tasks), with inline fallback if saturated so zero Tier-0 tasks are ever dropped.
3. **Adaptive Three-Phase Backoff**: Idle background Tokio cascade workers spin (`std::hint::spin_loop()`, `0..32` polls), yield (`tokio::task::yield_now().await`, `33..64` polls), and park on `tokio::sync::Notify` until woken by the next `T - 1s` Tier-0 detach.
4. **Striped Parallel Insertion into `Wheel 0` (`T - 1s` Pre-Roll)**: Workers group each 1,000-task chunk by destination `10ms` bucket and insert into `Wheel 0` under `100` independent fine-grained `parking_lot::Mutex` locks (1 lock per destination bucket), guaranteeing `P50 < 5ms` and `P99 < 20ms` Tier-0 dispatch precision while Tier 1 and Tier 2 dispatch directly from `Wheel 1`.

---

### 7.5. ScyllaDB-to-Timing-Wheel Loader Engine (Steady-State Staging)

Holding all 100+ Billion tasks in RAM permanently would require petabytes of memory. Instead, the **Loader Engine** bridges durable persistent storage (ScyllaDB) and volatile in-memory timing wheels. Each active Scheduler Node continuously stages upcoming tasks for its assigned shards via a dedicated lookahead window.

#### 7.5.1. Steady-State Lookahead Staging Loop (Normal Path)
Under normal operations, each Scheduler Node loads only a **30-minute lookahead window** for its assigned shards.

##### 1. Concrete Sequential Range Query on NVMe
Because `scheduled_jobs` is clustered by `(scheduled_epoch_ms ASC)`, ScyllaDB executes a fast sequential slice scan across SSTables on local NVMe without random disk seeks.

**Concrete CQL Query Example with Parameter Bindings:**
```sql
SELECT job_id, idempotency_key, scheduled_epoch_ms, priority, ingest_mode, payload_uri, inline_payload
FROM async_tier_global.scheduled_jobs
WHERE tenant_id = 'payments-service'
  AND time_bucket = '2026-11-15-14'
  AND virtual_shard_id = 42
  AND scheduled_epoch_ms >= 1794751200000   -- T_frontier: 14:30:00.000 UTC
  AND scheduled_epoch_ms < 1794751260000    -- T_frontier + 1m (1-minute frontier slice)
ORDER BY scheduled_epoch_ms ASC, priority DESC
LIMIT 5000;
```

##### 2. Time-Sliced Chunking & Cursor Pagination (Preventing OOM)
A single 30-minute window for a busy tenant might hold hundreds of thousands of tasks due to batch jobs. Issuing an unbounded 30-minute range query would exhaust node heap and trigger database coordinator timeouts. To guarantee bounded resource consumption:
1. **1-Minute Slice Chunking**: The Loader splits the 30-minute lookahead window into discrete, sequential 1-minute query slices (`[T, T + 60,000ms)`).
2. **Driver-Level Cursor Pagination**: Within each 1-minute slice, queries enforce `LIMIT 5000`. If a slice contains $> 5000$ jobs, the ScyllaDB driver returns a `PagingState` cursor token; the Loader continues fetching pages until the slice is exhausted before advancing to the next minute.
3. **Cross-Hour Bucket Transitions**: If a 30-minute window crosses the hour boundary (e.g., from `14:45` to `15:15`), the Loader queries `time_bucket = '2026-11-15-14'` for minutes 45 through 59, and then seamlessly rolls over to query `time_bucket = '2026-11-15-15'` for minutes 00 through 14.

##### 3. In-Memory Placement Mechanics
For each record returned, the Loader calculates the execution delta $\Delta t = T_{sched} - Now()$ and stages the task into the Lean 2-Tier Hierarchical Timing Wheel:
* **Priority Tier 0 & $\Delta t < 1\text{s}$** $\implies$ `Wheel 0` (`100 × 10ms` express lane).
* **$1\text{s} \le \Delta t < 3,600\text{s}$** (or non-Tier-0 $< 1\text{s}$) $\implies$ `Wheel 1` (`3,600 × 1s`, routed into the slot's per-tier `[Tier 0 | Tier 1 | Tier 2]` sub-bucket).
* **$\Delta t > 30\text{m}$** (up to 30 days) $\implies$ Remains on ScyllaDB NVMe (`ColdScan`) until pulled into `Wheel 1` by the Band 4 Frontier Loader at $T - 30\text{m}$ (no `Wheel 2/3/4` rings exist in production RAM).

##### 4. Cursor Tracking & Adaptive Backpressure
* **Monotonic Watermark Advance**: The Loader maintains a persistent watermark `last_loaded_epoch_ms` per shard, advancing it only after a 1-minute slice has been successfully placed into the timing wheel.
* **Flow Control Backpressure**: If downstream MPMC ring buffers or dispatch queues experience saturation, the Loader dynamically pauses pre-fetching, avoiding in-memory queuing blowup while prioritizing real-time Wheel 1 dispatches.

---

#### 7.5.2. Continuous Sliding Frontier vs. Live Near-Term Ingress (Handling $T+15\text{m}$ Jobs)

The Loader never sleeps for 30-minute intervals; instead, it pairs a continuous frontier scan for dormant Band 4 jobs with direct staging injection for live Band 3 jobs:

![Continuous Sliding Lookahead & Live Near-Term Ingress Architecture](assets/loader_sliding_window_live_ingress_architecture.png)

1. **Continuous 1-Minute Sliding Frontier (Band 4 Cold Historical Jobs)**:
   * On every 1-minute clock tick ($T_{\text{cadence}} = 60\text{s}$), as the active 30-minute window advances (e.g., $[14:00, 14:30) \to [14:01, 14:31)$), the Loader issues a single sequential range scan strictly for the newly entering 1-minute slice $[14:30, 14:31)$ ($\le 5\text{ms}$ on NVMe SSTables), staging tasks into Wheel 2 slot 30.
2. **Active Horizon Dual-Route (Band 3 Live Near-Term Ingress, $10\text{s} < \Delta t \le 30\text{m}$)**:
   * A task submitted live at $14:02$ for $14:15$ ($\Delta t = 13\text{m}$) targets an interval already past the forward frontier.
   * **Route A (Durable WAL)**: The Ingestion Consumer commits the row to ScyllaDB (`LOCAL_QUORUM`, `ingest_mode = 'ACTIVE_PUSH'`) for failover durability.
   * **Route B (Smart LB → Unified Hosted gRPC `StageTaskBatch`)**: Simultaneously, the Ingestion Consumer invokes the **Shard-Aware Smart Load Balancer (Envoy xDS)** with header `x-shard-id`. Synced directly from **Scheduler Coordinator** (`< 50ms` xDS updates), the Smart LB routes the request using the exact same shard-range allocation map as the Loader Engine, stamps `fencing_token`, and delivers `StageTaskBatch(fencing_token, tasks)` to the **Hosted gRPC Service** inside the owning Unified Scheduler Node pod (the exact same endpoint used by Band 2). The pod validates `fencing_token` and executes an $O(1)$ in-memory insertion (`wheel2.InsertIfAbsent(task, slot = 15)` in $< 1\mu\text{s}$). Steady-state Band 3 jobs are **never** polled back out of ScyllaDB.
3. **CDC Failsafe Sweep**: A lightweight ScyllaDB Change Data Capture (CDC) consumer cross-checks newly inserted rows against the active wheel horizon to recover any task whose direct RPC failed mid-failover.
4. **Unified Scheduler Node Pod (Two Clean Interfaces — Push gRPC + Pull Loader)**: `LoaderEngine` is **not** split into separate microservices, nor do Scheduler pods run Kafka consumers. Each Unified Scheduler Node pod exposes **two clean internal feeders** into its single local Hierarchical Timing Wheel via `wheel.InsertIfAbsent()`: (a) the **Hosted gRPC Service (`StageTaskBatch`)** serving **both Band 2 & Band 3** via the Shard-Aware Smart Load Balancer, and (b) the **In-Process Loader Engine** polling ScyllaDB's 1m sliding frontier for Band 4 and crash-recovery rehydration.

---

#### 7.5.3. Guaranteeing Band 3 Isolation (Preventing Redundant Loader Pulls)

Three orthogonal defenses guarantee that the Loader's 1-Minute Sliding Frontier never redundantly pulls Band 3 jobs already injected via the staging bus:

1. **Strictly Disjoint Time-Range Predicate**: The steady-state frontier queries strictly $[T_{\text{frontier}}, T_{\text{frontier}} + 60\text{s})$ where $T_{\text{frontier}} = \lfloor T / 60\text{s} \rfloor \times 60\text{s} + 30\text{m}$. All interior Band 3 tasks (e.g., $T+15\text{m}$) have `scheduled_epoch_ms < T_frontier` and are mathematically excluded from the CQL scan.
2. **Explicit `ingest_mode` Marker (Boundary Slice Protection)**:
   * For edge cases landing inside the exact $+30\text{m}$ boundary minute (e.g., submitted at $14:00:30$ for $14:30:20$), Ingestion Consumers stamp `ingest_mode = 'ACTIVE_PUSH'` (Band 3) vs. `'COLD_SCAN'` (Band 4).
   * During **Steady-State Scans (`mode = STEADY_STATE`)**, the Loader immediately skips `'ACTIVE_PUSH'` rows in memory (avoiding ScyllaDB `ALLOW FILTERING` overhead). During **Crash Recovery (`mode = RECOVERY`)**, Node B disables this filter and reloads both so zero Band 3 jobs are lost on host failover.
3. **$O(1)$ In-Memory Wheel Deduplication**: Each Scheduler Node maintains an active-window `active_wheel_jobs: HashSet<job_id>` per shard; `wheel.InsertIfAbsent(task)` rejects any duplicate in $< 50\text{ns}$, backed additionally by the Redis Idempotency Barrier ([Section 10.2](#102-the-distributed-idempotency-barrier)).

---

### 7.6. Crash-Recovery Rehydration Protocol (Node Failover & Duplicate Prevention)

When a Scheduler Node crashes mid-tick or an unexpected host failover occurs:
* Its in-memory timing wheel state is instantly obliterated.
* Scheduler Coordinator detects the failure via missed heartbeats ($1.5s$) and reassigns the affected shard(s) to a replacement **Scheduler Node B** with a monotonically bumped fencing token ($101 → 102$).
* Node B must reload tasks from ScyllaDB for the next 30-minute window.

![ScyllaDB-to-Timing-Wheel Crash-Recovery Rehydration Protocol](assets/scylladb_timing_wheel_rehydration.png)

#### 7.6.1. The Core Distributed Challenge: Terminal State Asymmetry
To protect ScyllaDB from 1.2M writes/sec write amplification, **workers do NOT write back to ScyllaDB upon execution completion**. Completed terminal states and active execution leases are recorded exclusively in the **In-Memory Redis Tier**. Therefore, ScyllaDB still has those tasks marked in their initial schedule state!

If Node B simply queried ScyllaDB and reloaded all tasks, **tasks executed just before the crash would be re-dispatched to Kafka, causing duplicate executions**.

#### 7.6.2. Preventing the "Passed Time Window" Defect: Watermark Anchoring & Overdue Catch-Up
A critical failure mode in naive scheduling systems is **abandoning past-due jobs**: if a node queries only `scheduled_epoch_ms >= Now()`, any task whose execution second lapsed during the node crash or failover delay ($1.5--5s$) would be permanently skipped!

To mathematically guarantee **zero dropped jobs**:
1. **Watermark-Anchored Query (Never `Now()`!)**:
   Node B initializes its query start time from the last committed shard checkpoint watermark, **NOT** the current system time:

```sql
SELECT last_dispatched_watermark_ms 
FROM async_tier_global.shard_progress 
WHERE tenant_id = 'payments-service' AND shard_id = 'payments-service:2026-11-15-14:42';
```
   If Node A crashed at `14:02:15` and its last checkpoint was at `14:02:10` (watermark = `1794751330000`), Node B starts loading from `window_start_ms = 1794751330000` even if current time is `14:02:18`.
2. **Immediate Overdue Catch-Up Dispatch**:
   Any loaded task whose timestamp has already passed ($T_{sched} \le Now()$) cannot wait in future timing wheel slots. After passing the Redis Pre-Filter (confirming Node A never dispatched it), Node B marks the task as **Overdue** and immediately dispatches it directly to Kafka dispatch topics (`jobs.dispatch.<tier>`) or places it into Wheel 1 Slot 0 for execution on the immediate next clock tick ($< 1s$).
3. **Cross-Hour Failover Continuity**:
   If Node A crashes at `14:59:58` and Node B takes over at `15:00:03`, Node B inspects the watermark (`14:59:55`), recognizes that historical tasks remain uncommitted in bucket `2026-11-15-14`, exhausts that previous hour bucket first, and then progresses to `2026-11-15-15`.

#### 7.6.3. The 3-Tier Reconciliation & Idempotency Fence

##### 1. Coarse Shard Progress Watermark (ScyllaDB Checkpoint)
While alive, Scheduler Node A periodically (every 5 seconds) commits an asynchronous watermark checkpoint to a lightweight table:
```sql
UPDATE async_tier_global.shard_progress 
SET last_dispatched_watermark_ms = :t_watermark
WHERE tenant_id = :tenant_id AND shard_id = :shard_id;
```
When Node B takes over, it splits the upcoming 30-minute reload window into two distinct zones:
* **Future Zone ($T_{\text{sched}} > \text{Now}() + 10\text{s}$)**: These tasks were definitely never dispatched by Node A. Node B stages them directly into Wheels 2, 3, and 4 with **zero external queries**.
* **Vulnerability Window ($[T_{\text{watermark}},\ \text{Now}() + 10\text{s}]$)**: A narrow 5–15 second window of tasks that *might* have been dispatched by Node A right before it died.

##### 2. Pipelined Redis Pre-Filter (At Rehydration Time)
For records falling within the Vulnerability Window, Node B issues a pipelined asynchronous batch lookup (`MGET`) to the **Distributed Redis Lease & Idempotency Store**:
```text
MGET job:idempotency:{tenant_id}:{idempotency_key} ...
     job:lease:{job_id} ...
```

Node B applies the following deterministic decision matrix:

| State in ScyllaDB | State in Redis Lease Store | State in Redis Idempotency Store | Loader Rehydration Decision | Architectural Reason |
| :--- | :--- | :--- | :--- | :--- |
| `SCHEDULED` | **Not Found** | **Not Found** | **LOAD INTO WHEEL 1** | Node A crashed before dispatching; task safely staged for dispatch. |
| `SCHEDULED` | **Active Lease** ($\text{TTL} > 0$) | Not Found | **DISCARD (Skip)** | A worker is currently executing the task; do not duplicate. |
| `SCHEDULED` | **Expired Lease** ($\text{TTL} = 0$) | Not Found | **LOAD INTO WHEEL 1** | Worker crashed mid-execution; task safely recovered and retried. |
| `SCHEDULED` | Any | **`COMPLETED`** | **DISCARD (Skip)** | Task was already completed; zero duplicate execution. |
| `SCHEDULED` | `cancelled:<id>` | Any | **DISCARD (Skip)** | Task was cancelled; tombstone prevents reload. |

##### 3. The Worker-Side Idempotency Barrier (The Absolute Safety Net)
Even in the microscopic edge case where Node A published a task to Kafka fractions of a millisecond before dying, and Node B also re-dispatched it before the worker acquired the lease:
* Both messages enter the Kafka dispatch partition.
* **Worker 1** picks up Message 1 and executes an atomic CAS lease acquisition in Redis:
  $$\text{SET job:lease:\{job\_id\} \{worker\_id\} NX EX 10}$$
  Worker 1 wins the lease, executes the business logic, and records `COMPLETED` in the Redis Idempotency Store.
* **Worker 2** picks up Message 2 and attempts the identical CAS lease acquisition in Redis:
  The CAS fails because the lease/terminal key already exists. Worker 2 detects `COMPLETED`, immediately discards the duplicate message, and commits the Kafka partition offset.

**Result: Mathematical guarantee of Exactly-Once Execution Semantics at the application layer with zero ScyllaDB write amplification.**

---

#### 7.6.4. In-Memory Timing Wheel Sizing & Footprint (30-Minute Lookahead Horizon)
* **Imminent Tasks in Active Horizon**:
  $$\text{Imminent Jobs} = 115,740\text{ jobs/sec} \times 1,800\text{ sec} \approx 208\text{ Million jobs}$$
* **Compact In-Memory Pointer Struct**: 64 bytes (`JobID` 16B, `ScheduledTime` 8B, `ShardID` 4B, `Priority` 2B, `Pointers` 16B, `Flags` 18B).
* **Aggregate In-Memory Footprint across Cluster**:
  $$208 \times 10^6 \times 64\text{ bytes} \approx 13.3\text{ GB}$$
* **Per-Node Memory Allocation**: Spread over 1,000 scheduler nodes = $\approx 13.3\text{ MB RAM per scheduler node}$, demonstrating that the in-memory timing wheel requires minimal physical memory overhead while delivering nanosecond bucket lookups.

---

---

## 8. The Scheduler Coordinator: Dynamic Compute Partition Orchestration

### 8.1. What is a "Shard"? (Storage Shards vs. Compute Shards)

In our architecture, a **Shard** is an application-level unit of scheduling workload derived from the persistent storage key ([Section 6.3](#63-high-throughput-buffered-ingestion-at-100b-scale-bands-3--4)):
$$\text{ShardID} = (\text{tenant\_id},\ \text{time\_bucket},\ \text{virtual\_shard\_id})$$

![The Scheduler Coordinator Architecture: Decoupling Storage Shards from Compute Nodes](assets/shard_manager_architecture_concept.png)

* **Shard & Compute Density Math**: Across $15{,}000\text{ tenants} \times 64\text{ virtual salts} = 960{,}000\text{ logical shards}$ per active hour (`time_bucket`), distributing partitions across $1{,}000$ Scheduler Nodes yields **$960\text{ shards/node}$** ($\approx 120\text{ KB}$ tracking cursor state per host).

![Scheduler Host Memory Architecture: Tracking 960 Shards in 120 KB RAM](assets/scheduler_host_memory_architecture.png)

* **Sparse Power-Law Distribution (Active vs. Dormant Shards)**:
  1. **Active Shards (~96,000 hot partitions + active batch)**: Assigned by Scheduler Coordinator to physical hosts with 128-byte tracking cursors, staged via the Loader into timing wheels.
  2. **Dormant Shards (~85%–90% of tenant space)**: Empty partitions allocate **zero tracking RAM**, tick zero timers, and short-circuit on ScyllaDB's in-memory Bloom filters ($< 10\mu\text{s}$) with **zero NVMe disk I/O**.

![Active vs. Dormant Partition Architecture: Dynamic Tracking & Bloom Filter Bypass](assets/active_vs_dormant_shards_bloom_filter.png)

* **Hour-Boundary Transition**: At `14:59:55` ($T-5\text{s}$), the Loader pre-stages the upcoming `[15:00, 15:30)` bucket $H_1$; at `15:00:00.000`, the node unlinks the exhausted $H_0$ cursor in $O(1)$ time with zero GC pause or $< 5\text{ms}$ ($P50$) jitter.

![Hour-Boundary Transition: 30-Minute Lookahead Staging Horizon](assets/hour_boundary_staging_transition.png)

* **Timing Wheel Execution & 30-Minute ScyllaDB Synchronization**: Persistent disk tasks ($\Delta t > 30\text{m}$) amortize NVMe reads smoothly across the 30-minute sliding horizon ($\approx 200\text{ MB/s}$, preventing top-of-hour burst spikes), while live tasks $\le 30\text{m}$ bypass lookahead disk scans completely via the 4-band ingress & staging channels ([Section 6](#6-unified-4-band-tiered-ingress--execution-architecture) & [Section 7.2](#752-continuous-sliding-frontier-vs-live-near-term-ingress-handling-t15m-jobs)):

![Timing Wheel Execution & 30-Minute ScyllaDB Lookahead Synchronization](assets/dual_path_tier0_realtime_vs_staging.png)

* **Concrete ShardID Example**: Task `a8f9c2d1-4e7b-4a3f-8c1d-9e2b5a7c3d1f` for `payments-service` at `2026-11-15T14:32:45Z` maps via `murmur3(job_id) % 64 = 42` to composite shard **`payments-service:2026-11-15-14:42`**.

#### Storage Sharding vs. Compute Sharding (A Critical Distinction):
**Scheduler Coordinator does NOT manage ScyllaDB, Redis, or Kafka clusters** (ScyllaDB Gossip/Raft, Redis hash slots, and Kafka KRaft manage storage partitioning independently). **Scheduler Coordinator is exclusively a Compute Tier Orchestrator** (modeled after Meta's Scheduler Coordinator and Google's Slicer) assigning active compute partitions across dynamic Scheduler Nodes so every active shard is supervised by **exactly one** host—while using ScyllaDB (`shard_leases` / `shard_progress`) as its durable control-plane system of record ([Section 8.2](#842-use-case-2-storage-checkpoint--watermark-rollback-prevention-scylladb-lwt)).

| System Dimension | Storage Tier (ScyllaDB / Redis / Kafka) | Compute Control Plane (Scheduler Coordinator) |
| :--- | :--- | :--- |
| **Layer Governed** | **Durable Storage & Streaming** | **Compute Nodes running Timing Wheels** |
| **What is Managed?** | Database disks, CommitLogs, token rings, memory pages | **Compute assignment of Scheduler worker processes** |
| **Cluster Protocol** | ScyllaDB Gossip / Raft, Kafka KRaft | **Zonal Coordinator Raft consensus group** |
| **Role During Host Failure** | Replicates data across 3 AZs for durability | Migrates ticking duty to a healthy standby node (`< 1.5s`) |

---

### 8.2. Scheduler Coordinator Operational Lifecycle (Sequence Protocol Flow)

The following architectural diagram illustrates the complete end-to-end operational lifecycle of the Scheduler Coordinator: from initial compute node boot and shard assignment, through continuous steady-state health heartbeating, to automated failover detection and split-brain fencing defense upon node crash:

![Scheduler Coordinator Operational Lifecycle: Boot, Steady-State Ticking, Automated Failover & Split-Brain Fencing Defense](assets/shard_manager_operational_lifecycle.png)

#### Detailed Protocol Phases:
1. **Phase 1: Boot & Initial Shard Assignment**:
   * When a Scheduler Node starts in Kubernetes, it registers with its local Availability Zone's Zonal Coordinator Raft leader (`RegisterSchedulerNode`).
   * Scheduler Coordinator evaluates cluster-wide load using consistent hashing and bin-packing algorithms, enforcing **Availability Zone Anti-Affinity** so that tasks belonging to the same tenant are distributed across distinct physical availability zones.
   * Scheduler Coordinator assigns a subset of logical shards to the node with an initial monotonic **Fencing Token** (`Gen = 101`).
   * The node activates its **Hosted gRPC `StageTaskBatch()`** receiver for **Bands 2 & 3** (as Scheduler Coordinator streams the updated xDS shard-range map to the **Shard-Aware Smart Load Balancer**), queries ScyllaDB via its **In-Process Loader Engine** for Band 4/recovery tasks due in the next 30 minutes, populates its unified Hierarchical Timing Wheel, and sends `ShardAssignedAck`.
2. **Phase 2: High-Frequency Heartbeating & Steady-State Ticking**:
   * Every 500ms, the Scheduler Node sends an atomic heartbeat containing its active shard assignments and fencing token versions.
   * As long as heartbeats succeed, the node advances its local 1-second timing wheel, packaging maturing tasks into execution envelopes and emitting them to Kafka dispatch topics (`jobs.dispatch.<tier>`).
3. **Phase 3: Automated Failover Recovery (Crash Detection in < 1.5s)**:
   * If a Scheduler Node experiences an unexpected kernel panic, process crash, or hard power cut, it stops heartbeating.
   * After **3 consecutive missed heartbeats (1.5s)**, Scheduler Coordinator declares the node `DEAD`.
   * Scheduler Coordinator increments the shard's fencing token (`101 \to 102`) and reassigns the orphaned shard to a healthy standby host (**Scheduler Node B**).
   * Node B executes the [Crash-Recovery Rehydration Protocol](#76-crash-recovery-rehydration-protocol-node-failover--duplicate-prevention), querying ScyllaDB and cross-checking Redis to filter out already-executed tasks, populates its local HTW, and resumes clock ticking in **< 2.0s**.
4. **Phase 4: Zombie Node Containment (Split-Brain Defense)**:
   * If Node A was not dead but merely suffered a severe GC pause or transient network blip, it may resume execution unaware that it was superseded.
   * When Node A attempts to dispatch tasks to Kafka or touch storage, its payload carries the stale fencing token `101`.
   * Downstream consumers and storage fencing interceptors compare `101 < 102` and instantly reject the stale dispatch with zero state side-effects, completely eliminating split-brain execution hazards.

---

### 8.3. The Scheduler Coordinator Control Plane: Assignment & Split-Brain Defense

The **Scheduler Coordinator** solves the compute allocation problem by acting as the **authoritative, decoupled control plane that maps logical task shards to physical scheduler compute hosts**:

$$\text{ShardID} \implies \text{Active Scheduler Host ID}$$

The following architectural diagram illustrates the Monotonic Fencing Token protocol—preventing dual-leader split-brain dispatches and zombie storage overwrites during failovers:

![Scheduler Coordinator Split-Brain Defense: Monotonic Fencing Token Protocol](assets/shard_manager_fencing_token_defense.png)

For example:
$$\text{"payments-service:2026-11-15-14:42"} \implies \texttt{sched-us-central1-a-node-042.internal}$$

Only `sched-us-central1-a-node-042.internal` is permitted to scan this database partition, stage its upcoming 30-minute tasks into its in-memory Hierarchical Timing Wheel, and tick it.

#### Three Core Responsibilities of the Scheduler Coordinator:
1. **Dynamic Shard Assignment & Load Balancing**: Evenly balances the ~960,000 logical database shards across the physical Scheduler Node fleet using consistent hashing and load-aware bin packing, enforcing Availability Zone anti-affinity (governed dynamically by the **Shard Management Configuration Plane**, [Section 8.9](#89-shard-management-configuration-plane--dynamic-policy-distribution)).
2. **Health Monitoring & Auto-Failover**: Monitors physical scheduler nodes via high-frequency heartbeats (500ms). If a scheduler host misses 3 consecutive heartbeats (1.5s), Scheduler Coordinator instantly reassigns its orphan shards to healthy standby scheduler nodes.
3. **Split-Brain Defense via Monotonic Fencing Tokens**: When assigning a shard to a new node, Scheduler Coordinator increments that shard's **Fencing Token** (e.g., `Gen = 101 -> 102`). If an old node was merely paused by a transient network hiccup, any late dispatches or database queries it attempts are immediately rejected by downstream Kafka headers and storage checks due to the stale fencing token.

---

#### 8.3.1. Shard Allocation Protocol via Monotonic Fencing Tokens (Zero Missed & Zero Overlapped Shards)

To eliminate distributed scheduling hazards (duplicate dispatches, split-brain dual leaders, and orphaned shards), the **Scheduler Coordinator** control plane enforces strict mathematical invariants and a two-phase transactional lease protocol:

1. **The Two-Phase Allocation Protocol (Monotonic Fencing Handshake)**:
   When Scheduler Coordinator assigns or transfers a logical shard ($\text{ShardID}$) to a target compute host (**Scheduler Node B**):
   * **Step 1: Monotonic Generation Bump**: The Raft Consensus Leader increments the shard's monotonic fencing token:
     $$\tau_{\text{new}} = \tau_{\text{prev}} + 1 \quad (\text{e.g. } 101 \to 102)$$
   * **Step 2: Replicated Raft Log Commit**: The assignment tuple $\langle \text{ShardID}, \text{Node B}, \tau_{\text{new}} \rangle$ is committed across a quorum of Zonal Coordinator Raft nodes.
   * **Step 3: Storage-Level Conditional CAS Lease Barrier**:
     Before Node B scans ScyllaDB or ticks its timing wheel, it acquires the distributed lease in Redis/ScyllaDB using an atomic Compare-And-Swap (CAS) condition:
     ```sql
     -- ScyllaDB Lightweight Transaction (Paxos LWT) Lease Acquisition
     UPDATE async_tier_global.shard_leases 
     SET active_node = 'node-b', fencing_token = 102, lease_expires_at = toTimestamp(now()) + 3000
     WHERE shard_id = 'payments-service:2026-11-15-14:42'
     IF fencing_token < 102;
     ```
   * **Step 4: Timing Wheel Activation & Acknowledgment**:
     Only upon receiving confirmation that `[applied] == true` does Node B initialize its in-memory Hierarchical Timing Wheel cursors for that shard and return `ShardAssignedAck` to Scheduler Coordinator.
   * **Step 5: Fencing Token Propagation**: Every task dispatched by Node B carries $\tau = 102$ in its Kafka record header (`x-shard-fencing-token: 102`). Downstream consumers and Redis deduplication barriers reject any message with $\tau < 102$.

2. **Guarantee 1: Completeness Invariant (Why No Shards Are Ever Missed)**:
   * **Continuous Circular Ring Partitioning**: Total logical shard space $\mathcal{S} = \{0, 1, \dots, S-1\}$ (e.g. 960,000 active logical shards) is mapped across a continuous circular hash ring $[0, 2^{64}-1]$ or contiguous range-partitioned blocks.
   * **Mathematical Completeness Proof**:
     Let $\text{Range}(\text{Node}_k) = [R_{k-1}, R_k)$ be the ownership arc for node $k$. Since the union of all arcs forms the entire continuous closed ring:
     $$\bigcup_{k=1}^M \text{Range}(\text{Node}_k) = [0, 2^{64}-1] \implies \bigcup_{k=1}^M \text{AssignedShards}(\text{Node}_k) \equiv \mathcal{S}_{\text{active}}$$
     There are zero unmapped segments or gaps in the ring. Every shard ID hashes to a coordinate that falls strictly within the ownership boundary of exactly one primary scheduler node.
   * **10-Second Continuous Raft Audit Loop**:
     The Scheduler Coordinator leader runs a periodic background reconciliation loop every 10s. It computes the set difference:
     $$\mathcal{S}_{\text{orphan}} = \mathcal{S}_{\text{active}} \setminus \bigcup_{k=1}^M \text{AssignedShards}(\text{Node}_k)$$
     If $|\mathcal{S}_{\text{orphan}}| > 0$ (such as during cascading node reboots or network reshuffling), the orphan shards are immediately assigned to healthy nodes via priority bin-packing before any execution deadline can elapse.

3. **Guarantee 2: Disjointness Invariant (Why No Two Nodes Can Simultaneously Own the Same Shard)**:
   * **Strict Mutual Exclusion**:
     $$\text{AssignedShards}(\text{Node}_i) \cap \text{AssignedShards}(\text{Node}_j) = \emptyset \quad (\forall i \neq j)$$
   * **Hardware Watchdog Self-Termination**:
     Scheduler node leases are strictly time-bounded to 1500ms. If a node experiences network isolation or a stop-the-world JVM pause and misses heartbeats for 1500ms, its internal Linux raw monotonic clock timer (`CLOCK_MONOTONIC_RAW`) trips. The node immediately halts its Loader Engine and unlinks its in-memory Timing Wheels *before* Scheduler Coordinator can grant lease $\tau = 102$ to Node B.
   * **Downstream Fencing Barrier Defense**:
     Even in the worst-case scenario where Node A awakens after a pause and attempts to dispatch tasks with its stale lease ($\tau = 101$), downstream Kafka ingestion interceptors and Redis idempotency scripts enforce:
     $$\text{assert}(\tau_{\text{msg}} \ge \tau_{\text{current}})$$
     Because Node B has already established $\tau = 102$ as the active generation, Node A's stale dispatches are immediately rejected with `FencedLeaderEpochException` (HTTP 412 / gRPC `FAILED_PRECONDITION`), preventing duplicate task execution.

![Scheduler Coordinator Shard Allocation Protocol & Split-Brain Fencing Invariants](assets/shard_allocation_and_fencing_token_protocol.png)

---
### 8.4. Comprehensive Fencing Token Architecture: Multi-Tier Use Cases & Invariants

In distributed systems, the combination of asynchronous networks, JVM garbage collection pauses, hypervisor CPU throttling, and physical hardware faults means **a node can never know with 100% certainty if it is still alive or considered dead by the cluster**. A simple lease or timeout is insufficient because a paused node may wake up after its lease expired and perform destructive writes (the classic Martin Kleppmann fencing problem).

To achieve absolute linearizability and zero duplicate dispatches at 10+ billion scale, our architecture employs **Monotonic Fencing Tokens ($Gen$)** across four distinct distributed execution layers:

![4-Tier Distributed Fencing Token Enforcement Matrix](assets/fencing_token_multi_tier_enforcement.png)

---

#### 8.4.1. Use Case 1: Compute Tier Shard Ownership & Zombie Host Suppression
* **The Hazard**: Scheduler Node A holds Shard 42 (token `101`). It enters a 4-second kernel freeze or major GC pause. Scheduler Coordinator detects 3 missed heartbeats ($1.5s$), declares Node A dead, and reassigns Shard 42 to **Scheduler Node B** with bumped token `102`. At $T=4.1s$, Node A unfreezes, unaware that time elapsed, and attempts to tick its timing wheel and emit tasks.
* **The Enforcement**:
  1. Every dispatch envelope emitted by Node A carries `shard_fencing_token = 101`.
  2. Downstream dispatch brokers and worker routers track the active generation (`102`).
  3. When Node A attempts to emit, downstream interceptors check `101 < 102` and instantly discard Node A's messages.
  4. Node A's internal watchdog detects heartbeat lease rejection, immediately halting its Loader Engine and purging in-memory timing wheels.

---

#### 8.4.2. Use Case 2: Storage Checkpoint & Watermark Rollback Prevention (ScyllaDB `2026.2` Strongly Consistent Tables)
* **The Hazard**: Scheduler nodes periodically commit their progress watermark to ScyllaDB (`scheduler_strong.shard_progress`). If Node A experiences network buffering right before crashing, its stale checkpoint write (`last_dispatched_watermark_ms = 14:02:10`) might arrive at ScyllaDB *after* Node B has already taken over, rehydrated, and committed a newer watermark (`14:02:25`). If written unchecked, Node A's delayed write would roll back the shard's progress, causing catastrophic duplicate re-fetching during future recoveries.
* **The Enforcement**:
  `scheduler_strong.shard_leases` and `scheduler_strong.shard_progress` reside in our **ScyllaDB `2026.2` Strongly Consistent Keyspace (`consistency = 'global'`, Per-Tablet Raft Groups)** rather than legacy multi-RTT Paxos LWTs. Every read and write flows linearly through the tablet's elected Raft leader across the region's 3 AZs (`2/3` majority, 1 RTT `< 1.5ms`). Before advancing a watermark or shard lease, the writer verifies monotonic `lease_fencing_token` against the linearizable Raft state — rejecting any stale token (`101 < 102`) without multi-phase Paxos storms.

* **Scheduler Coordinator's Critical Architectural Dependency on ScyllaDB**:
  In our architecture, **Scheduler Coordinator and its Scheduler fleet fundamentally depend on ScyllaDB (`scheduler_strong`) as the durable linearizable source of truth** across three mission-critical operational surfaces:
  1. **Authoritative Shard Lease Registry (`scheduler_strong.shard_leases`)**:
     * Scheduler Coordinator persists active compute node assignments, lease states, and monotonic fencing tokens directly into `scheduler_strong.shard_leases` (Per-Tablet Raft).
     * When Scheduler Coordinator boots or elects a new leader via regional 3-AZ **`etcd` Raft**, it hydrates the global shard topology directly from `scheduler_strong.shard_leases` and pushes Envoy Delta-xDS (`:18000`).
  2. **High-Frequency Watermark Checkpointing (`scheduler_strong.shard_progress`)**:
     * Active Scheduler hosts commit their dispatched progress timestamps every 500ms into `scheduler_strong.shard_progress` (linearizable Per-Tablet Raft commits).
     * This ensures progress state is durably decoupled from scheduler node volatile memory.
  3. **Crash Recovery & Fast Rehydration (< 2.0s)**:
     * When Scheduler Coordinator reassigns a shard from a crashed node to a healthy standby host (Node B), Node B queries `scheduler_strong.shard_progress` to fetch the exact millisecond watermark, scans `scheduler.scheduled_jobs` starting from that watermark, pre-filters against `scheduler-idemp-redis`, and resumes clock ticking with zero dropped or duplicate jobs.

![Scheduler Coordinator & ScyllaDB Integration: Durable Lease Registry, Watermark Checkpointing & Rollback Defense](assets/shard_manager_scylladb_watermark_checkpoint_architecture.png)

---

#### 8.4.3. Use Case 3: Worker Execution Lease & Zombie Worker Preemption
* **The Hazard**: Worker 1 consumes a job from Kafka, acquires a 10-second execution lease in Redis, and begins processing. Due to an unhandled downstream API stall or thread lock, Worker 1 takes 14 seconds. At second 10, Worker 1's lease expires. The Reaper service notices the expired lease and re-enqueues the job to Kafka. **Worker 2** picks up the task, acquires a new lease with incremented token `2`, and begins executing. At second 14, Worker 1 suddenly completes its work and attempts to record completion and trigger irreversible downstream side-effects (e.g. charging a credit card).
* **The Enforcement**:
  Worker leases in Redis store an atomic composite object containing the worker ID and monotonic lease epoch:
  ```text
  HSET job:lease:{job_id} owner "worker-2" fencing_token 2 lease_expires_at 1794751340000
  ```
  When Worker 1 attempts to commit its terminal state, Redis executes an atomic fencing comparison against the active lease. Because Worker 1's token (`1`) is strictly lower than the active lease token (`2`), Redis rejects the commit. Worker 1 detects the fencing violation, rolls back local state, and discards the execution output, completely preventing duplicate execution or stale writes.

---

#### 8.4.4. Use Case 4: Kafka Dispatch Fabric & Out-of-Order De-duplication
* **The Hazard**: During shard failovers or planned maintenance handoffs, network re-transmissions and partition consumer group rebalances can cause Kafka envelopes dispatched by the old node to be delivered to workers *after* envelopes dispatched by the new node.
* **The Enforcement**:
  Every dispatch envelope emitted to `jobs.dispatch.<tier>` includes strict fencing metadata in the Kafka message headers:

```json
{
  "job_id": "8a3d12fc-bc89-4a21-97ea-d8f9408e01b2",
  "shard_id": "payments-service:2026-11-15-14:42",
  "shard_fencing_token": 102,
  "scheduled_epoch_ms": 1794751200000,
  "dispatched_epoch_ms": 1794751200012,
  "attempt": 1
}
```
  Worker Ingress Routers maintain an in-memory high-water mark table:
  $$HighestSeenToken[ShardID] = \max(HighestSeenToken[ShardID], envelope.shard\_fencing\_token)$$
  Any inbound Kafka message where $shard\_fencing\_token < HighestSeenToken[ShardID]$ is dropped immediately at the network ingress boundary as an obsolete zombie duplicate, before waking up worker threads or hitting Redis.

---

#### 8.4.5. End-to-End Fencing Token Enforcement Matrix

| Architectural Layer | Token Variable Name | Authority That Increments Token | Store / Protocol Location | Enforcement Mechanism | Failure Mode Neutralized |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Compute Tier (Scheduler)** | `shard_fencing_token` | **Zonal Coordinator** (Raft Leader) | Shard Routing Table & Node State | Watchdog heartbeat timeout ($1.5s$) & self-revocation | Dual-leader split-brain; zombie scheduler nodes ticking wheels. |
| **Storage Tier (ScyllaDB)** | `lease_fencing_token` | **Zonal Coordinator** / Scheduler Node | `async_tier_global.shard_progress` | Paxos Lightweight Transaction (`IF lease_fencing_token <= :tok`) | Stale watermark rollbacks overwriting crash-recovery rehydration checkpoints. |
| **Dispatch Fabric (Kafka)** | `shard_fencing_token` | **Scheduler Node** (HTW Engine) | Kafka Record Headers (`jobs.dispatch.<tier>`) | Router high-water mark filter (`token >= highest_seen`) | Out-of-order Kafka deliveries and late zombie emissions. |
| **Worker Execution Tier** | `worker_lease_token` | **Redis Lease Store / Reaper** | `job:lease:{job_id}` in Redis | Atomic Lua CAS script verification | Slow worker zombie commits after lease expiration (duplicate side-effects). |

---

### 8.5. Graceful Shard Draining during Planned Maintenance

In hyperscale datacenters, planned maintenance (rolling container redeployments, kernel patching, host evacuation) occurs **1,000 times more frequently** than unpredicted physical hardware crashes. Scheduler Coordinator eliminates dispatch disruption through an authoritative **Graceful Handoff Protocol**:

![Scheduler Coordinator Graceful Handoff Protocol](assets/shard_manager_graceful_handoff.png)

#### Protocol Walkthrough:
1. **Prepare Handoff**: Scheduler Coordinator notifies Node A that Shard 42 will migrate to Node B.
2. **Stop Loader & Drain Current Second**: Node A halts its background Loader Engine and lets its 1-second timing wheel (Wheel 1) finish ticking and dispatching tasks due in the current second.
3. **Zero State Migration Overhead**: Tasks in Wheels 2, 3, and 4 (minutes, hours, days) do **not** need to be serialized across the network between Node A and Node B. Because ScyllaDB is the authoritative source of truth, Node B simply loads upcoming tasks directly from ScyllaDB using `ShardID = 42`.
4. **Fencing Token Bump**: The generation token advances (`101 -> 102`), invalidating Node A.
5. **Rehydration on Node B**: Node B's Loader Engine queries ScyllaDB for tasks maturing within the upcoming 30-minute window, populates its local Hierarchical Timing Wheel, and begins ticking with zero duplicate dispatches.

---

### 8.6. Decentralized Zonal Coordinator Hierarchy for Planet Scale

A single monolithic coordinator cannot track 960,000 shards across thousands of scheduler instances without collapsing under Raft heartbeat volume. We shard the Scheduler Coordinator itself into **Zonal Coordinators**:
* Each Availability Zone or server rack cluster runs an independent 3-node **Zonal Coordinator Raft group**.
* Each Zonal Coordinator supervises only a local subset (~50,000 shards across ~50 physical scheduler nodes).
* If a Zonal Coordinator node fails, Raft elects a successor within 500ms. If an entire Availability Zone experiences network isolation, local Zonal Coordinators continue ticking local shards autonomously without cross-region WAN dependencies.

---

---

### 8.7. Build vs. Buy Architectural Analysis: Custom Scheduler Coordinator vs. Off-the-Shelf Solutions

Modeled after **Meta's ShardManager** (SOSP 2021) and **Google's Slicer** (OSDI 2016), our Scheduler Coordinator serves strictly as a decoupled compute coordinator ($\text{ShardID} \implies \text{Active Scheduler Node}$). At 10B+ scale, monolithic streaming engines fail, whereas generic partition managers can substitute directly for our custom Raft controller:

![Architectural Trade-off Analysis: Custom Scheduler Coordinator vs. Apache Flink vs. Apache Helix](assets/shard_manager_build_vs_buy_flink_helix.png)

| Architectural Feature | Custom Scheduler Coordinator (Our Design) | Apache Flink (Streaming Timers) | Apache Helix (Off-the-Shelf Manager) | Temporal / Cadence |
| :--- | :--- | :--- | :--- | :--- |
| **Primary Architecture** | **Decoupled Compute Coordinator** | **Event Stream Engine** | **Generic Cluster Partition Manager** | **Durable Workflow Orchestrator** |
| **10B+ Timer Scale** | **Native** (ScyllaDB NVMe + 30m wheel) | **Poor** (2 TB RocksDB active timer state) | **Native** (Controls compute; storage in ScyllaDB) | **Moderate** (History DB sharding overhead) |
| **Dispatch Precision ($P99$)** | **< 20ms** | **500ms–2,500ms** (Chandy-Lamport pauses) | **< 20ms** (Same timing wheel core) | **50ms–200ms** |
| **Cold Storage Cost** | **Lowest** (Compressed NVMe SSTables) | **Highest** (All dormant timers in RocksDB) | **Lowest** (Offloaded to ScyllaDB) | **Medium** |
| **Failover SLA** | **< 2.0s** (Cursor rehydration) | **15–30m** (2 TB Savepoint restores) | **< 3.0s** (ZooKeeper/etcd lease expiry) | **< 5.0s** |
| **Recommendation** | **Recommended at 10B+/100K+ QPS** | **Avoid** (Dormant state & checkpoint stalls) | **Premier "Buy" Substitute** (`OnlineOffline` + AZ constraints) | **Use only for multi-step stateful sagas** |

*(Kubernetes `coordination.k8s.io` Lease Operators provide another lightweight "buy" option for Kubernetes-native StatefulSet deployments.)*

---

### 8.8. Shard-Aware Smart Load Balancer: Single Source of Truth Routing Architecture

Because **Band 2** (`Ephemeral Consumers`) and **Band 3** (`Ingestion Consumer Fleet`) both push live tasks into the Scheduler Node pod's unified **Hosted gRPC Service (`StageTaskBatch`)**, a standard round-robin L4/L7 load balancer would misroute requests to non-owning pods. Modeled after **Google Slicer's Clerk** (OSDI 2016) and **Meta's ShardManager xDS Router** (SOSP 2021), the **Shard-Aware Smart Load Balancer** guarantees that gRPC push traffic and the Loader Engine's Band 4 pull scans always target the **exact same Scheduler Node** for any shard range.

#### 8.8.1. What Is Envoy xDS? (Dynamic Discovery Service Protocol Explained)

![8.8.1 Envoy xDS: Delta Discovery Service Protocol (Control Plane → Data Plane)](assets/envoy_xds_delta_discovery_architecture.png)

**Envoy xDS** (short for *"x Discovery Service"*, where `x` is a wildcard for different configuration domains) is Envoy's open, gRPC-based **control-plane-to-data-plane streaming protocol** that pushes live routing and topology updates into proxy memory with **zero config reloads, zero dropped connections, and zero hot-path database lookups**:

* **The Four Core xDS APIs**:
  1. **LDS (Listener Discovery Service)**: Dynamically configures ports, TLS/mTLS certificates, and gRPC filter chains on Envoy.
  2. **RDS (Route Discovery Service)**: Pushes L7 routing rules—mapping request headers (like `x-shard-id`) to target logical clusters or shard ranges.
  3. **CDS (Cluster Discovery Service)**: Defines upstream service pools, circuit breakers, timeouts, and load-balancing policies.
  4. **EDS (Endpoint Discovery Service)**: Streams the exact live `IP:Port` + AZ locality + health status + metadata (including our monotonic fencing token $\tau$) for every backend **Unified Scheduler Node Pod**.
* **How Delta-xDS Works in Our Scheduler (`< 50ms` Push Convergence)**:
  ```text
  Scheduler Coordinator (xDS Control Plane Server)       Envoy Smart LB Proxy (Data Plane)
    │                                                           │
    │ ◄─── 1. Open Persistent Bidirectional gRPC Stream ─────── │  (DeltaDiscoveryRequest: subscribe RDS/EDS)
    │                                                           │
    │   [Zone 1 Pod crashes → Shard 42 reassigned to Node B, τ=102, committed to shard_leases]
    │                                                           │
    │ ──── 2. Push ONLY Changed Delta (Shard 42 → Node B, τ=102) ──► │  (DeltaDiscoveryResponse, < 50ms)
    │                                                           │  [Atomic lock-free RAM pointer swap in Envoy]
    │ ◄─── 3. Version ACK (version_info = v102) ─────────────── │  (or NACK on invalid config → keeps v101 safely)
    │                                                           │
    │   [Next StageTaskBatch(x-shard-id: 42) routed in < 100ns directly from Envoy RAM to Node B!]
  ```
* **Why Delta-xDS Is Essential Here**: Instead of polling a database on every RPC (which would crush ScyllaDB at 1M RPC/s) or shipping a 100 MB full cluster snapshot on every pod restart, **Delta-xDS** streams *only* the changed shard endpoints over persistent HTTP/2 gRPC streams—keeping Envoy's RAM table within `< 50ms` of the Scheduler Coordinator with built-in `ACK`/`NACK` rollback safety.

#### 1. Single Source of Truth: Persisted `shard_leases` + xDS RAM Sync
1. **Canonical Assignment & Storage (`Scheduler Coordinator` → `shard_leases`)**: Scheduler Coordinator executes its consistent-hashing and AZ-anti-affinity bin-packing algorithm to allocate contiguous shard ranges `(tenant_id, virtual_shard_id)` to physical Scheduler Node pods with monotonic fencing tokens $\tau$, and **persists this authoritative mapping** to ScyllaDB **`shard_leases`** (committed via Paxos LWT `IF fencing_token < τ` alongside the Zonal Coordinator Raft log).
2. **Exact Parity Between Loader Engine & Smart Load Balancer**:
   * **In-Process Loader Engine (Band 4 Pull)**: Reads and activates only the shards durably owned by its host in `shard_leases`.
   * **Shard-Aware Smart Load Balancer (Bands 2 & 3 Push)**: On pod startup (or reconnect), every Smart LB instance **bootstraps its local routing table directly from the exact same `shard_leases` table in ScyllaDB** (or Raft snapshot). Once warm, Scheduler Coordinator streams incremental **xDS / EDS delta updates** (`< 50ms` convergence) whenever a lease commits, backed by a 30-second background reconciliation read against `shard_leases` to heal any missed push.
3. **Zero Hot-Path DB Queries ($< 100\text{ns}$ Routing)**: Consumer pods stay 100% stateless and topology-agnostic—they attach `x-shard-id` to `StageTaskBatch()`. The Smart LB resolves `x-shard-id → {SchedulerNode_IP, τ}` purely from its local in-memory interval map in $O(1)/O(\log N)$ (`< 100ns`), stamps `x-fencing-token: τ`, and forwards the HTTP/2 gRPC stream directly to the owning Unified Scheduler Node Pod.

#### 2. Why Persisted `shard_leases` + xDS Local RAM Beats Per-Request DB Reads

| Routing Strategy | Lookup Latency | Control-Plane DB Load (at 1M RPC/s) | Consistency & Failover Behavior |
| :--- | :--- | :--- | :--- |
| **Per-Request DB Lookup (ScyllaDB / Redis on every RPC)** | $2\text{--}5\text{ms}$ added per hop | **1,000,000 reads/sec** (hot-key saturation risk) | Always fresh, but creates a synchronous DB dependency on the critical gRPC push path. |
| **Persisted `shard_leases` Bootstrap + xDS RAM Sync (Our Design)** | **$< 100\text{ns}$** (local RAM) | **0 hot-path reads/sec** (reads only on boot & 30s audit) | **Guaranteed parity** with Loader Engine (`shard_leases` source of truth) + `< 50ms` xDS failover convergence. |

#### 3. Deterministic Failover & Stale-Route Self-Correction
During the brief `< 50ms` window after Scheduler Coordinator reassigns Shard 42 from Node A ($\tau = 101$) to Node B ($\tau = 102$) and commits to `shard_leases`, an in-flight `StageTaskBatch()` RPC may still reach Node A. Node A's `Hosted gRPC Service` immediately rejects it with `FAILED_PRECONDITION: STALE_FENCING_TOKEN (current_owner = Node B, τ = 102)`. The Smart LB (or client retry interceptor) immediately updates its local entry and retries against Node B in `< 5ms`—ensuring zero misrouted tasks and zero timing wheel leakage outside Scheduler pods.

---

### 8.9. Shard Management Configuration Plane & Dynamic Policy Distribution

Operating 960,000 logical shards across thousands of Scheduler Nodes and multiple Availability Zones requires a dedicated **Configuration Management Component** decoupled from both the hot data path and Scheduler Coordinator's Raft consensus log. Rather than hardcoding shard counts, bin-packing weights, or tenant isolation rules in binaries, Scheduler Coordinator consumes versioned, validated topology policies from a **Declarative Shard Config Store**:

![Shard Management Configuration Plane & Dynamic Policy Distribution](assets/shard_manager_config_management_architecture.png)

#### 1. Four-Stage Configuration Management Pipeline
1. **Declarative GitOps Authoring & Validation**:
   * Operators and automated capacity controllers express shard topology and operational policies in versioned GitOps manifests (`config_version = vN`).
   * Before any change is promoted, the **Config Validator & Canary Rollout Controller** verifies strict safety invariants: ring completeness ($[0, 2^{64}-1]$ with zero gaps), AZ anti-affinity capacity headroom, maximum rebalance churn rate, and backward compatibility of virtual shard mappings.
2. **Versioned Distributed Config Store (`etcd` / Consul)**:
   * Validated configurations are committed atomically to a strongly consistent, watchable Config Store (`etcd` / Consul) with monotonic `config_version` revisions and staged canary rollout tags (`1 AZ → 25% → 100%`), enabling instant 1-click rollback if `rebalance_churn` or `p99_dispatch_lag` regresses.
3. **Dynamic Push Propagation to Control & Data Planes**:
   * **Zonal Coordinator Raft Groups** maintain long-lived **gRPC Watch Streams** to the Config Store. Upon receiving `vN+1`, each Zonal Coordinator leader recomputes affected shard placements, commits updated assignments to **ScyllaDB `shard_leases`** via Paxos LWT ($\tau \to \tau + 1$), streams **xDS Delta Updates** (`< 50ms`) to the **Shard-Aware Smart Load Balancer**, and pushes updated runtime policies (e.g., loader scan cadence, drain limits) to **Unified Scheduler Nodes**.
4. **Failure Isolation (Data Plane Immunity)**:
   * Every Zonal Coordinator Raft leader persists its last-known-good configuration (`config_version = vN`) as a **local immutable snapshot**. If the Config Store (`etcd` / GitOps pipeline) experiences a complete outage, Zonal Coordinators, ScyllaDB `shard_leases`, Envoy xDS Smart LBs, and Scheduler Nodes continue ticking, dispatching, and failing over uninterrupted.

#### 2. Key Dynamically Managed Scheduler Coordinator Configuration Policies

| Config Policy Parameter | Default Value | Managed Scope | Operational Purpose |
| :--- | :--- | :--- | :--- |
| `virtual_shard_count` | `64` (per tenant/hour) | Global / Per-Tenant | Controls salt fan-out for ScyllaDB partitions and hot-tenant splitting (VIP tenants can override to `256`–`1024`). |
| `max_shards_per_node` | `1,200` | Per-AZ Pool | Caps memory/CPU density per Scheduler Node; triggers autoscaling or bin-packing rebalance when breached. |
| `az_anti_affinity_policy` | `STRICT_SPREAD` | Global | Ensures primary and standby replicas for a tenant's shards never co-locate in the same physical Availability Zone. |
| `heartbeat_interval_ms` / `timeout_ms` | `500ms` / `1,500ms` | Control Plane | Tunes crash-detection sensitivity (3 missed heartbeats) vs. false-positive failover protection during network jitter. |
| `rebalance_rate_limit` | `5% fleet / min` | Per-Zonal Coordinator | Throttles planned shard migrations and graceful drains to prevent thundering-herd ScyllaDB rehydration storms. |
| `tenant_isolation_pools` | `shared` / `dedicated` | Per-Tenant | Pins noisy-neighbor or Tier-0 compliance tenants onto dedicated physical Scheduler Node pools with isolated timing wheels. |

---

## 9. Dispatch Fabric & Worker Execution Tier

At planet scale (100 Billion tasks, 15,000 registered tenants, and 1.5M QPS peak), the Worker Execution Tier functions as a **high-throughput, multi-tenant execution fabric** that completely decouples task timing and scheduling from domain-specific business execution.

![Worker Execution Tier Architecture: Self-Describing Task Envelope, Claim-Check Payload Storage, Pluggable Invocation Adapters, and Multi-Tenant Isolation](assets/worker_execution_tier_payload_dispatch_architecture.png)

### 9.1. Architectural Philosophy: Universal Generic Workers vs. Dedicated Compute Pools

At planet scale (15,000+ microservices), maintaining specialized hardcoded worker pools per job type causes massive routing overhead and cluster fragmentation. Instead, the platform uses the **Universal Generic Worker (Smart Proxy / FaaS Invoker)** pattern for 95% of workloads, paired with **Bring-Your-Own-Workers (BYOW)** for heavy compute:

![Worker Execution Tier: Universal Generic Workers vs. Dedicated Worker Pools](assets/worker_execution_routing_generic_vs_dedicated.png)

| Architectural Dimension | Pattern A: Universal Generic Workers (95% Workloads) | Pattern B: Dedicated Tenant Workers / BYOW (5% Workloads) |
| :--- | :--- | :--- |
| **Worker Specialization** | **100% Homogeneous & Generic** (Zero domain code) | **Specialized Tenant Binaries** (Custom GPU/CPU compute) |
| **Execution Mechanism** | Outbound **gRPC / HTTP Webhook / FaaS** call via `execution_target` | Dequeues from private `jobs.tenant.<tenant_id>.<activity>` topic |
| **Scheduler Routing** | **Zero routing**: any generic worker processes any task | Isolated routing per tenant cluster; heartbeat leases to Scheduler |
| **Typical Duration & Use Cases** | $5\text{ms}\text{--}30\text{s}$ I/O (emails, payment retries, webhooks) | $1\text{m}\text{--}2\text{h}$ compute (4K transcoding, ML inference, ETL) |

---

### 9.2. Hybrid Push-to-Queue Architecture
When a task timer fires in Wheel 1, how is it delivered to workers?
* **Direct RPC Push to Worker**: Fails when worker pools are saturated; leads to cascading timeouts and network backpressure stalling the timing wheel.
* **Worker Polling (Pull)**: Wastes network bandwidth and increases latency during idle periods.
* **Chosen Solution: Hybrid Push-to-Streaming-Fabric**:
  * The Scheduler pushes due tasks into a high-throughput **Apache Kafka** streaming bus.
  * Topics follow the naming convention **`jobs.dispatch.<priority_tier>`** (e.g., `jobs.dispatch.tier0`, `jobs.dispatch.tier1`, `jobs.dispatch.tier2`) and are partitioned by `(tenant_id, priority_tier)`.
  * **Orthogonality to Bands 1–4 & Where `tier0..tier2` Are Assigned**: Lead-time **Bands 1–4** govern *when* a task is staged, whereas **`priority_tier` (`tier0`, `tier1`, `tier2`)** governs *execution SLA and noisy-neighbor isolation* once due (e.g., a Band 4 job scheduled 30 days ahead for fraud alerting still dispatches to `jobs.dispatch.tier0`). Tenants receive a maximum entitled tier ceiling during onboarding ([Section 13.1](#131-multi-tier-priority-classification)). At **Envoy API Gateway ingress** (`BatchSubmitJobs` / `SubmitRecurringJob`), the client's `priority` enum (`CRITICAL`/`HIGH` $\to$ `0 / tier0`, `STANDARD` $\to$ `1 / tier1`, `BULK` $\to$ `2 / tier2`) is validated and clamped against the tenant's entitlement ceiling, stamped onto the job metadata (ScyllaDB `priority` column & Kafka headers), and preserved unchanged through dispatch.
  * Workers pull batches from Kafka at their own processing capacity.
  * If worker pools become saturated, Kafka acts as an elastic shock-absorber buffer.

### 9.3. Self-Describing Task Execution Envelope & The `execution_target` Architecture

The Worker Tier operates as a **Universal Asynchronous Function-as-a-Service (FaaS) Invoker & Smart Proxy Engine** (modeled after AWS EventBridge Scheduler, Google Cloud Tasks, and Meta Chronos).

![Universal Asynchronous FaaS Invoker & Execution Target Architecture](assets/execution_target_faas_architecture.png)

#### 9.3.1. Workers as a Universal FaaS Invoker (Decoupling When, What, and How)
Unlike legacy schedulers that compile domain libraries into bespoke worker daemons, our fleet is **100% domain-agnostic and homogeneous**, separating three orthogonal concerns:
1. **WHEN**: Timing Wheels track maturity (`scheduled_epoch_ms`).
2. **WHAT**: Opaque task parameters (`payload_descriptor`).
3. **WHERE & HOW (`execution_target`)**: An executable remote closure contract ($\text{Task} = \lambda(\text{Payload}) \xrightarrow{\text{Auth, Timeout}} \text{Target}$). Generic workers unpack `execution_target`, inject mTLS/IAM/SPIFFE auth, invoke over standard protocols, and commit terminal status (`200 OK` / `gRPC OK`) in Redis.

#### 9.3.2. Concrete `execution_target` Examples Across Enterprise Paradigms

1. **HTTP/REST Webhook** *(Monthly invoice generation)*:
   `{"invocation_type": "HTTP_WEBHOOK", "http_method": "POST", "target_endpoint": "https://billing.internal.corp/v1/invoices/generate", "auth_provider": "mtls_mesh", "timeout_ms": 30000}`
   $\rightarrow$ Dispatches over HTTP/2 + mTLS; maps `200–299` $\to$ `COMPLETED`, `429/503` $\to$ `Retry-After` backoff, `400` $\to$ DLQ.
2. **High-Performance Internal gRPC** *(Real-time payment retry)*:
   `{"invocation_type": "GRPC", "target_endpoint": "payments-auth.internal:50051", "grpc_service": "payments.v1.AuthService", "grpc_method": "AuthorizeRetry", "auth_provider": "spiffe_mesh", "timeout_ms": 2000}`
   $\rightarrow$ Multiplexes binary Protobuf over persistent HTTP/2 connections with sub-ms overhead; maps `OK`/`UNAVAILABLE`/`INVALID_ARGUMENT`.
3. **Tenant Private Queue / BYOW** *(45-minute 4K GPU video transcoding)*:
   `{"invocation_type": "TENANT_QUEUE", "target_endpoint": "kafka://brokers.corp:9092/jobs.tenant.video.render", "claim_check_uri": "s3://.../render-specs.json", "heartbeat_cadence_ms": 15000}`
   $\rightarrow$ Generic worker forwards the envelope immediately to the tenant's private Kafka topic; tenant GPU pods execute, heartbeat leases, and callback completion.
4. **Serverless / Ephemeral MicroVM** *(Untrusted Python script / AWS Lambda)*:
   `{"invocation_type": "SERVERLESS_CONTAINER", "target_endpoint": "arn:aws:lambda:us-east-1:123456:function:data-cleanser", "auth_provider": "aws_iam_role", "timeout_ms": 60000}`
   $\rightarrow$ Invokes AWS Lambda via IAM SigV4 or boots an isolated Firecracker microVM with cgroup resource caps.
5. **Cloud Event / PubSub Topic** *(Subscription lifecycle fan-out)*:
   `{"invocation_type": "EVENT_TOPIC", "target_endpoint": "eventbridge://us-east-1/corp-events", "event_schema": "com.corp.PlanExpired.v1", "auth_provider": "aws_iam_role"}`
   $\rightarrow$ Wraps payload as CloudEvents 1.0 and fans out simultaneously to downstream subscriber microservices.

#### 9.3.3. Legacy Monolithic Daemons vs. Universal FaaS Dispatchers

| Dimension | Legacy Monolithic Schedulers (Quartz, Early Celery) | Universal FaaS Dispatcher (Our Architecture) |
| :--- | :--- | :--- |
| **Worker Specialization** | **Heterogeneous**: Domain code compiled into worker pools | **100% Homogeneous**: Zero domain logic in worker binaries |
| **Onboarding & Routing** | Complex static routing + new worker pool deploys | **Instant**: Register `execution_target`; shared Kafka autoscale |
| **Isolation & Protocols** | Language-locked; rogue tasks can crash worker hosts | Network/Sandbox isolated; HTTP/2, gRPC, Lambda, Kafka |

---

#### 9.3.4. The Claim-Check Pattern for Payloads at Planet Scale
Transporting multi-megabyte payloads through Kafka brokers and in-memory timing wheels would exhaust network bandwidth and cause severe memory fragmentation. The system enforces a **two-tier payload resolution strategy**:

1. **Inline Payloads ($\le 2\text{ KB}$)**:
   * 92% of scheduled jobs (e.g. transaction IDs, user IDs, event triggers) carry small metadata payloads.
   * These are embedded directly in `payload_descriptor.inline_payload`, enabling immediate Zero-I/O execution.
2. **Claim-Check Large Payloads ($> 2\text{ KB}$ up to 100 MB+)**:
   * During client ingress, large payloads bypass Kafka and ScyllaDB and are written directly to high-throughput **Distributed Object Storage (S3 / GCS / Ceph)**.
   * The envelope carries an immutable content-addressed URI in `payload_descriptor.claim_check_uri` (e.g., `s3://scheduler-payloads/tenant-billing/2026-11-15/sha256-a1b2c3.parquet`).
   * When the worker dequeues the envelope, its local Payload Resolver streams the payload on demand, caching hot payloads on NVMe-backed local scratch disks with LRU eviction.

### 9.4. Pluggable Execution Adapters & Invocation Protocol
To execute diverse workloads across 15,000 tenants, workers run a modular **Execution Adapter Engine**. The worker inspects `execution_target.invocation_type` and dispatches the task to the designated adapter:

```
[Kafka Envelope] → [Worker Router] → [Pluggable Adapter Selection]
                                           ├── HTTP/REST Webhook Adapter (mTLS, circuit breaking)
                                           ├── gRPC Invocation Adapter (HTTP/2 binary RPC)
                                           ├── Tenant SDK Activity Adapter (delegation to private queue)
                                           └── Ephemeral Sandbox Adapter (Firecracker microVM / k8s pod)
```

1. **HTTP/REST Webhook Adapter**:
   * Invokes tenant microservice endpoints over persistent HTTP/2 connections with connection pooling and mTLS mutual authentication.
   * Injects OpenTelemetry distributed tracing headers (`traceparent`, `tracestate`) and task deadlines into HTTP request headers.
   * **Standardized Status Code Mapping**:
     * `200–299`: Task Success $→$ commits `COMPLETED` state to Redis Idempotency Barrier.
     * `429 Too Many Requests` or `503 Service Unavailable`: Downstream backpressure $→$ honors the HTTP `Retry-After` header or triggers exponential backoff with jitter.
     * `400–499` (except 429): Non-retryable client defect (e.g. malformed business payload, validation failure) $→$ immediately transitions to `FAILED` and routes to Dead-Letter Queue (DLQ) without futile retries.
     * `500, 502, 504`: Transient downstream server error $→$ schedules an automatic retry.
2. **High-Performance gRPC Execution Adapter**:
   * Executes low-latency binary Remote Procedure Calls over multiplexed HTTP/2 streams using Protocol Buffers.
   * Maps gRPC status codes (`OK`, `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INVALID_ARGUMENT`) directly into state machine transitions with sub-millisecond invocation overhead.
3. **Tenant SDK Activity Queue Adapter (Temporal / Cadence Model)**:
   * For complex, stateful, or long-running domain operations, tenants deploy their own custom worker binaries using the Scheduler SDK.
   * The generic worker acts as a lightweight forwarder, routing the task into the tenant's private task queue (`jobs.tenant.<tenant_id>.<activity_name>`).
   * The tenant's compiled binary executes the business logic in-process, reporting heartbeats and completion back to the scheduler via gRPC.
4. **Ephemeral Sandbox & Serverless Runner**:
   * For untrusted code, arbitrary batch computation, or ad-hoc data scripts.
   * Launches an ephemeral microVM (**Firecracker**) or short-lived Kubernetes Job with strict cgroup CPU/memory constraints and disabled host networking, executing the workload in total isolation before tearing down the environment.

### 9.5. Multi-Tenant Worker Isolation & Noisy Neighbor Defense
To ensure a single malfunctioning tenant cannot exhaust worker resources across the fleet, the Worker Tier enforces multi-dimensional isolation:

1. **Per-Tenant Concurrency Semaphores**:
   * Each worker node maintains atomic local semaphores enforcing `max_concurrent_tasks_per_tenant` (e.g., maximum 200 concurrent in-flight requests per tenant per host).
   * If Tenant A saturates its quota, its excess tasks remain queued in Kafka, preventing starvation of Tenant B and Tenant C.
2. **Tiered Worker Fleets (Dedicated vs. Shared)**:
   * **Tier 0 Dedicated Fleet**: High-volume, mission-critical tenants (e.g., payment billing, fraud detection) run on dedicated worker clusters with isolated CPU, memory, and network resources.
   * **Shared Multi-Tenant Fleet**: Standard tenants share an elastic worker pool governed by Weighted Fair Queuing (WFQ).
3. **Downstream Tenant Circuit Breaking**:
   * If a tenant's downstream service endpoint experiences an error rate $> 50\%$ or latency exceeds the execution deadline over a 30-second window, the worker fleet trips that tenant's circuit breaker.
   * While tripped, tasks for that tenant are placed into an elastic backoff buffer in Kafka rather than hammering the failing microservice, preserving worker sockets and thread pools.

### 9.6. The Distributed Worker Lease & Heartbeat Protocol
When a worker dequeues a task, it must secure exclusive execution rights to prevent duplicate execution across concurrent workers:

```text
# Redis Worker Lease & Heartbeat Store (scheduler-idemp-redis — Key: lease:{job_id}, TTL: 5000ms)
# Atomic acquisition with monotonic fencing token; renewed via background CAS heartbeats every 1.5s
SET lease:550e8400-e29b-41d4-a716-446655440000 "worker-node-88:10492" NX PX 5000
```

| Lease Field | Example Value | Description |
| :--- | :--- | :--- |
| **`job_id`** | `550e8400-e29b-41d4-a716-446655440000` | Universally unique task identifier |
| **`worker_id`** | `worker-prod-az1-node-0982` | Ephemeral identity of worker container/pod |
| **`lease_epoch_ms`** | `1729894800000` | Physical epoch timestamp when lease was acquired |
| **`lease_duration_ms`** | `5,000` | Lease validity duration ($5\text{ seconds}$) |
| **`heartbeat_cadence_ms`** | `1,500` | Worker renewal interval ($1.5\text{ seconds}$) |
| **`fencing_token`** | `982143` | Monotonically increasing generation number |
| **`lease_state`** | `ACQUIRED` | Active lease state (`ACQUIRED`, `EXPIRED`, `RELEASED`) |

![Distributed Worker Lease & Heartbeat Protocol](assets/worker_lease_heartbeat_protocol.png)

### 9.7. Handling Crashes, Zombies, and Poison Pills
1. **Worker Crash Detection**: If a worker node suffers a kernel panic or out-of-memory kill mid-execution, heartbeats stop. After $5\text{ seconds}$ (`LeaseTTL`), the lease expires in Redis. A dedicated **Reaper Service** scans expired leases and republishes the task to the dispatch queue.
2. **Zombie Worker Mitigation (Split-Brain)**: If a worker experiences a 15-second Stop-the-World JVM GC pause, its lease expires. The Reaper re-assigns the job to Worker B. When Worker A awakens from GC, it attempts to finalize the task. The Redis Idempotency Store rejects Worker A's write because its fencing token is obsolete (`Old Fencing Token < Current Fencing Token`).
3. **Poison Pill Containment (Circuit Breaking & Dead-Letter Queue)**: In distributed job systems, a **Poison Pill** is a permanently unprocessable or toxic task (e.g., corrupted/malformed payload, schema mismatch, deterministic unhandled exception, or OOM-inducing input) that repeatedly crashes or fails every worker that claims it. Without containment, blind redelivery traps the fleet in an infinite crash loop and stalls healthy jobs behind it in the Kafka partition. We isolate poison pills via three controls:
   * **Envelope Metadata & Fast-Fail Classification**: Every task envelope tracks `retry_count` and `error_fingerprint` (hashed exception class + stack frame). Deterministic non-retryable errors (e.g., `400 Bad Request` / deserialization failure) bypass retries and route straight to the DLQ.
   * **Exponential Jitter Backoff**: Retries follow Exponential Backoff with Full Jitter:
     $$t_{\text{retry}} = \min(t_{\text{max}}, t_{\text{base}} \times 2^{\text{retry\_count}}) \times \text{Uniform}(0.5, 1.5)$$
   * **DLQ Routing Barrier (Dedicated Kafka Topics & Isolation)**: The **Dead-Letter Queue (DLQ)** is implemented as a **separate, isolated set of Kafka topics (`jobs.dlq.<priority_tier>`, e.g., `jobs.dlq.tier0` / `tier1` / `tier2`)** with extended 14–30 day retention—physically decoupled from live `jobs.dispatch.<tier>` topics so poison pills never stall healthy worker partitions. When `retry_count >= max_retries` (default: 5), the Worker/Reaper publishes the failed envelope (plus stack trace and `error_fingerprint`) to `jobs.dlq.<priority_tier>`, writes `DEAD_LETTERED` to Redis `job:term:{tenant_id}:{job_id}`, emits `DEAD_LETTERED` to `jobs.events.lifecycle` (indexed into ClickHouse for Dashboard triage), and alerts the tenant's on-call engineer.
   * **Replaying Jobs from DLQ Back to the Active Scheduler**: Once the root cause (e.g., downstream outage or malformed schema) is fixed, operators trigger a single or bulk replay via the **Operational Console** ([Section 15.1](#151-core-operator--tenant-management-capabilities)) or Control Plane API (`ReplayDLQJobs` filtered by `job_id`, `error_fingerprint`, or time window):
     1. A stateless **DLQ Replay Service** consumes matching envelopes from `jobs.dlq.<priority_tier>` (resolving payloads $> 2\text{KB}$ from S3/Blob Claim-Check if needed).
     2. It resets `retry_count = 0`, mints a fresh replay execution token/idempotency key (preserving `parent_job_id` for lineage), and **re-submits the tasks through the standard `BatchSubmitJobs()` gRPC ingress** under a configurable **replay rate limit** (preventing thundering-herd spikes against recovering downstream services).
     3. Replayed tasks seamlessly re-enter the active 4-Band Scheduler pipeline (Band 1 for immediate execution or Bands 2–4 for staggered backoff) while logging an immutable `REPLAYED` audit event to `jobs.events.lifecycle`.

---

## 10. Execution Semantics & The End-to-End Idempotency Protocol

### 10.1. The Fallacy of Distributed "Exactly-Once" Delivery
Under the **FLP Impossibility Theorem** (Fischer, Lynch, Paterson) and the **Two Generals' Problem**, guaranteed "exactly-once delivery" across an asynchronous, unreliable network is theoretically impossible. An acknowledgment can be lost in transit even if the remote worker succeeded, forcing the scheduler to retry.

Therefore, our system guarantees:
$$\mathbf{At\text{-}Least\text{-}Once\ Delivery} + \mathbf{Idempotent\ Worker\ Execution} \equiv \mathbf{Effectively\ Exactly\text{-}Once\ Semantics}$$

### 10.2. The Distributed Idempotency Barrier

#### 10.2.1. `job_id` vs. `idempotency_key`: Who Generates Each & Why Both Are Needed

Every scheduled task carries **two distinct identifiers**—an internal **execution identifier (`job_id`)** and a business **deduplication key (`idempotency_key`)**:

| Dimension | **`job_id`** *(Execution Identity)* | **`idempotency_key`** *(Business Deduplication Key)* |
| :--- | :--- | :--- |
| **Who Generates It?** | **Server** (Envoy API Gateway mints a **UUIDv7** at `BatchSubmitJobs()` ingress; or `Recurring Projection Consumer` derives `UUIDv5(idempotency_key)` for cron jobs). Never supplied by the client. | **Client Microservice** (supplied in `BatchSubmitJobs()` before calling the server; server synthesizes a fallback hash only if omitted). |
| **Format & Size** | Fixed 16-byte server-controlled **UUIDv7** (e.g., `job_01JC90INST9921A`) — globally unique, time-ordered, unforgeable. | Arbitrary tenant-defined business string (e.g., `order_8849201-invoice`, `rec_01JC90FRD00001#1794790800000`). |
| **Scope & Lifetime** | **Globally unique forever** — used for `GetJobStatus`, `CancelJob`, `lease:{job_id}`, `cancelled:{job_id}`, ClickHouse, and 365-day S3 audit trails. | **Tenant-scoped & time-bounded** (`idemp:{tenant_id}:{idempotency_key}`, `24h–7d` TTL in `scheduler-idemp-redis`). |

**Why Can't `job_id` Serve as `idempotency_key` (and Why Not Let Clients Generate `job_id`)?**
1. **The Network Timeout Retry Paradox (Why server-generated `job_id` cannot deduplicate client retries)**: Suppose a client calls `BatchSubmitJobs()` to charge `order_8849201`. The server accepts it, mints `job_id = job_AAA`, writes it to Kafka, and sends `200 OK`—**but the TCP response drops before reaching the client**. Because the client never learned `job_AAA`, its retry arrives without a `job_id`; the server would mint a second `job_id = job_BBB` and **execute the charge twice**. A **client-generated `idempotency_key`** (`"order_8849201-charge"`) is identical across both attempts, letting the idempotency barrier suppress the duplicate.
2. **Storage Sharding, Memory & Security Safety (Why clients cannot supply `job_id` directly)**: `job_id` is our internal primary/sharding key across ScyllaDB (`job_lookup`, `hash(job_id) % 64`), Redis (`lease:{job_id}`, `cancelled:{job_id}`), and compact `128 B` Timing Wheel structs. Letting 15,000+ tenants supply arbitrary `job_id` strings would invite cross-tenant collisions, sequential-ID partition hotspots, bloated RAM keys, and key-injection risks. Keeping `job_id` as a server-minted 16-byte **UUIDv7** guarantees uniform sharding and tight memory bounds.
3. **Execution Lineage vs. Business Intent (DLQ Replays)**: When an operator replays a dead-lettered job via `ReplayDLQJobs` ([Section 9.7](#97-handling-crashes-zombies-and-poison-pills)), the scheduler mints a **fresh `job_id`** (linking `parent_job_id` for auditability) while explicitly controlling whether to rotate or enforce the `idempotency_key`. Separating execution identity (`job_id`) from business deduplication (`idempotency_key`) cleanly supports both full audit lineage and effectively-once execution.

**`idempotency_key` Generation Precedence Hierarchy** (based on workload type):

1. **One-Off Jobs (Recommended)**
   * **Who Generates `idempotency_key`**: **Client Microservice** (before calling `BatchSubmitJobs()`).
   * **Generation Formula / Format**: Domain-derived business key (e.g., `pay-auth-order_8849201-retry2`, `invoice-cust_42-2026-11`).
   * **Deduplication Scope Guaranteed**: **End-to-End** — deduplicates both client-side HTTP/gRPC submission retries *and* internal Kafka/worker redeliveries.

2. **Recurring / Cron Jobs**
   * **Who Generates `idempotency_key`**: **`Recurring Projection Consumer`** ([Section 5.2](#52-inside-the-recurring-projection-consumer-algorithm--worked-example)).
   * **Generation Formula / Format**: Deterministic `recurring_job_id + "#" + T_next` (e.g., `rec_01JC90FRD00001#1794790800000`), hashed to `job_id = UUIDv5(idemp_key)`.
   * **Deduplication Scope Guaranteed**: **End-to-End** — prevents duplicate occurrences across projection retries, broker rebalances, and Reconciler recovery.

3. **One-Off Fallback (Omitted by Client)**
   * **Who Generates `idempotency_key`**: **Envoy API Gateway** (at `BatchSubmitJobs()` ingress).
   * **Generation Formula / Format**: Synthesized `SHA256(tenant_id || job_id || scheduled_epoch_ms)`.
   * **Deduplication Scope Guaranteed**: **Post-Ingress Only** — prevents duplicate execution from internal scheduler/Kafka/worker retries, but cannot deduplicate blind client submission retries (since each blind retry receives a new `job_id`).

![Distributed Idempotency Barrier & Deduplication Pipeline](assets/idempotency_barrier_flowchart.png)

#### 10.2.2. Pipeline Walkthrough (`scheduler-idemp-redis`)
The diagram above traces how every Worker enforces effectively-once execution through the dedicated **`Redis Idempotency & Lease Store` (`scheduler-idemp-redis`)**:
1. **Dequeue (`Kafka: jobs.dispatch.<tier>`)**: A Worker pulls a task envelope containing `tenant_id`, `job_id`, and `idempotency_key`.
2. **Atomic Lua Pre-Check (`scheduler-idemp-redis`)**: Before invoking any business logic, the Worker executes a single atomic Redis Lua script checking both `idemp:{tenant_id}:{idempotency_key}` and `lease:{job_id}`:
   * **Branch A — Terminal Hit (`idemp:` == `COMPLETED` or `FAILED`)**: The task already finished on a prior attempt. The Worker immediately drops the duplicate message and commits the Kafka offset (**zero re-execution**).
   * **Branch B — Active Lease Hit (`lease:{job_id}` exists with `TTL > 0`)**: Another healthy Worker is currently executing this job. The Worker skips/NACKs the duplicate delivery without disturbing the active owner.
   * **Branch C — Miss or Expired Lease**: The Lua script atomically claims execution via `SET lease:{job_id} ... NX PX 5000` with an incremented monotonic **fencing token ($\tau$)** and hands control to the Worker's execution runtime (which renews the lease every `1.5s`).
3. **Outcome Finalization**:
   * **On Execution Failure / Timeout**: The Worker releases `lease:{job_id}`, and the Retry/Reaper path schedules exponential backoff retry (or routes to `jobs.dlq.<tier>` once `retry_count >= max_retries`).
   * **On Execution Success**: The Worker runs a CAS Lua script verifying its fencing token $\tau$ still matches `lease:{job_id}`, atomically writes both `idemp:{tenant_id}:{idempotency_key}` and co-located `job:term:{tenant_id}:{job_id}` (`TTL = 24h–7d`, tenant-configurable), deletes `lease:{job_id}`, and asynchronously emits `COMPLETED` to Kafka **`jobs.events.lifecycle`** → **ClickHouse** (**zero ScyllaDB write-backs**).

#### 10.2.3. Redis Cache Payloads in `scheduler-idemp-redis`
Two co-located key schemas in `scheduler-idemp-redis` (using Redis Cluster hash-tags `{tenant_id}` where applicable so multi-key Lua scripts execute atomically in a single slot) power the barrier:

1. **Active Execution Lease Payload** — `lease:{job_id}` (`TTL: 5000ms`, renewed every `1.5s` by Worker heartbeat):
```json
{
  "job_id": "job_01JC90INST9921A",
  "tenant_id": "fraud-detection-service",
  "worker_id": "worker-us-east-1a-088",
  "fencing_token": 10492,
  "attempt": 1,
  "acquired_at_ms": 1794790800018,
  "expires_at_ms": 1794790805018
}
```

2. **Idempotency & Terminal State Payload** — `idemp:{tenant_id}:{idempotency_key}` & `job:term:{tenant_id}:{job_id}` (`TTL: 24h–7d`, tenant-configurable):
```json
{
  "job_id": "job_01JC90INST9921A",
  "idempotency_key": "rec_01JC90FRD00001#1794790800000",
  "status": "COMPLETED",
  "worker_id": "worker-us-east-1a-088",
  "fencing_token": 10492,
  "attempt_count": 1,
  "completed_at_ms": 1794790801240,
  "result_uri": "s3://jobs-output/fraud-detection-service/job_01JC90INST9921A.json",
  "error_code": null
}
```
*Why `fencing_token` is stored in both payloads*: If a slow zombie Worker with stale token `10491` wakes up after its 5s lease expired and attempts to commit `COMPLETED`, the Lua CAS check compares `10491 != 10492` and rejects the write—guaranteeing only the authoritative lease holder can finalize terminal state.

---

---

## 11. The 4-Phase Distributed Job Cancellation Protocol

In a planet-scale asynchronous architecture, cancelling a job is non-trivial because a task transitions across multiple asynchronous tiers: in-flight on streaming networks, dormant in disk partitions, pre-staged in volatile in-memory timing wheels, or actively executing in worker thread pools. 

The following architectural diagram illustrates the authoritative 4-phase resolution lifecycle:

![The 4-Phase Distributed Job Cancellation Protocol](assets/job_cancellation_protocol.png)

Because the Edge Redis Ingress Cache has an ephemeral 10-second TTL, cancellations are resolved through an authoritative **hierarchical 4-phase lifecycle protocol** mapped to where the task currently resides:

| Phase | Job Lifecycle Window | Primary Storage Queried | Cancellation Mechanism & Resolution Protocol |
| :--- | :--- | :--- | :--- |
| **Phase 1: Immediate In-Flight Window** | $0 < t \le 10\text{s}$ post-submission (**All 4 Bands**) | **Edge Redis RAW Cache (`job:raw`) + Redis Tombstone (`cancelled:{job_id}`)** | The Cancellation Service atomically writes `SET cancelled:{job_id} "1" EX 86400` and marks `job:raw:{tenant_id}:{job_id}` as `CANCELLED`. **Band 1** (`jobs.dispatch.<tier>`) workers and **Band 2** (`jobs.staging.ephemeral`) Ephemeral Consumers check `cancelled:{job_id}` before execution/wheel injection and drop the task immediately (neither band enters Ingestion Consumers). For **Bands 3 & 4** still queued inside `jobs.ingress.buffered`, Rust Ingestion Consumers check `job:raw` / `cancelled:{job_id}` and discard them before writing to ScyllaDB (**zero disk writes**). |
| **Phase 2: Dormant Scheduled (Band 4)** | $10\text{s} < t < T_{\text{sched}} - 30\text{m}$ (**Band 4 Cold NVMe**) | **ScyllaDB (`job_lookup` → `scheduled_jobs`)** | The 10-second Edge Redis key has expired. The Cancellation Service resolves shard coordinates via `job_lookup((tenant_id, job_id))` and executes an idempotent mutation: `UPDATE async_tier_global.scheduled_jobs SET job_status = 'CANCELLED' WHERE ...`. When the Scheduler Node's In-Process Loader Engine scans this hourly partition at $T_{\text{sched}} - 30\text{m}$, it skips rows where `job_status != 'SCHEDULED'`, so the job is never loaded into RAM. |
| **Phase 3: Active Horizon & Staged Execution** | $T_{\text{sched}} - 30\text{m} \le t \le T_{\text{sched}}$ (**Bands 2, 3, or Staged Band 4**) | **Redis Tombstone Store (`cancelled:{job_id}`) + Smart LB Evict Hint** | The task is already resident in a Scheduler Node's Timing Wheel or published to `jobs.dispatch.<tier>`. The Cancellation Service sets `SET cancelled:{job_id} "1" EX 86400` in Redis (and sends a best-effort Scheduler Coordinator/Smart-LB wheel eviction hint). When a worker dequeues the job and attempts atomic lease acquisition (`SET lease:{job_id} ... NX`), it detects `cancelled:{job_id}`, aborts execution, and commits the Kafka offset. |
| **Phase 4: Post-Execution Terminal** | $t > T_{\text{sched}}$ (**All 4 Bands**) | **Redis Idempotency / Terminal Store (`job:term`, `idemp`) + ClickHouse Fallback** | The task has already finished. The Cancellation Service checks `job:term:{tenant_id}:{job_id}` / `idemp:{tenant_id}:{idempotency_key}` (falling back to ClickHouse `jobs_lifecycle_latest` if $> 7\text{d}$), finds `status = 'COMPLETED'`, and returns `gRPC FAILED_PRECONDITION` / `HTTP 409 Conflict`. |

### 11.1. Cancellation Routing & Lifecycle Decision Tree
When a client or operator invokes `CancelJob(tenant_id, job_id)` ([Section 14.3](#143-canceljob-revoke-scheduled-job)), the Cancellation API Service executes a parallel read + coordinated 4-phase revocation:
1. **Parallel Stage Discovery**: Queries `job:raw:{tenant_id}:{job_id}`, `lease:{job_id}`, and `job:term:{tenant_id}:{job_id}` in Redis alongside `job_lookup((tenant_id, job_id))` in ScyllaDB.
2. **Deterministic Revocation**:
   * **Already Terminal (`COMPLETED`)**: Immediately return `HTTP 409 Conflict` / `FAILED_PRECONDITION`.
   * **All Non-Terminal Stages**: Always set `SET cancelled:{job_id} "1" EX 86400` in Redis (blocks Band 1 Workers, Band 2 Ephemeral Consumers, and Band 3/4 in-wheel dispatches) and emit `CANCELLED` to `jobs.events.lifecycle`.
     ```text
     # Cancellation Tombstone Store (scheduler-idemp-redis — Key: cancelled:{job_id}, TTL: 24h)
     SET cancelled:550e8400-e29b-41d4-a716-446655440000 "1" EX 86400
     ```
   * **In-Flight Edge (`job:raw` present)**: Update `job:raw` to `CANCELLED` so Band 3/4 Ingestion Consumers drop before ScyllaDB write.
   * **Persisted Bands 3 & 4 (`job_lookup` hit)**: Issue CQL `UPDATE scheduled_jobs SET job_status = 'CANCELLED'`, plus a best-effort Smart-LB-routed `EvictFromWheel` RPC if $T_{\text{sched}} - \text{Now}() \le 30\text{m}$.

### 11.2. Zero Ghost Dispatches Guarantee
Under this 4-phase protocol, cancellation operates deterministically without distributed 2-phase locks or pausing timing wheel ticks:
* **No In-Memory Timing Wheel Traversal**: Trying to find and delete a task node inside 4-tier hierarchical timing wheels across hundreds of scheduler nodes would cause severe CPU overhead and lock contention. Instead, the **Phase 3 Tombstone** in Redis decouples cancellation from timing wheel progression.
* **No Kafka Topic Message Deletion**: Kafka is an immutable append-only log. The worker's pre-execution CAS check against the Redis Lease Store ensures that cancelled tasks in Kafka are silently acknowledged and discarded without executing business logic.

---

---

## 12. Multi-Availability Zone Architecture, Global Topology & Planet-Scale Time Synchronization

The following diagram illustrates the production deployment topology: a Multi-Availability Zone regional cell designed for complete zonal fault isolation, paired with asynchronous cross-region federation for global disaster recovery.

![Planet-Scale Multi-Availability Zone Architecture & Global Regional Federation](assets/multi_region_geo_topology.png)

### 12.1. The Multi-Availability Zone Design: Fault Domain Isolation within a Region
**Why Scheduling Stays Inside One Region**: A network round-trip across continents takes **70–100ms**—already $4\times$ slower than our **$20\text{ms}$ P99 dispatch target**. Because of this physical speed-of-light limit, every hot scheduling loop (ingress routing, timing wheel ticks, shard leases, and worker heartbeats) runs **strictly inside a single cloud region**, where Availability Zones sit **$< 1\text{ms}$ apart**.

Each of our **5 sovereign regions across 2 legal jurisdictions** (**US**: `us-east1`, `us-central1`, `us-west1`; **EU**: `europe-west1`, `europe-east1` — **15 Availability Zones total**) operates as a self-contained **3-Availability-Zone Cell** where every zone hosts a symmetrical slice of the full stack — so losing an entire zone is absorbed automatically with zero data loss and zero cross-region failover:



### 12.1.1. Zonal Ingress & Load Balancing (Sovereign Envoy Geo-LB, External NLB & Envoy Gateways)

![12.1.1 Zonal Ingress & Load Balancing (Multi-AZ & Data Sovereignty)](assets/zonal_1_ingress_load_balancing.png)

* **Multi-AZ Resilience**: Global Anycast DNS + **Sovereign Envoy Geo-LB** (`deploy/k8s/geo-lb/`) route client traffic strictly within the tenant's legal jurisdiction (**US pool**: `us-east1 → us-central1 → us-west1`; **EU pool**: `europe-west1 → europe-east1` — never crossing US ↔ EU). Inside each region, the External NLB performs `< 500ms` health checks and distributes traffic round-robin across stateless **Envoy API Gateway** pods and local **Dual-Redis** clusters (`envoy-rls-redis` + `scheduler-edge-redis`) deployed symmetrically across all three Availability Zones.
* **Data Sovereignty Enforcement (`HTTP 451`)**: As a hard defense-in-depth gate, `ingress-service` validates every request's residency claim against the regional cell's jurisdiction — immediately rejecting misrouted cross-border requests with **`HTTP 451 Unavailable For Legal Reasons`** *before* any payload touches Redis, Kafka, or ScyllaDB *(see [Section 12.5](#125-global-edge-routing-deep-dive-geo-dns-vs-anycast--regional-external-nlb))*.

### 12.1.2. Multi-Availability Zone Kafka Fabric (2 Physically Isolated 3-AZ KRaft Clusters per Region)

![12.1.2 Multi-AZ Kafka Fabric (Rack-Aware RF=3 & Data Sovereignty)](assets/zonal_2_kafka_rack_aware_fabric.png)

![12.1.2b Symmetrical Multi-AZ Kafka Partition Leadership Across All 3 Zones](assets/zonal_2b_kafka_symmetric_3az_leaders.png)

* **Workload Isolation via 2 Dedicated 3-AZ KRaft Clusters per Region (10 Clusters Across 5 Regions)**: To guarantee that bulk backlogs, `.deferred` retry storms, DLQ dumps, and ClickHouse OLAP streams can never evict page cache or stall sub-20ms Tier-0 dispatches, every region deploys **two physically isolated Apache Kafka `3.8` (KRaft, ZooKeeper-less) clusters** (`deploy/k8s/infra/kafka/`):
  1. **`kafka-realtime`** (`100Gi` NVMe/broker): Dedicated exclusively to `jobs.dispatch.tier0` and `jobs.staging.ephemeral`.
  2. **`kafka-bulk`** (`200Gi` NVMe/broker): Hosts the remaining 11 topics (`jobs.dispatch.tier{1,2}`, `*.deferred`, `jobs.dlq.*`, `jobs.ingress.buffered`, `jobs.recurring.project`, `jobs.events.lifecycle`).
* **Multi-AZ Resilience & KIP-392 Local-AZ Fetching**: Every broker resolves its physical AZ (`broker.rack`) via the `resolve-az-rack` `initContainer` and enables `RackAwareReplicaSelector` (**KIP-392**). With `RF=3`, `min.insync.replicas=2`, `acks=all`, and `PodDisruptionBudget` (`minAvailable: 2`), losing an entire AZ shifts only `1/3` of partition leaders in `< 500ms` with zero data loss, while `dispatch-worker` pods set `client.rack` to fetch from same-AZ ISR followers with zero cross-AZ read egress *(see [KAFKA_ARCHITECTURE.md](KAFKA_ARCHITECTURE.md))*.
* **Data Sovereignty Enforcement**: Each sovereign region runs VPC-isolated `kafka-realtime` and `kafka-bulk` clusters — task payloads for GDPR/CCPA-locked tenants never cross borders. Opt-in **MirrorMaker 2** replicates strictly within the same jurisdiction.

### 12.1.3. Rack-Aware Distributed Storage (ScyllaDB `2026.2` 3-Plane Hybrid Multi-AZ)

![12.1.3 Rack-Aware ScyllaDB Storage (Parallel Leaderless LOCAL_QUORUM & Sovereignty)](assets/zonal_3_scylladb_rack_aware_storage.png)

![12.1.3b Symmetrical Multi-AZ ScyllaDB & Multi-Region Data Sovereignty (US & EU)](assets/zonal_3b_scylladb_symmetric_3az_coordinators.png)

* **3-Plane Hybrid ScyllaDB `2026.2` Architecture (1 Independent 3-AZ Cluster per Region = 5 Clusters Total)**: Inside each region, a single 3-AZ ScyllaDB `2026.2` cluster (`scylla-0`, `scylla-1`, `scylla-2` with `GossipingPropertyFileSnitch`, `resolve-az-rack`, `100Gi` PVCs, and `minAvailable: 2` PDB) cleanly separates three planes *(see [SCYLLADB_ARCHITECTURE.md](SCYLLADB_ARCHITECTURE.md) for full read/write mechanics & why per-region clusters beat Multi-DC per jurisdiction)*:
  1. **Data Plane (`:9042` CQL, `:19042` Shard-Aware CQL — Dual Keyspaces)**:
     - **`scheduler` (Leaderless Tablets + `LOCAL_QUORUM` `W=2`/`R=2` + TWCS + CDC-compatible)**: Stores `scheduled_jobs` and `job_lookup`. Any local-AZ node coordinates writes (`1` local NVMe ACK + `1` cross-AZ ACK `< 1ms`) and reads (`1` local full-row read + `1` ~32-byte remote digest checksum).
     - **`scheduler_strong` (Per-Tablet Raft Strongly Consistent Tables, `consistency = 'global'`)**: Stores `shard_leases`, `shard_progress`, and `recurring_job_definitions`. Each tablet elects a Raft leader across the 3 local AZs, committing linearizable updates in **1 RTT (`< 1.5ms`)** without multi-phase Paxos LWT storms.
  2. **Control Plane (`:7000`/`:7001` Raft Group 0, `:10000` Local REST)**: Mandatory Raft Group 0 (`2/3` AZ majority) serializes DDL, node membership, and dynamic Tablet placement across the 3 AZs.
  3. **Management Plane (Regional `scylla-manager` `:5080`/`:5090` + Per-Pod `scylla-manager-agent` `:10001`)**: Strictly regional Management Plane automating throttled 3-AZ anti-entropy repairs, zero-downtime incremental sovereign backups directly to in-region MinIO/S3, and Prometheus metrics (`:9180` & `:5090`).
* **Data Sovereignty Enforcement**: Physically air-gapped per-region clusters (zero cross-border gossip or Raft), region-pinned `NetworkTopologyStrategy` keyspaces (`'${LOCAL_REGION}': 3`), region-bound KMS CMKs, and strictly in-region backups.

### 12.1.4. Scheduler Coordinator & 3-AZ `etcd` Raft Control Plane

![12.1.4 Scheduler Coordinator & Raft Consensus (3-AZ Control Plane & Data Sovereignty)](assets/zonal_4_mini_shard_manager_raft.png)

![12.1.4b Symmetrical Multi-AZ Scheduler Coordinator Raft Groups Across All 3 Zones](assets/zonal_4b_scheduler_coordinator_symmetric_3az_groups.png)

* **Multi-AZ Resilience (`etcd` Raft + `scheduler_strong.shard_leases` + Envoy Delta-xDS)**: Rather than implementing a custom Raft state machine inside the Coordinator, each **Zonal Coordinator** group runs 3 replicas (1 per AZ) using the regional 3-AZ **`etcd` Raft cluster** (`2/3` majority, `minAvailable: 2` PDB) for `< 500ms` leader election + push Watches, persists authoritative shard ownership & fencing tokens ($\tau \to \tau + 1$) in ScyllaDB **`scheduler_strong.shard_leases`** (Per-Tablet Raft), and streams `< 50ms` incremental **Envoy Delta-xDS (`:18000`)** updates to the Smart LB.
* **Data Sovereignty Enforcement**: Regional `etcd`, Zonal Coordinator replicas, Envoy Delta-xDS, and `scheduler_strong.shard_leases` are strictly isolated per region.

### 12.1.5. Unified Scheduler Nodes & In-Memory HTWs (Zonal Compute & Smart LB)

![12.1.5 Unified Scheduler Nodes & In-Memory HTWs (Zonal Compute & Sovereignty)](assets/zonal_5_scheduler_nodes_htw.png)

* **Compute-Only Architecture (No Primary/Secondary Cross-Zone Replication)**: Unlike the stateful storage and consensus tiers ([Sections 12.1.2–12.1.4](#1212-multi-availability-zone-kafka-fabric-rack-aware-rf3-streaming) and [Section 12.1.7](#1217-multi-availability-zone-redis-clusters-envoy-rls-redis-scheduler-edge-redis-scheduler-idemp-redis)), **Unified Scheduler Nodes are purely in-memory, compute-only processes with zero durable local disk state**—therefore they **do not** use a primary/secondary or leader/follower replication topology across Availability Zones. Replicating volatile timing-wheel RAM across zones would waste memory and cross-AZ bandwidth when the authoritative source of truth already lives durably in Multi-AZ ScyllaDB (`RF=3`) and Kafka (`RF=3`).
* **Multi-AZ Resilience**: **Unified Scheduler Node Pods** (each running Hosted gRPC `StageTaskBatch()`, the In-Process Loader Engine, and a local 4-Tier HTW) run **Active-Active** across Zones 1, 2, and 3 under Kubernetes **AZ Anti-Affinity** so no single zone hosts all shards for any tenant. Bands 2 & 3 push through the regional **Shard-Aware Smart LB (`Envoy xDS`)**, while Band 4 pulls from local-AZ ScyllaDB replicas. If Zone 1 crashes, the Scheduler Coordinator rehomes the orphaned shard ranges to surviving pods in Zones 2 and 3 (`< 2.0s`), which rebuild their volatile in-memory HTWs directly from ScyllaDB and Kafka in `< 1.5s`.
* **Data Sovereignty Enforcement**: Volatile HTW memory, xDS shard routing maps, and Loader range scans operate strictly within the regional VPC against regional ScyllaDB replicas—guaranteeing zero cross-border RAM staging or task-metadata leakage.

### 12.1.6. Multi-AZ Streaming Dispatch, Worker Fleets & `scheduler-idemp-redis`

![12.1.6 Multi-AZ Dispatch, Worker Fleets & scheduler-idemp-redis (Sovereignty)](assets/zonal_6_dispatch_worker_fleets.png)

* **Stateless Compute-Only Architecture (No Primary/Secondary Cross-Zone Replication)**: Like the Scheduler Nodes, **Worker Pool nodes (Universal Generic Workers and BYOW fleets) are purely in-memory, stateless compute executors with zero persistent local state**—therefore they **do not** use a primary/secondary or leader/follower multi-zone replication topology. Every worker pod across Zones 1, 2, and 3 is an identical, interchangeable member of its Kafka consumer group; all execution coordination (`lease:{job_id}` locks, `cancelled:{job_id}` tombstones, and terminal `idemp:` / `job:term:` barriers) is externalized to the Multi-AZ `scheduler-idemp-redis` cluster ([Section 12.1.7](#1217-multi-availability-zone-redis-clusters-envoy-rls-redis-scheduler-edge-redis-scheduler-idemp-redis)).
* **Multi-AZ Resilience**: Rack-aware dispatch topics (`jobs.dispatch.<tier>`, `RF=3`, `min.insync.replicas=2`) serve polyglot **Worker Pools** across all three Availability Zones using `client.rack` local-AZ fetching. If Zone 1 loses power mid-task, Kafka rebalances the affected partitions to surviving workers in Zones 2 and 3, while any unfinished 5s–10s worker leases in `scheduler-idemp-redis` expire and are automatically re-enqueued by the Reaper to healthy workers in Zones 2 and 3 within `< 10s`.
* **Data Sovereignty Enforcement**: Workers execute outbound gRPC/HTTP/FaaS invocations within the regional network, persist terminal keys in regional `scheduler-idemp-redis`, and stream `jobs.events.lifecycle` exclusively into regional **ClickHouse OLAP** and regional **S3/Parquet** compliance buckets (`90–365d`)—ensuring execution payloads, audit logs, and historical search records never cross sovereign borders.

### 12.1.7. Multi-Availability Zone Redis Clusters (`envoy-rls-redis`, `scheduler-edge-redis`, `scheduler-idemp-redis`)

![12.1.7 Multi-AZ Redis Clusters (RLS, Edge RAW & Idempotency/Lease — Sovereignty)](assets/zonal_7_redis_clusters_multi_az.png)

* **Workload-Isolated Cluster Topology**: Rather than sharing a single Redis deployment across incompatible latency and durability profiles, each regional cell runs **three physically isolated Redis Clusters**—so a bursty tenant rate-limit spike can never evict worker execution leases or terminal idempotency barriers:
  1. **`envoy-rls-redis`** (Rate Limiting): Stores sliding-window / token-bucket counters (`rl:*`, TTL `1s–60s`, `< 0.5ms` P99) queried by Envoy RLS filters at regional ingress.
  2. **`scheduler-edge-redis`** (Edge Read-After-Write Cache): Stores short-lived `job:raw:{tenant_id}:{job_id}` records (TTL `10s`) bridging the async window between Edge `ScheduleJob` acknowledgment and ScyllaDB persistence.
  3. **`scheduler-idemp-redis`** (Leases, Tombstones & Terminal Barriers): Stores active worker execution leases (`lease:{job_id}`, TTL `5s–10s`), Phase 3 cancellation tombstones (`cancelled:{job_id}`, TTL `24h`), and terminal idempotency barriers (`idemp:{tenant_id}:{key}`, `job:term:{tenant_id}:{job_id}`, TTL `24h–7d`).
* **Multi-AZ Resilience (Symmetrical Hash-Slot Primaries + Cross-AZ Replicas)**: Every one of the three Redis Clusters spans all 3 Availability Zones (`us-central1-a`, `us-central1-b`, `us-central1-c`) in **Redis Cluster mode** with the 16,384 CRC16 hash slots symmetrically divided across multiple shards in all three zones (`Zone 1` primaries own slots `0–5460`, `Zone 2` primaries own `5461–10922`, `Zone 3` primaries own `10923–16383`). Every primary shard replicates asynchronously (`< 1ms` intra-region) to **cross-AZ replicas** in the other two Availability Zones. If Zone 1 fails, **for each individual primary shard lost in Zone 1, the surviving Redis Cluster quorum elects exactly one cross-AZ replica** as the sole new primary in **`< 1s`** (never two primaries for the same hash-slot range); because Zone 1's `0–5460` slots are partitioned across multiple shards, those single-winner promotions are distributed evenly across Zones 2 and 3 (e.g., Shard 1A promotes in Zone 2, Shard 1B promotes in Zone 3) and clients auto-refresh via `MOVED` redirections—avoiding a single-zone hotspot while maintaining strict single-primary ownership per slot.
* **Data Sovereignty Enforcement**: All three Redis Clusters are strictly pinned inside their regional VPC (`europe-west3` for EU/GDPR, `us-central1` for US/CCPA) with **zero cross-region replication**—guaranteeing that transient payloads, cancellation tombstones, and tenant idempotency keys never leave their contractual legal boundary.
* **Design Trade-Off: Redis Sentinel vs. Redis Cluster (Why Redis Cluster Is Chosen)**:

  | Dimension | **Redis Sentinel (1 Primary + N Replicas)** | **Redis Cluster (≥3 Sharded Primaries + Cross-AZ Replicas) — Recommended** |
  | :--- | :--- | :--- |
  | **Write & RAM Scaling** | **Single primary only** — all writes bottleneck on one single-threaded Redis core (~100K ops/sec, single-node RAM ceiling). | **Horizontal sharding** — 16,384 CRC16 hash slots split across $M \ge 3$ primaries (each key still has strictly **1** primary owner), scaling linearly to millions of ops/sec and terabytes of RAM. |
  | **Failover Quorum & Minimum HA Topology** | Requires 3 separate Sentinel processes to monitor and promote a replica (min 1P + 1R + 3 Sentinels). | Built-in gossip quorum across primaries with no separate Sentinel fleet; minimum HA topology is **6 nodes (3 Primaries + 3 Cross-AZ Replicas, 2 pods/AZ)** so a majority quorum (`2 of 3` primaries) can promote a surviving follower on any primary or AZ loss. |
  | **AZ Outage Blast Radius** | If the primary's AZ dies, **100% of writes** pause until Sentinel promotes a replica. | Only **1/3 of hash slots** fail over (`< 1s`); the remaining 2/3 of shards continue serving writes uninterrupted. |
  | **Multi-Key Lua & Pipelines** | **Pro**: Arbitrary multi-key Lua scripts and `MGET` work natively without hash-tags. | **Con**: Multi-key Lua scripts require `{hash_tag}` co-location (e.g., `lease:{job_id}` + `fence:{job_id}` map to the same slot) and cluster-aware clients (`MOVED`/`ASK` slot-map refresh). |
  | **Recommendation** | Best only for small/medium workloads (`< 50K–100K ops/sec`) fitting comfortably in a single node's CPU and RAM. | **Selected for all three regional clusters (`envoy-rls-redis`, `scheduler-edge-redis`, `scheduler-idemp-redis`)**: at **1.2M+ jobs/sec**, per-job pre-flight checks, atomic Lua leases, 1.5s heartbeats, and terminal commits generate **several million Redis ops/sec**, which would immediately saturate a single-primary Sentinel node. |

### 12.2. Availability Zone Outage & Automated Self-Healing Protocol
Physical datacenters experience localized failures (utility power loss, generator failure, network switch failure, localized fiber cuts). The system treats **complete single Availability Zone loss (e.g., `Zone 1: us-central1-a` going completely dark) as a normal operational event**, requiring zero human intervention and zero cross-region failover:

![12.2 Full Availability Zone Crash: Data Retention, Traffic Rerouting & Primary Failover](assets/zone_outage_failover_and_locality_architecture.png)

#### 12.2.1. How Existing Data Is Retained With Zero Loss
Every stateful component persists committed state across **at least two physical Availability Zones** before acknowledging any client request, so losing Zone 1 instantaneously retains 100% of committed data in Zones 2 & 3:
* **Multi-AZ Kafka (`RF=3`, `min.insync.replicas=2`, `acks=all`)**: Every committed task in `jobs.dispatch.<tier>`, `jobs.staging.ephemeral`, `jobs.ingress.buffered`, and `jobs.recurring.project` is durably replicated to at least one surviving broker in Zone 2 or Zone 3 before `ACK`. Surviving ISR brokers elect new partition leaders in `< 500ms` with **zero lost messages**.
* **ScyllaDB NVMe (`RF=3`, `LOCAL_QUORUM W=2`)**: Every committed row in `scheduled_jobs`, `job_lookup`, `recurring_job_definitions`, and `shard_leases` already exists on NVMe in Zones 2 and 3. `LOCAL_QUORUM` reads and writes continue uninterrupted against `rack2` + `rack3` with **0 seconds of downtime**.
* **3-AZ Redis Clusters (`envoy-rls-redis`, `scheduler-edge-redis`, `scheduler-idemp-redis`)**: Each hash-slot primary in Zone 1 has synchronous/semi-synchronous replicas in Zones 2 and 3; when Zone 1 dies, Redis Cluster promotes surviving replicas in Zones 2 & 3 within `< 1s`, retaining active leases, cancellation tombstones, and terminal idempotency keys.
* **Zonal Coordinator Raft (`3 Peers`, 1 per AZ)**: The 2 surviving Raft peers in Zones 2 and 3 retain a `2/3` majority quorum with full shard-assignment state and zero leader-election stall.

#### 12.2.2. How New Traffic Avoids the Crashed Zone & Shifts to Healthy Zones
* **Instant Ingress Exclusion (`< 500ms`)**: The **GCP Regional External Passthrough NLB** detects Zone 1 Envoy health-check failures in `< 500ms`, immediately removes Zone 1 from its backend pool, and shifts **100% of new gRPC traffic** to healthy Envoy DaemonSets in Zones 2 and 3.
* **N+1 Pre-Provisioned Headroom & GKE Replacement**: Each zone runs at $\le 60\%$ peak utilization (N+1 headroom), so Zones 2 and 3 immediately absorb 100% of regional peak traffic without shedding load. Simultaneously, the **GKE Regional Cluster Autoscaler** provisions replacement stateless pods (Envoy, Consumers, Workers, Scheduler Nodes) in surviving Zones 2 and 3 (and in a 4th AZ such as `us-central1-f` where available) to restore full elastic headroom.
* **Smart LB (`Envoy xDS`) Rerouting (`< 50ms`)**: Zonal Coordinator reassigns Zone 1's orphaned shards to Scheduler Nodes in Zones 2 and 3 (bumping fencing tokens $\tau \to \tau + 1$) and streams incremental **xDS deltas** to the Shard-Aware Smart LB in `< 50ms`, ensuring Band 2 & Band 3 `StageTaskBatch()` RPCs never target dead Zone 1 pods.

#### 12.2.3. Inter-Zone Communication: Same-Zone Locality vs. Cross-Zone Primary Failover
* **Steady-State Rule (Prefer Same-Zone Communication)**: During normal healthy operation, every service talks to **local-AZ peers first** to minimize cross-AZ network egress costs and keep tail latency flat:
  * Zone 1 Envoy, Consumers, and Workers read from local-AZ Kafka replicas via `client.rack=us-central1-a` follower fetching.
  * Zone 1 Scheduler Loaders and API pods read from local-AZ ScyllaDB replicas (`TokenAwarePolicy` with rack-local preference) and local-AZ Redis read replicas.
* **Primary Crash Failover Rule (Seamless Cross-AZ Routing to New Primaries)**: When Zone 1 crashes (or any primary/leader hosted in Zone 1 dies), clients automatically break same-zone locality and route directly to the **newly promoted primary in Zone 2 or Zone 3** across `< 1ms` inter-AZ links:
  1. **Kafka Leaders**: New partition leaders are elected in Zone 2/3 (`< 500ms`); producers and consumers refresh broker metadata automatically and route writes/reads to the new leader.
  2. **Redis Primaries**: Replicas in Zone 2/3 promote to primary (`< 1s`); clients receive `MOVED` / cluster-slot refresh notifications and redirect lease/idempotency commands seamlessly to the new primary in Zone 2/3.
  3. **ScyllaDB Coordinators**: Queries route transparently to surviving coordinators in Zones 2 and 3, satisfying `LOCAL_QUORUM (W=2)` across `rack2` + `rack3`.
  4. **Scheduler Shard Owners & Workers**: Zonal Coordinator promotes new shard owners in Zones 2/3 (via xDS `< 50ms`) and the Reaper re-enqueues expired Zone 1 worker leases (`< 10s`) to surviving Zone 2/3 Worker pools.
* **Graceful Re-Join When Zone 1 Recovers**: When Zone 1 comes back online, Kafka ISR catch-up, ScyllaDB Hinted Handoff/Repair, and Zonal Coordinator rate-limited graceful rebalancing (`5% fleet/min`, [Section 8.9](#89-shard-management-configuration-plane--dynamic-policy-distribution)) smoothly restore 3-AZ symmetry without thundering-herd spikes.

| System Layer | Availability Zone Failure Impact (e.g., Availability Zone 1 Goes Dark) | Autonomous Mitigation & Recovery Mechanics | Recovery SLO |
| :--- | :--- | :--- | :--- |
| **Ingress Gateways** | NLB detects Availability Zone 1 health check failure in < 500ms | NLB immediately stops routing traffic to Availability Zone 1; reroutes 100% of ingress to Availability Zone 2 and Availability Zone 3. | < 1.0s |
| **Kafka Fabric** | One of three brokers becomes unreachable | Partitions whose leader was in Availability Zone 1 automatically failover to in-sync replicas (ISR) in Availability Zone 2 or Availability Zone 3. Zero data loss ($\text{min.insync.replicas}=2$). | < 500ms |
| **ScyllaDB Storage** | One of three database replicas becomes offline | `LOCAL_QUORUM` ($W=2$) continues succeeding against surviving replicas in Availability Zone 2 and Availability Zone 3 with zero write failures and zero downtime. | 0s (Zero Downtime) |
| **3-AZ Redis Clusters** | Primary hash-slots in Availability Zone 1 drop offline | Surviving replicas in Zones 2 and 3 promote to primary; clients auto-refresh cluster slot maps (`MOVED`) and continue lease/idempotency operations. | < 1.0s |
| **Zonal Coordinator** | One Raft peer in Availability Zone 1 drops offline | Surviving 2 Raft peers in Availability Zone 2 and Availability Zone 3 maintain majority quorum ($2/3$), continuing leadership without re-election pause. | 0s (Quorum Intact) |
| **Scheduler Nodes (HTW)** | Scheduler Nodes in Availability Zone 1 crash mid-tick | Zonal Coordinator detects missed heartbeats ($3 \times 500\text{ms} = 1.5\text{s}$). Zonal Coordinator increments the **Fencing Token** and reassigns Availability Zone 1's shards to healthy Scheduler Nodes in Availability Zone 2 and Availability Zone 3 (pushing xDS `< 50ms`). | < 2.0s |
| **Timing Wheel Hydration** | New scheduler nodes take over orphaned shards | **Band 2**: Ephemeral Consumers replay `Now() - 10s` from `jobs.staging.ephemeral` via Smart LB (`StageTaskBatch`). **Bands 3 & 4**: Node B's In-Process Loader Engine runs `mode = RECOVERY` scanning ScyllaDB `scheduled_jobs` from `last_dispatched_watermark_ms` to `Now() + 30m` + Redis `MGET` Pre-Filter ([Section 7.6](#76-crash-recovery-rehydration-protocol-node-failover--duplicate-prevention)). | < 1.5s |
| **Worker Pools** | Workers executing in Availability Zone 1 lose power mid-task | Unfinished tasks hold distributed leases that expire after 5s–10s. The Reaper service re-enqueues expired tasks to Kafka dispatch topics in Availability Zone 2 / Availability Zone 3. | < 10.0s |

* **Zero Cross-Region Failover Required**: Complete isolation of the fault within the local region ensures that catastrophic localized failures never trigger disruptive global cross-region failovers.

### 12.3. Global Multi-Region Federation & Disaster Recovery
While scheduling execution is strictly zonal, global enterprises require cross-continent presence, data sovereignty compliance, and catastrophe resilience:

1. **Independent Autonomous Regional Cells**:
   * Each major geographic region (US-East, EU-Central, AP-South) runs an identical, self-sufficient Multi-Availability Zone stack.
   * If a transatlantic fiber cut severs cross-continent connectivity, each regional cell continues running, scheduling, and executing local tasks with 100% autonomy.
2. **Data Sovereignty & Geo-Affinity**:
   * European tenant workloads reside in `europe-west3` (Frankfurt) to comply with GDPR requirements.
   * American tenant workloads reside in `us-central1` (Iowa) to comply with CCPA and local compliance boundaries.
3. **Asynchronous Cross-Region Replication (CDC & MirrorMaker 2)**:
   * **ScyllaDB Change Data Capture (CDC)**: Streams committed mutations asynchronously across regions over high-bandwidth cloud backbones.
   * **Kafka MirrorMaker 2**: Replicates configuration and task definition streams.
   * Asynchronous replication operates outside the critical path, shielding client ingress from WAN latency ($70\text{--}100\text{ms}$).
4. **Catastrophic Regional Disaster Recovery (Loss of Entire Region)**:
   * If all three Availability Zones in a region are physically destroyed (e.g. natural disaster), the standby region detects the failure via global health monitors.
   * Anycast DNS traffic shifts client ingress to the paired region.
   * The paired region promotes passive standby shard replicas to active status within $< 30\text{ seconds}$, picking up task execution from the latest CDC offset.

### 12.4. The Physics of Time at Planet Scale: Clock Skew Mitigation
In a distributed scheduler spanning multiple continents, **physical time is a non-monotonic illusion**. Hardware crystal oscillators drift unpredictably due to temperature fluctuations, load, and virtualization overhead. Relying on standard Network Time Protocol (NTP) can introduce clock skew between 50ms and $1,000\text{ms}$, leading to catastrophic race conditions (tasks firing prematurely or lagging behind their contractual execution window).

#### 12.4.1. Hybrid Logical Clocks (HLC) + Bounded Uncertainty (ε)
To overcome physical clock drift without requiring proprietary hardware atomic clocks in every edge datacenter, the system couples **Precision Time Protocol (PTP) / AWS Time Sync / Google TrueTime** with **Hybrid Logical Clocks (HLC)**:

1. **Physical Clock Bound**: Every scheduler node runs a daemon querying local GPS/Atomic-referenced time servers via PTP, guaranteeing a bounded maximum clock uncertainty:
   $$\text{Error Bound } \epsilon \le 1.0\text{ms}$$
2. **HLC Tuple**: Every event and task state transition is stamped with an HLC tuple:
   $$HLC(e) = (l_e, c_e)$$
   Where $l_e$ represents the physical timestamp and $c_e$ is a monotonic logical counter for events sharing the same millisecond.
3. **Execution Rule**: A task scheduled for time $T_{\text{sched}}$ is eligible for dispatch only when:
   $$\text{Node Physical Clock } t_{\text{local}} \ge T_{\text{sched}} + \epsilon$$
   This ensures that no task ever fires earlier than its intended real-world timestamp, regardless of which physical node holds the shard.

---

### 12.5. Global Edge Routing Deep Dive: Geo-DNS vs. Anycast & Regional External NLB

**Geo-DNS**, **Anycast**, and **Regional External Network Load Balancers (NLBs)** are three distinct mechanisms operating at different layers of the network stack that are frequently conflated. First, compare **Geo-DNS (DNS Layer)** against **Anycast (BGP Network Layer)** side by side:

![Geo-DNS (DNS Layer) vs. Anycast (BGP Network Layer) — How They Differ](assets/geodns_vs_anycast_comparison.png)

#### 1. Geo-DNS (DNS Resolution Layer — Regional & Sovereign Selection)
When a client resolves `api.scheduler.example.com`, the authoritative DNS server (AWS Route 53 / Cloudflare / Google Cloud DNS) returns a **different regional External NLB IP address** depending on where the query originated:

```text
Client in Tokyo
  → queries 8.8.8.8 (local DNS resolver)
  → 8.8.8.8 queries Authoritative Geo-DNS for api.scheduler.example.com
  → Geo-DNS sees resolver IP / ECS subnet is in Japan
  → returns 203.0.113.1 (APAC / regional External NLB)

Client in Frankfurt
  → queries local DNS resolver
  → Geo-DNS sees resolver IP / ECS subnet is in Germany
  → returns 198.51.100.1 (europe-west3 EU External NLB)
```

* **Three Geo-DNS Routing Strategies**:
  1. **Geolocation Routing**: Maps IP $\to$ physical country/continent using a geolocation database (e.g., `DE`/`FR` $\to$ `europe-west3`). Deterministic and ideal for **GDPR / CCPA data sovereignty** boundaries.
  2. **Latency-Based Routing**: Continuously measures real-world RTT from resolvers to each regional endpoint and returns the lowest-latency regional NLB—more accurate than pure geography when undersea fiber routes vary.
  3. **Weighted Routing**: Splits traffic across regions by percentage (e.g., `95% / 5%`) for safe regional canary rollouts, capacity draining, or gradual regional migrations.
* **Critical Nuance — Resolver IP vs. Client IP (`EDNS Client Subnet / ECS`)**:
  * Authoritative DNS servers see the **recursive resolver's IP** (such as an ISP resolver or `8.8.8.8`), not the end client's IP directly. To improve routing accuracy, **EDNS Client Subnet (ECS)** forwards the client's `/24` IPv4 (or `/56` IPv6) prefix in the DNS query.
  * Because DNS responses are cached for their TTL (`30–60s`) and VPN/corporate proxy clients can still resolve to the wrong region, **Geo-DNS is never trusted alone for compliance**: our Envoy API Gateway always enforces the tenant's signed `home_region` JWT claim before accepting any payload.

#### 2. Anycast (Network / BGP Layer L3 — Instant Nearest-Edge Routing)
Unlike Geo-DNS (which returns *different* IPs per region), **Anycast** advertises a **single IP address** from multiple geographic locations simultaneously via **BGP**. The internet's routing infrastructure automatically directs traffic to the nearest announcing edge node—**no DNS magic involved**:

```text
api.scheduler.example.com → always resolves to 104.16.0.1  (same IP everywhere)

Client in Tokyo:
  → packet destined for 104.16.0.1
  → BGP routing: Tokyo ISP's shortest path → Tokyo PoP
  → lands at Tokyo edge node

Client in Frankfurt:
  → packet destined for 104.16.0.1
  → BGP routing: Frankfurt ISP's shortest path → Frankfurt PoP
  → lands at Frankfurt edge node
```

* **How It Works in Practice**: The same IP is delivered to different physical machines purely by the L3 network layer—the exact mechanism behind Cloudflare's 300+ global PoPs and public resolvers like `1.1.1.1` / `8.8.8.8`.
* **BGP Failover**: If an edge PoP goes down, its BGP route advertisement is withdrawn. The internet reconverges and traffic automatically reroutes to the next-nearest announcing PoP (typically seconds to a few minutes depending on BGP propagation, with **zero DNS TTL caching lag**).
* **Role in Our Architecture**: Anycast powers the authoritative DNS resolvers themselves (so Geo-DNS lookups complete in `< 5ms` globally) and optionally fronts global edge TCP/TLS termination before handing off to the sovereign region's External NLB.

#### 3. Regional External NLB (Transport Layer L4 — Intra-Region Multi-AZ Distribution)
Once Geo-DNS resolves the client to a specific regional External NLB IP (e.g., `198.51.100.1` in `europe-west3` or `203.0.113.1` in `us-central1`), the **Regional External NLB** handles high-throughput L4 pass-through load balancing across the region's 3 Availability Zones:
* **Sub-Second Zonal Failover (`< 500ms`)**: Continuously probes **Envoy API Gateway** DaemonSets across Zones 1, 2, and 3; if Zone 1 loses power or network connectivity, the NLB stops routing to Zone 1 in `< 500ms` and shifts 100% of connections to Zones 2 and 3.
* **Preserves HTTP/2 & gRPC Multiplexing**: Because L4 NLBs pass connections directly to Envoy DaemonSets without L7 proxy double-hops, Envoy manages gRPC stream multiplexing, mTLS, JWT `home_region` verification, and Dual-Redis admission control at line rate.

#### 4. How All Three Layers Work Together in Practice (GCP Production Tech Stack)

For a globally distributed, low-jitter scheduling API on **Google Cloud Platform (GCP)**, all three layers compose into a strict **3-Tier Ingress Chain** with zero cross-region hops on the hot path:

```text
Tier 1 — Anycast Edge (GCP Global External LB — Premium Tier + Google Cloud Armor + GFEs)
  ├── Single Global Anycast IP advertised from 180+ Google Front End (GFE) edge PoPs via BGP (< 5ms)
  ├── Handles TLS termination, L3/L4/L7 DDoS mitigation (Cloud Armor), and HTTP/2 gRPC absorption
  └── Instant failover via BGP route withdrawal (zero DNS TTL lag)

Tier 2 — Geo-DNS to Sovereign Regional Origin Clusters (Google Cloud DNS + Regional External NLB)
  ├── Google Cloud DNS (Geolocation / Weighted Routing Policies + ECS /24) maps each tenant
  │   to its sovereign regional origin cluster:
  │     • US traffic   → us-central1 Regional External Passthrough NLB (CCPA boundary)
  │     • EU traffic   → europe-west3 Regional External Passthrough NLB (GDPR boundary)
  │     • APAC traffic → asia-northeast1 Regional External Passthrough NLB
  └── Regional External Passthrough NLB distributes L4 TCP/gRPC across Zones 1/2/3 (< 500ms AZ health drain)

Tier 3 — Regional Envoy API Gateway (GKE Regional 3-AZ Cluster — Envoy DaemonSets)
  ├── Enforces Auth, signed home_region JWT sovereignty check, rate limiting (envoy-rls-redis),
  │   priority tier clamping, and Edge RAW stamping (scheduler-edge-redis)
  ├── Routes ONLY to regional VPC services (Kafka, ScyllaDB, Smart LB, Unified Scheduler Pods) in the SAME region
  └── Zero cross-region WAN hops on the normal request path
```

![12.5 Global Edge Routing: How Anycast, Geo-DNS & Regional External NLB Work Together](assets/global_edge_geodns_anycast_nlb_architecture.png)

| Mechanism | Network Layer | GCP Production Service | IP Model | Failover Speed | Primary Responsibility in Our Scheduler |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Anycast (BGP)** | **L3 (Network / BGP)** | **GCP Premium Tier Anycast + GFEs + Cloud Armor** *(or Cloudflare)* | **1 shared IP** advertised globally from 180+ edge PoPs | Seconds (BGP withdrawal; zero DNS TTL lag) | Terminates TLS/DDoS at nearest global PoP (`< 5ms`) and accelerates DNS resolution. |
| **Geo-DNS (+ ECS)** | **L7 (DNS Resolution)** | **Google Cloud DNS** *(Geolocation / Weighted Policies + ECS)* | **Different IP per region** (`198.51.100.1` EU vs `203.0.113.1` US/APAC) | DNS TTL (`30–60s`) | Selects the **sovereign regional External NLB** (`us-central1`, `europe-west3`, `asia-northeast1`). |
| **Regional External NLB** | **L4 (Transport / TCP)** | **GCP Regional External Passthrough NLB** → **GKE 3-AZ Envoy DaemonSets** | **1 regional VIP** fronting Zones 1, 2, and 3 | **$< 500\text{ms}$** (active AZ health probes) | Distributes gRPC traffic cross-AZ to Envoy DaemonSets and drains failed zones automatically. |

---

---

## 13. Multi-Tenant Isolation, Fair Scheduling & Flow Control

With 15,000+ distinct microservices sharing the platform, a single rogue script must never starve other mission-critical services (the **Noisy Neighbor Problem**).

### 13.1. Multi-Tier Priority Classification (Per-Job Isolation Lanes)

* **Problem Solved — Eliminating Head-of-Line (HoL) Blocking & Cross-Class Starvation**: On a shared platform serving 15,000+ microservices, a sudden bulk backfill (e.g., 10M nightly invoice PDFs or video transcodes) would saturate shared dispatch queues, Scheduler emission buffers, and Worker thread pools—pushing latency-critical real-time triggers (2FA OTP SMS, fraud blocks, payment-authorization retries) far past their $P99 < 20\text{ms}$ SLA. Multi-Tier Priority Classification solves this by carving the pipeline into **physically isolated execution lanes backed by dedicated per-tier Kafka dispatch topics—`jobs.dispatch.tier0` (Mission-Critical Real-Time), `jobs.dispatch.tier1` (Standard Asynchronous), and `jobs.dispatch.tier2` (Bulk Batch / Best Effort)**—so a 10M-job burst flooding **`jobs.dispatch.tier2`** can never cause partition lag or head-of-line blocking for real-time jobs on **`jobs.dispatch.tier0`**.

  ![13.1a Eliminating Head-of-Line Blocking via Dedicated Per-Tier Kafka Topics](assets/sec13_1a_hol_blocking_vs_dedicated_kafka_topics.png)

* **Per-Job Classification (Not Per-Tenant) With Quota Clamping**: Priority tiers are assigned **per job** via the `priority_tier` field in `BatchSubmitJobs` (`TIER_0`, `TIER_1`, `TIER_2`), **not** locked at the tenant level. A single tenant (such as `payments-service` or `commerce-core`) routinely submits jobs across **all three tiers simultaneously**—for example, `Tier 0` (`jobs.dispatch.tier0`) for real-time fraud blocks, `Tier 1` (`jobs.dispatch.tier1`) for order-confirmation emails, and `Tier 2` (`jobs.dispatch.tier2`) for nightly ledger reconciliation. To prevent priority-tier abuse (e.g., a misconfigured batch script tagging millions of bulk jobs as `Tier 0`), each tenant is still bound by **per-tier quota entitlements** in the regional Config Store (`max_tier0_qps`, `max_tier1_qps`); Envoy clamps excess `Tier 0` submissions down to `Tier 1`/`Tier 2` (or rejects with `gRPC RESOURCE_EXHAUSTED`).

  ![13.1b Per-Job Priority Classification (Not Per-Tenant) & Envoy Quota Clamping](assets/sec13_1b_per_job_classification_quota_clamping.png)

| Tier | Priority Classification | Dedicated Kafka Dispatch Topic | SLA Guarantee | Resource Isolation & Preemption | Example Per-Job Use Cases (Within Any Tenant) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Tier 0** | Mission-Critical Real-Time | **`jobs.dispatch.tier0`** | $P99 < 20\text{ms}$ delay | Dedicated N+1 Worker Pool; drained first on every 1ms HTW tick | 2FA/OTP SMS, live streaming triggers, fraud blocks, payment-auth retries |
| **Tier 1** | Standard Asynchronous | **`jobs.dispatch.tier1`** | $P99 < 200\text{ms}$ delay | Fair-share Worker Pool with per-tenant concurrency caps | User emails, push notifications, webhook deliveries, feed generation |
| **Tier 2** | Bulk Batch / Best Effort | **`jobs.dispatch.tier2`** | $P99 < 5\text{s}$ delay | Elastic/spot Worker Pool; first to throttle/pause under cluster pressure | Video encoding, nightly billing/ledger jobs, big-data aggregations, DB compaction |

* **Worker Pool Provisioning Models Explained (`N+1` vs. Fair-Share vs. Elastic/Spot)**:
  * **Dedicated `N+1` Worker Pool (Tier 0)**: Here **`N`** represents the minimum number of Availability Zones (or worker capacity units) required to handle **100% of regional peak `Tier 0` load** within $P99 < 20\text{ms}$ (in our 3-AZ region, `N = 2` zones, e.g., `200` pods needed at peak). Provisioning only `N` capacity would leave zero headroom: losing 1 Availability Zone (or draining nodes during a deploy) would immediately overload surviving pods and breach the `20ms` SLA during the `1–3 minutes` Kubernetes takes to spin up replacement VMs. Provisioning **`N+1` (`3` zones / `300` pods, keeping steady-state utilization $\le 66\%$ per AZ)** guarantees that an entire zone outage is absorbed **instantaneously with zero autoscaler wait and zero SLA breach**. **Per-Tenant Concurrency & Bounded Borrowing Inside Tier 0**: Because multiple mission-critical tenants (`payments-service`, `auth-otp`, `fraud-engine`) share this `Tier 0` fleet, each worker pod enforces a hard per-tenant concurrency semaphore (`max_inflight_per_tenant`, default `20%` of pod slots, e.g., `100` of `500`). Just like Tier 1, an active Tier 0 tenant can **borrow idle slots from quiet Tier 0 peers up to its `20%` per-pod cap**, while `N+1` headroom keeps steady-state utilization $\le 66\%$ so borrowing never threatens $P99 < 20\text{ms}$; ultra-high-volume anchor Tier 0 tenants can additionally be pinned to dedicated Kafka partitions with higher `etcd`-configured per-pod caps so their baseline execution capacity is never contested.
  * **Fair-Share Worker Pool (Tier 1)**: A shared multi-tenant fleet where all `Tier 1` tenants share the same underlying compute pool under **work-conserving Weighted Fair Queuing (WFQ)** and a **hard per-pod concurrency semaphore (`max_inflight_per_tenant`, default `20%` per pod)**. Rather than carving the fleet into static, hard-walled silos per tenant (where idle tenants leave servers sitting unused), work-conserving Fair-Share lets active tenants **temporarily borrow unused capacity when peer tenants are quiet**—for example, in a `1,000`-slot pool shared by 10 equal tenants (`100` guaranteed slots each), if 8 tenants are idle, the 2 active tenants can burst above their `10%` guaranteed share up to the **`20%` hard per-pod ceiling** (`200` slots/pod) instead of leaving `800` slots wasted. **Why `20%` is a hard per-pod cap (not a soft limit)**: because an already-running HTTP/gRPC call cannot be preempted mid-flight, capping any single tenant at `20%` per pod guarantees `80%` of sockets/threads stay immediately available the instant idle tenants wake up (with excess jobs deflected to `jobs.dispatch.tier1.deferred`), while heavyweight tenants moved onto dedicated partitions can have their cap dynamically raised via `etcd` up to `100%` without restarting pods.
  * **Elastic / Spot Worker Pool (Tier 2)**: Combines two cost-optimization strategies ideal for delay-tolerant bulk jobs ($P99 < 5\text{s}$):
    1. **Elastic Autoscaling**: Scales pods dynamically from near-zero during quiet periods up to thousands during nightly batch spikes via Kubernetes HPA/KEDA driven by `jobs.dispatch.tier2` Kafka lag.
    2. **Spot / Preemptible VMs**: Runs on surplus cloud datacenter VMs (GCP Spot VMs / AWS EC2 Spot Instances) at a **60–90% compute discount**. Because the cloud provider can reclaim a Spot VM with `30s` notice (`SIGTERM`), our stateless, idempotent workers drain/commit completed offsets cleanly on shutdown and rely on the `5s` Redis lease expiry + Reaper to re-execute any interrupted task on a surviving pod.

* **Where Priority Tiers Are Implemented Across the Stack**:

![13.1 Multi-Tier Priority Classification: Per-Job Isolation Lanes Across the Stack](assets/sec13_1_priority_tiers_end_to_end_lanes.png)

| Stack Layer | Component | Exact Tier Enforcement Mechanism |
| :--- | :--- | :--- |
| **1. Edge Admission** | **Envoy API Gateway** + `envoy-rls-redis` | Reads per-job `priority_tier` on `BatchSubmitJobs`, checks the tenant's per-tier quota bucket (`rl:{tenant_id}:{tier}`), and clamps excess `Tier 0` traffic or returns `HTTP 429` / `RESOURCE_EXHAUSTED`. |
| **2. Persistence & Scheduling** | **ScyllaDB** (`scheduled_jobs`) + **Unified Scheduler Nodes** (HTW) | Persists `priority_tier` on each job row and staging event. Inside each Scheduler Node, the **In-Process Dispatcher** maintains priority-ordered emission queues—draining `Tier 0` before `Tier 1` and `Tier 2` on every 1ms wheel tick so real-time tasks never queue behind bulk emissions. |
| **3. Streaming Dispatch** | **Multi-AZ Kafka** (**`jobs.dispatch.tier0`**, **`jobs.dispatch.tier1`**, **`jobs.dispatch.tier2`**) | Routes each tier to its own **physically separate Kafka topic** (`jobs.dispatch.tier0` for real-time, `jobs.dispatch.tier1` for standard async, `jobs.dispatch.tier2` for bulk batch) with independent partition counts, retention, and consumer-lag SLO alerts—eliminating partition-level head-of-line blocking across tiers. |
| **4. Execution Fleets** | **Worker Pools** (Dedicated vs. Fair-Share vs. Spot) | **`jobs.dispatch.tier0`** is consumed by dedicated, N+1 over-provisioned K8s node pools with guaranteed CPU/memory QoS; **`jobs.dispatch.tier1`** runs on shared fair-share pools with `max_inflight_per_tenant` semaphores; **`jobs.dispatch.tier2`** runs on elastic/preemptible pools that throttle (`pause()`/`resume()`) first under load. |

### 13.2. Dominant Resource Fairness (DRF) & Weighted Fair Queuing (WFQ)
Because workers pull asynchronously from Kafka (`jobs.dispatch.<priority_tier>`) rather than sitting behind a centralized Kafka-to-Worker dispatcher service, **Weighted Fair Queuing (WFQ)** and **Dominant Resource Fairness (DRF)** are enforced cooperatively at **three exact enforcement points**:
1. **Upstream — Scheduler Node Emission (Timing Wheel → Per-Tenant WFQ Deferral Queue → Kafka)**: Each tenant $i$ has an assigned weight $w_i$. When downstream Kafka dispatch consumer lag rises (fed back via Prometheus/lag telemetry), the **Scheduler Node's in-process Dispatcher module** enforces each tenant's fair capacity share $C_i$:
   $$\text{Effective Dispatch Rate}_i = \min\left(R_{\text{demand}, i},\ \frac{w_i}{\sum_j w_j} \times R_{\text{total\_capacity}}\right)$$

   ![13.2a Upstream WFQ Flow Control: Timing Wheel → Per-Tenant Deferral Queue → Kafka](assets/sec13_2_upstream_wfq_deferral_queue.png)

   * **Where Excess Tasks Are Held (Without Stalling the Timing Wheel)**: The 1ms Timing Wheel clock **never pauses**—on tick $t$, it pops the expired bucket in $O(1)$ and advances immediately to $t + 1\text{ms}$ so `Tier 0` and well-behaved tenants experience zero jitter. Tasks exceeding noisy tenant $i$'s current tick token budget are moved into a **bounded, per-tenant in-memory WFQ Deferral Queue** (FIFO ring buffer inside the Scheduler Node's In-Process Dispatcher) and drained smoothly as tenant $i$'s WFQ tokens replenish every 10ms–50ms.
   * **Crash-Safety & Anti-OOM Bounds**: While tasks remain in a tenant's in-memory WFQ Deferral Queue, the shard's `last_dispatched_watermark_ms` **does not advance past the oldest un-emitted task**—so if the Scheduler Node crashes, the replacement node rehydrates those tasks cleanly from ScyllaDB/Kafka ([Section 7.6](#76-crash-recovery-rehydration-protocol-node-failover--duplicate-prevention)). To prevent OOM under sustained floods, each tenant's Deferral Queue is hard-capped (e.g., `64 MB`); once full, the In-Process Loader pauses Band 4 prefetches for that tenant (leaving backlog durably on ScyllaDB NVMe) and Band 2/3 Staging Consumers apply backpressure via Kafka `pause()`.
2. **Downstream — Worker Consumer Pull, Concurrency Caps & Non-OOM `pause()` / `resume()` Flow Control (Kafka → Worker Execution)**: Workers consume from isolated priority-tier topics (`jobs.dispatch.tier0`, `jobs.dispatch.tier1`, `jobs.dispatch.tier2`) and enforce both a worker-wide in-flight cap (`max_inflight_per_worker`) and per-tenant execution semaphores (`max_inflight_per_tenant`):
   * **How `pause()` / `resume()` Prevents Worker Client OOM (Without Rebalance Storms)**: Workers cap memory deterministically via `max.poll.records`, `fetch.max.bytes`, and `max_inflight_per_worker`. When a worker's global thread pool (or a dedicated-partition tenant's semaphore) reaches its high watermark, the worker calls `consumer.pause(partitions)` **while continuing to invoke `consumer.poll()` on its heartbeat loop**. On paused partitions, `poll()` returns **0 records**—so **zero new bytes enter worker RAM (preventing client OOM)** and excess messages remain durably on Kafka broker NVMe, while background heartbeats keep the consumer alive (`max.poll.interval.ms` is never breached, preventing rebalance storms). Once in-flight tasks drain below a **low-watermark hysteresis threshold** (e.g., `70%`), the worker calls `consumer.resume(partitions)` to avoid thrashing.

     ![13.2b-1 How pause() / resume() Prevents Worker Client OOM & Rebalance Storms](assets/sec13_2b1_worker_pause_resume_anti_oom.png)

   * **How Slow Tenants Are Isolated Without Impacting Other Tenants**: Because Kafka's `pause()` operates at **partition granularity**, pausing a shared multi-tenant partition for one slow tenant would block healthy tenants sharing that same partition. We prevent cross-tenant head-of-line blocking with a two-tier strategy:

     ![13.2b-2 Cross-Tenant Isolation: Shared-Partition Deferral vs. Dedicated-Partition Pause](assets/sec13_2b2_slow_tenant_partition_isolation.png)

     1. **Shared Partitions (Small/Medium Tenants) — Non-Blocking Deferral**: Workers **never** `pause()` a shared partition for a single tenant. If Tenant A hits `max_inflight_per_tenant` on a shared partition, the worker immediately redirects Tenant A's excess task to a bounded per-tier deferral topic (`jobs.dispatch.tier<N>.deferred`) and commits the shared offset—keeping worker RAM flat and allowing healthy Tenants B/C on the same partition to execute with **0ms added delay**.
     2. **Dedicated Partitions (High-Volume / Noisy Tenants) — Direct `pause()` / `resume()`**: Heavyweight tenants—or any tenant flagged as noisy by telemetry—are isolated onto **dedicated Kafka partitions**. Because those partitions carry only that tenant's traffic, `consumer.pause(tenant_partitions)` / `consumer.resume(tenant_partitions)` exerts pure broker-side backpressure with **zero worker OOM risk** and **zero impact on any other tenant**.
3. **Ingress Hard Limits**: Envoy API Gateways enforce hard ingress quotas using a **Distributed Sliding Window Token Bucket** (`envoy-rls-redis`). Excess requests receive `HTTP 429 Too Many Requests` / `gRPC RESOURCE_EXHAUSTED` with a `Retry-After` header.

   ![13.2c Ingress Hard Limits: Envoy Distributed Sliding-Window Token Bucket](assets/sec13_2_ingress_hard_limits_envoy_rls.png)

---

---

## 14. Core API Specification (gRPC Ingress) & Multi-Zone Storage Read-Path Implementation

The Distributed Job Scheduler exposes a high-throughput, strongly-typed **gRPC** interface for external microservices and clients to schedule, inspect, and cancel jobs. All payloads use Protocol Buffers serialization over HTTP/2. The primary submission model is **vectorized batch submission** (`BatchSubmitJobs`), which handles both individual task submissions (batch of 1) and bulk ingestion in a single network round-trip.

---

### 14.1 `BatchSubmitJobs` (Vectorized Submission)
* **gRPC Method**: `rpc BatchSubmitJobs(BatchSubmitJobsRequest) returns (BatchSubmitJobsResponse)`
* **Description**: Submits one or more tasks (up to 1,000 tasks per batch) atomically in a single network round-trip for maximum throughput and efficiency. Single-task submissions are simply submitted as a batch containing a single item.

![BatchSubmitJobs (gRPC) — Vectorized Ingress & Storage Flow](assets/api_batch_submit_jobs_flow.png)

**Sample Request Payload**:
```json
{
  "tenant_id": "payments-service",
  "jobs": [
    {
      "idempotency_key": "pay-auth-retry-20261114-8849",
      "job_type": "payment.authorization.retry",
      "scheduled_epoch_ms": 1794500000000,
      "priority": "HIGH",
      "payload": {
        "account_id": "acc_8849201",
        "amount_cents": 4999,
        "currency": "USD",
        "gateway_attempt": 2
      },
      "timeout_seconds": 60,
      "retry_policy": {
        "max_attempts": 5,
        "initial_backoff_ms": 1000,
        "max_backoff_ms": 30000,
        "backoff_multiplier": 2.0
      }
    }
  ]
}
```

**Sample Response Payload**:
```json
{
  "total_submitted": 1,
  "results": [
    {
      "idempotency_key": "pay-auth-retry-20261114-8849",
      "job_id": "job_01JC88XZ9R44M8A1E7PZ800000",
      "status": "SCHEDULED",
      "assigned_shard_id": "payments-service:2026-11-14-15:42",
      "scheduled_epoch_ms": 1794500000000,
      "is_duplicate": false
    }
  ]
}
```

#### `job_id` Generation: Regular Jobs (UUIDv7) vs. Recurring Child Jobs (UUIDv5)

External clients **never** generate or supply `job_id`—they only supply `idempotency_key`. The backend owns `job_id` generation using two distinct UUID strategies depending on the job origin:

| Dimension | Regular (One-Off) Job | Recurring Child Job (Cron / Interval) |
| :--- | :--- | :--- |
| **Caller & Endpoint** | External client → Public `/v1/jobs/batchSubmit` (`submit_public_batch`) | Internal `recurring-engine` → Cluster-internal `/internal/v1/jobs/batchSubmit` (`submit_batch`) |
| **Who Generates `job_id`** | **Ingress Service** (server-minted). Any client-supplied `job_id` or `parent_job_id` is stripped unconditionally at the public boundary. | **`recurring-engine`** before calling internal ingress, paired with `parent_job_id = recurring_job_id`. |
| **UUID Format** | **UUIDv7** (`job_<uuidv7>`) — millisecond-timestamp-ordered + random entropy. | **Deterministic UUIDv5** (`job_<uuidv5>`) hashed from `recurring_job_id + "#" + next_run_epoch_ms`. |
| **Why This Format?** | Prevents shard-skew attacks, eliminates cross-tenant ID collisions, and preserves B-tree/SSTable time locality in ScyllaDB & ClickHouse. | Guarantees that if two `recurring-engine` pods (or the 30s stall reconciler) project the same cron occurrence concurrently, both compute the **exact same `job_id`**, ensuring zero duplicate child executions. |
| **Retry Deduplication** | Edge Redis atomic Lua `SET NX` maps `(tenant_id, idempotency_key)` → the original server-minted UUIDv7 (`24h` TTL). | Deterministic `idempotency_key = recurring_job_id#T_next` + deterministic UUIDv5 converges on the exact same `job_id` even if Edge Redis was flushed or failed over. |

**Multi-Zone (3-AZ) Service Implementation & Storage Access**:
1. **Sovereign Geo-Routing & Zonal Admission (`Anycast DNS → External NLB → Local-AZ Envoy`)**: Anycast Geo-DNS pins clients to their sovereign region (`europe-west3` or `us-central1`); the regional External NLB distributes gRPC calls across healthy **Envoy API Gateway** DaemonSets in Zones 1, 2, and 3 (`< 500ms` automatic zone drain on failure). Envoy validates the tenant's `home_region` JWT claim before touching any cache or broker.
2. **3-AZ Quota & Priority Clamping Read (`envoy-rls-redis` + Tenant Policy Cache)**: Synchronous Lua check on `rl:{tenant_id}:{tier}:{window_epoch_sec}` (`< 0.5ms` across `< 1ms` inter-AZ links), mapping `priority` (`CRITICAL`/`HIGH` $\to$ `tier0`, `STANDARD` $\to$ `tier1`, `BULK` $\to$ `tier2`) and clamping it against the tenant's entitled tier ceiling ([Section 13.1](#131-multi-tier-priority-classification)).
3. **3-AZ Pre-Ingress Dedup Read (`scheduler-idemp-redis`)**: Optional pipelined `MGET idemp:{tenant_id}:{idempotency_key}` against the regional 3-AZ Redis cluster returns `is_duplicate: true` immediately if an identical retry already completed.
4. **Edge RAW Write + Rack-Aware Multi-AZ Kafka Emit**: Writes `job:raw:{tenant_id}:{job_id}` (`10s TTL`) to 3-AZ `scheduler-edge-redis`, publishes with `acks=all` to rack-aware regional Kafka (`RF=3`, `min.insync.replicas=2` across Zones 1/2/3)—routing to `jobs.dispatch.<tier>` (Band 1), `jobs.staging.ephemeral` (Band 2), or `jobs.ingress.buffered` (Bands 3 & 4, committed to 3-AZ ScyllaDB with `LOCAL_QUORUM W=2`)—and emits `SUBMITTED` to regional `jobs.events.lifecycle` for regional ClickHouse indexing.
5. **Band 1 Recurring Baton-Pass Emit**: Because **Band 1 ($\Delta t \le 1\text{s}$)** bypasses the Unified Scheduler Node and Timing Wheel completely, whenever `BatchSubmitJobs()` dispatches a Band 1 task with a non-null `parent_recurring_job_id`, it **directly emits `(tenant_id, parent_recurring_job_id, scheduled_epoch_ms)` to rack-aware regional Kafka `jobs.recurring.project`** (`RF=3`, `min.insync.replicas=2`) alongside the `jobs.dispatch.<tier>` publish—ensuring $\le 1\text{s}$ recurring chains survive any single-AZ outage while preserving the single **Recurring Projection Consumer** entry point ([Section 5.2](#52-inside-the-recurring-projection-consumer-algorithm--worked-example)).

---

### 14.2 `GetJobStatus` (Query Job State Across All Stages)
* **gRPC Method**: `rpc GetJobStatus(GetJobStatusRequest) returns (GetJobStatusResponse)`
* **Description**: Queries the authoritative lifecycle stage, execution attempt count, and execution metadata by `(tenant_id, job_id)` without scanning Scheduler timing wheels or ScyllaDB TWCS partitions.

![GetJobStatus (gRPC) — Deterministic 3-Tier Storage Read Waterfall](assets/api_get_job_status_flow.png)

**Multi-Zone (3-AZ) Service Implementation — Deterministic 3-Tier Storage Read Waterfall**:
Any healthy Availability Zone's Envoy/API pod serves `GetJobStatus()` with **zero zone affinity and zero cross-region hops** (all three tiers are replicated across Zones 1, 2, and 3 within the sovereign region, surviving a full single-AZ outage with 0s read downtime):
1. **Tier 1 — 3-AZ Hot Redis Pipeline (`< 1ms`, Covers In-Flight / Active / Terminal Across All 4 Bands)**:
   * Issues a single parallel pipeline across regional 3-AZ `scheduler-idemp-redis` (`cancelled:{job_id}`, `lease:{job_id}`, `job:term:{tenant_id}:{job_id}`) and `scheduler-edge-redis` (`job:raw:{tenant_id}:{job_id}`):
     * Hit on `cancelled:{job_id}` $\implies$ return `CANCELLED`.
     * Hit on `job:term:{tenant_id}:{job_id}` $\implies$ return `COMPLETED` / `FAILED` (serves **Bands 1–4** with zero ScyllaDB reads).
     * Hit on `lease:{job_id}` $\implies$ return `EXECUTING` (includes live `worker_id` and lease TTL).
     * Hit on `job:raw:{tenant_id}:{job_id}` ($\le 10\text{s}$ old) $\implies$ return `SUBMITTED` / `DISPATCHED` (Band 1) or `IN_WHEEL` (Band 2).
2. **Tier 2 — Rack-Aware ScyllaDB Point Lookup (`< 5ms`, Covers Bands 3 & 4 Scheduled & Staged)**:
   * Queries regional `job_lookup` (`LOCAL_QUORUM` across the 3 AZ racks, preferring the local-AZ replica) by PK `(tenant_id, job_id)` $\to$ yields `(time_bucket, virtual_shard_id, scheduled_epoch_ms, idempotency_key, ingest_band)`.
   * Optionally fetches `scheduled_jobs` by exact partition key `((tenant_id, time_bucket, virtual_shard_id), scheduled_epoch_ms)` for payload/retry details, then derives the exact stage deterministically:
     * If `job_status == 'CANCELLED'` $\implies$ `CANCELLED`.
     * If $T_{\text{sched}} < \text{Now}() - 5\text{m}$ (past execution time and absent from Redis `lease:{job_id}` / `job:term:`, e.g., after Redis's 7-day TTL expires while ScyllaDB's 30-day row still exists) $\implies$ **fall through directly to Tier 3 (ClickHouse)** so completed/failed jobs are never misreported as `IN_WHEEL`.
     * If `ingest_band == 3` (`ACTIVE_PUSH`) or $\text{Now}() - 5\text{m} \le T_{\text{sched}} \le \text{Now}() + 30\text{m}$ $\implies$ **`IN_WHEEL`** (staged inside owning Scheduler Node—zero Scheduler RPC required).
     * If $T_{\text{sched}} > \text{Now}() + 30\text{m}$ $\implies$ **`SCHEDULED`** (cold on ScyllaDB NVMe).
3. **Tier 3 — Regional ClickHouse OLAP Fallback (`< 30ms`, Covers Expired Redis Keys, Post-TWCS History & DLQ)**:
   * On miss in Redis (> 7d TTL across all 4 bands), past-due fallthrough from Tier 2 ($7\text{d} < \text{age} \le 30\text{d}$), or ScyllaDB TWCS drop (> 30d), queries the regional 3-AZ ClickHouse cluster (`jobs_lifecycle_latest`) by `(tenant_id, job_id)` (and regional S3/Parquet cold archive for 90–365d sovereign retention) to resolve authoritative historical `COMPLETED`, `FAILED`, or `DEAD_LETTERED` states.

**Sample Request Payload**:
```json
{
  "tenant_id": "payments-service",
  "job_id": "job_01JC88XZ9R44M8A1E7PZ800000"
}
```

**Sample Response Payload**:
```json
{
  "job_id": "job_01JC88XZ9R44M8A1E7PZ800000",
  "tenant_id": "payments-service",
  "status": "SCHEDULED",
  "scheduled_epoch_ms": 1794500000000,
  "attempts_exhausted": 0,
  "created_at_ms": 1794498200000,
  "updated_at_ms": 1794498200000
}
```

---

### 14.3 `CancelJob` (Revoke Scheduled Job)
* **gRPC Method**: `rpc CancelJob(CancelJobRequest) returns (CancelJobResponse)`
* **Description**: Revokes a pending or scheduled job. Sets cancellation tombstones in Redis and ScyllaDB with sub-millisecond execution.

![CancelJob (gRPC) — Cross-Stage Lookup & 4-Phase Revocation](assets/api_cancel_job_flow.png)

**Sample Request Payload**:
```json
{
  "tenant_id": "payments-service",
  "job_id": "job_01JC88XZ9R44M8A1E7PZ800000",
  "reason": "Customer cancelled subscription prior to charge cycle"
}
```

**Sample Response Payload**:
```json
{
  "job_id": "job_01JC88XZ9R44M8A1E7PZ800000",
  "status": "CANCELLED",
  "cancelled_at_ms": 1794498300000
}
```

**Multi-Zone (3-AZ) Service Implementation & Storage Access**:
* **Zone-Agnostic Cross-AZ Reads**: Any healthy AZ's Cancellation Service pod validates `home_region` at Envoy and executes a parallel read across regional 3-AZ Redis (`job:raw:{tenant_id}:{job_id}` + `lease:{job_id}`) and regional 3-AZ ScyllaDB (`job_lookup` with `LOCAL_QUORUM W=2`) to locate the active stage (`SUBMITTED`, `SCHEDULED`, `IN_WHEEL`, or `EXECUTING`).
* **Multi-AZ Quorum Writes & Smart-LB Eviction**: Atomically sets `cancelled:{job_id}` in 3-AZ `scheduler-idemp-redis` (`24h TTL`, immediately visible across Zones 1/2/3 in `< 1ms`), conditionally updates `scheduled_jobs` (`job_status = 'CANCELLED'`, `LOCAL_QUORUM W=2`) for Bands 3/4, sends a best-effort wheel-eviction hint via the regional **Shard-Aware Smart LB (`Envoy xDS`)** directly to whichever AZ currently hosts the owning Scheduler pod if $T_{\text{sched}} - \text{Now}() \le 30\text{m}$, and emits `CANCELLED` to regional `jobs.events.lifecycle`. Even if the original submission AZ is down, cancellation succeeds with zero ghost dispatches.

---

### 14.4 `SubmitRecurringJob` (Cron & Recurring Schedule API)
* **gRPC Method**: `rpc SubmitRecurringJob(SubmitRecurringJobRequest) returns (SubmitRecurringJobResponse)`
* **Description**: Registers a perpetual recurring schedule (e.g., daily at 8:00 PM EST). The platform persists the rule definition, calculates the initial execution instance ($T_{\text{next}}$), and autonomously maintains the forward projection and re-queuing cycle.

![SubmitRecurringJob (gRPC) — Cron Registration & Forward Projection](assets/api_submit_recurring_job_flow.png)

**Sample Request Payload**:
```json
{
  "tenant_id": "analytics-billing",
  "recurring_job_id": "rec_01JC88XZ9R44M8A1E7PZ999999",
  "cron_expression": "0 20 * * *",
  "timezone": "America/New_York",
  "catchup_policy": "SKIP",
  "concurrency_policy": "FORBID",
  "priority": "STANDARD",
  "job_type": "billing.reconciliation.daily",
  "target_config": {
    "account_tier": "ENTERPRISE",
    "batch_size": 5000,
    "dry_run": false
  },
  "timeout_seconds": 3600,
  "retry_policy": {
    "max_attempts": 3,
    "initial_backoff_ms": 5000,
    "max_backoff_ms": 60000,
    "backoff_multiplier": 2.0
  }
}
```

**Sample Response Payload**:
```json
{
  "recurring_job_id": "rec_01JC88XZ9R44M8A1E7PZ999999",
  "tenant_id": "analytics-billing",
  "status": "ACTIVE",
  "cron_expression": "0 20 * * *",
  "timezone": "America/New_York",
  "first_scheduled_epoch_ms": 1794513600000,
  "first_scheduled_iso": "2026-11-15T20:00:00-05:00",
  "created_at_ms": 1794498500000
}
```

**Multi-Zone (3-AZ) Service Implementation & Storage Access**:
* **Sovereign Quorum Registration & Multi-AZ Trigger**: Routed via Geo-DNS + External NLB to any healthy AZ's Envoy Gateway (enforcing tenant `home_region` GDPR/CCPA residency), executes an idempotent `LOCAL_QUORUM` ($W=2$) + Paxos LWT upsert into the regional 3-AZ ScyllaDB `recurring_job_definitions` table (`RF=3` across Zones 1/2/3), and publishes the initial projection trigger `(tenant_id, recurring_job_id, Now())` with `acks=all` to rack-aware regional Kafka **`jobs.recurring.project`** (`RF=3`, `min.insync.replicas=2`). Any surviving AZ's **Recurring Projection Consumer** pod consumes the trigger and materializes $T_1$ through `BatchSubmitJobs()`—guaranteeing recurring registration and first-run projection survive a full AZ failure with zero data loss. Cron status queries join regional `recurring_job_definitions` with `GetJobStatus()` on the latest projected `job_id`.

---

### 14.5. Per-Service & Per-Stage Storage Read/Write Matrix (Streamlined for APIs & Dashboard)

| Processing Stage | Responsible Service | Storage Reads Performed | Storage Writes Performed | Dashboard Read Source |
| :--- | :--- | :--- | :--- | :--- |
| **`SUBMITTED`** | **Envoy Ingress API** | `envoy-rls-redis` (`rl:*`), optional `idemp:*` MGET | `job:raw:{tenant}:{id}` (`10s`), Kafka produce, `jobs.events.lifecycle` | `job:raw` ($< 2\text{ms}$) / ClickHouse |
| **`SCHEDULED`** | **Ingestion / Ephemeral Consumers** | None (stateless batch consumers; routing handled by **Shard-Aware Smart LB**) | Bands 3 & 4: ScyllaDB `scheduled_jobs` + `job_lookup`; Bands 2 & 3: `StageTaskBatch()` RPC via **Smart LB (xDS)**; lifecycle event | `job_lookup` ($< 5\text{ms}$) / ClickHouse |
| **`LOADING` / `IN_WHEEL`** | **Unified Scheduler Node Pod** | Hosted gRPC `StageTaskBatch()` (Bands 2 & 3 push); In-Process Loader Engine Band 4 ScyllaDB 1m frontier (`WHERE scheduled_epoch_ms < T+1m`); Recovery: `shard_progress` + Redis `MGET` | `shard_progress` watermark (`5s` async), Kafka `jobs.dispatch.<tier>`, lifecycle event `DISPATCHED` | Derived via `job_lookup` ($T_{\text{sched}} - \text{Now}() \le 30\text{m}$) or ClickHouse |
| **`CLAIMED` / `EXECUTING`** | **Worker Execution Fleet** | `cancelled:{job_id}` + `idemp:{tenant}:{key}` guard; Payload Claim-Check S3/Blob if $> 2\text{KB}$ | `lease:{job_id}` CAS `SET NX PX 5000` + 1.5s heartbeats; `EXECUTING` lifecycle event | `lease:{job_id}` ($< 1\text{ms}$) |
| **`COMPLETED` / `FAILED`** | **Worker Execution Fleet** | Fencing token validation on lease | Atomic Redis pipeline: `idemp:{tenant}:{key}` + `job:term:{tenant}:{id}` (`7d TTL`); lifecycle event (**zero ScyllaDB writeback**) | `job:term` ($< 1\text{ms}$) / ClickHouse |
| **`RETRYING` / `DEAD_LETTERED`** | **Reaper & DLQ Service** | Scans expired `lease:*` keys; reads payload envelope | Re-enqueues to Kafka dispatch or routes to `jobs.dlq.<tier>`, sets `job:term` if DLQ terminal, emits `DEAD_LETTERED` event | ClickHouse `jobs_lifecycle_latest` ($< 250\text{ms}$) |
| **`CANCELLED`** | **Cancellation Service** | `job:raw`, `lease:{job_id}`, ScyllaDB `job_lookup` | `cancelled:{job_id}` (`24h TTL`), ScyllaDB `UPDATE job_status='CANCELLED'`, Wheel Evict RPC, lifecycle event | `cancelled:{job_id}` / ScyllaDB / ClickHouse |
| **Historical Search & Lineage** | **Dashboard Console Service** | ClickHouse `jobs_lifecycle_latest` (range/faceted across Bands 1–4); `GetJobStatus` waterfall for point drilldown | None (read-only OLAP + Prometheus metrics) | **Unified ClickHouse + Redis/ScyllaDB Waterfall** |

---

## 15. Operational Control Plane & Job Management Dashboard

At planet scale, a distributed job scheduler cannot operate as a black box. Platform engineers, SREs, and tenant application teams require an interactive, low-latency **Operational Control Plane & Management Dashboard** to monitor pipeline throughput, inspect individual task executions, and perform emergency intervention during outages.

---

### 15.1. Core Operator & Tenant Management Capabilities

![Job Scheduler Operational Console & Management Dashboard](assets/operational_console_dashboard.png)

#### 2. Interactive Job Search & Full-Lineage Inspection
* **Multi-Index Queries**: Search and filter across billions of records by `job_id`, `idempotency_key`, `tenant_id`, execution state (`SCHEDULED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`), or target execution window.
* **Execution Telemetry & Lineage**: Displays exact dispatch timestamps, physical Scheduler Node assignment, Timing Wheel tier residence, worker host IP, attempt history, and payload URIs.

#### 3. Emergency Operational Interventions
* **One-Click Cancellation**: Triggers the authoritative [4-Phase Distributed Job Cancellation Protocol](#11-the-4-phase-distributed-job-cancellation-protocol). Marks Edge Redis for in-flight tasks, mutates ScyllaDB for dormant tasks, or sets cancellation tombstones in Redis for tasks already pre-staged in timing wheels.
* **Force Immediate Trigger (Skip Schedule Delay)**: Bypasses future schedule wait times and immediately promotes a delayed task to the Fast-Path Lane (`jobs.dispatch.tier0`), dispatching it to workers within $< 20ms$.
* **Manual Re-run & Task Replay**: Enables operators to replay failed or cancelled tasks with modified parameters, adjusted timeout limits, or a new idempotency envelope.
* **Tenant Circuit Breaking (Kill Switch)**: If a downstream client microservice experiences a total database outage, operators can toggle a **Pause Tenant Queue** switch. The Ingress Gateway buffers incoming tasks in Kafka without dispatching them to workers, preventing cascading thundering-herd failures until the client system recovers.

#### 4. Dead-Letter Queue (DLQ) Triage & Remediation Console
* **Poison Pill Isolation**: Tasks that exceed `max_retries` are isolated into the DLQ console, displaying full stack traces, error classifications, and payload inspection.
* **Bulk Remediation**: Supports selective replay based on error fingerprints (e.g., *"Replay all failed tasks caused by `TimeoutException` after 14:00 UTC"*), as well as bulk purging of malformed payloads.

---

### 15.2. Unified Lifecycle Event Bus (`jobs.events.lifecycle`) & Dashboard Data Access Topology

![Unified Lifecycle Event Bus: Producers, Consumers & Dashboard UX](assets/lifecycle_event_stream_clickhouse_architecture.png)

#### Why `jobs.events.lifecycle` Is Needed (Solving the 4-Band Split-State Problem)
In a hyperscale 4-band architecture, authoritative execution state is intentionally split across specialized stores to protect 1.5M QPS write SLAs: **Bands 1 & 2** never touch ScyllaDB, **Workers** never write terminal outcomes back to ScyllaDB (preventing 1.2M writes/sec write amplification), **Timing Wheels** reside strictly in volatile Scheduler RAM, and **Redis** keys use **variable, per-purpose TTLs** (`lease:{job_id}` = **5s** heartbeat-renewed, `job:raw:` = **10s** edge RAW buffer, `cancelled:` = **24h** tombstone, and `idemp:` / `job:term:` = **24h–7d** tenant-configurable terminal retention). **`jobs.events.lifecycle`** decouples observability from scheduling by streaming every stage transition asynchronously via compressed Kafka micro-batches (`Zstd`, non-blocking `acks=1`, zero hot-path latency impact):
* **Producers**: **Envoy Ingress API** (`SUBMITTED`, Bands 1–4), **Ingestion Consumer Fleet** (`SCHEDULED`, Bands 3–4), **Unified Scheduler Node Pod** (`DISPATCHED`, Bands 2–4), **Worker Execution Fleet** (`EXECUTING`, `COMPLETED`, `FAILED`, Bands 1–4), and **Cancellation / Reaper / DLQ Services** (`CANCELLED`, `RETRYING`, `DEAD_LETTERED`, Bands 1–4).
* **Consumers**: (1) **ClickHouse OLAP Sink** materializing `jobs_lifecycle_latest` (`ReplacingMergeTree(updated_at_ms)` for sub-30ms Tier-3 `GetJobStatus` fallbacks) and `jobs_lifecycle_history` (sub-250ms Dashboard timelines), (2) **Real-Time SLA Alerting & Billing Metering**, and (3) **Cold Compliance Archive (Regional S3 / Parquet, 90–365d)** at $< 1/10\text{th}$ the cost of ScyllaDB NVMe or Redis RAM.
* **Dashboard UX Impact**: Delivers a single pane of glass across all 4 bands, sub-250ms DLQ triage & bulk replay, and seamless `GetJobStatus` continuity after Redis (7d) or ScyllaDB TWCS (30d) expiry.

#### Dashboard 3-Tier Data Access Topology

To deliver real-time interactive search across 100+ Billion records across **all 4 bands and every execution stage** without destabilizing write throughput or querying Scheduler RAM, the Dashboard shares the streamlined **3-Tier Read-Path Architecture** defined in [Section 15.2](#152-unified-lifecycle-event-bus-jobseventslifecycle--dashboard-data-access-topology) and [Section 14.2](#142-getjobstatus-query-job-state-across-all-stages):

1. **Live In-Flight / Active / Terminal ($t \le 7\text{d}$)**
   * **Access Target**: **Unified 3-AZ Redis Pipeline** (`job:raw`, `lease`, `cancelled`, `job:term`).
   * **Resolution SLA**: $< 2\text{ms}$.
   * **Mechanics**: Parallel pipeline serves **all 4 bands (including Bands 3 & 4)** during their first 10s (`job:raw`), while executing (`lease:{job_id}`), if cancelled (`cancelled:{job_id}`), or for 7 days after completion (`job:term:{tenant_id}:{job_id}`).

2. **Point Lookup by `job_id` (Bands 3 & 4 Pre-Execution)**
   * **Access Target**: **3-AZ ScyllaDB `job_lookup` → `scheduled_jobs`** (`LOCAL_QUORUM`, local-AZ replica preference).
   * **Resolution SLA**: $< 5\text{ms}$.
   * **Mechanics**: Handles **Bands 3 & 4** once the 10s `job:raw` TTL expires and before execution begins: a single-partition PK read `job_lookup((tenant_id, job_id))` returns shard coordinates, `idempotency_key`, `ingest_band`, and clock-derived `SCHEDULED` ($\Delta t > 30\text{m}$) vs. `IN_WHEEL` ($\Delta t \le 30\text{m}$) stage (with optional `scheduled_jobs` fetch for payload/retry details).

3. **Multi-Stage Search & Historical Lineage (Bands 1–4)**
   * **Access Target**: **Regional 3-AZ ClickHouse OLAP (`jobs_lifecycle_latest`)**.
   * **Resolution SLA**: $< 250\text{ms}$.
   * **Mechanics**: Populated asynchronously via Kafka `jobs.events.lifecycle` (`ReplacingMergeTree`), indexing every stage transition (including ScyllaDB-bypassing Bands 1 & 2 and DLQ) with zero OLTP load.

4. **Cluster Metrics & Lag Heatmaps**
   * **Access Target**: **Regional Prometheus / VictoriaMetrics / Grafana API**.
   * **Resolution SLA**: $< 50\text{ms}$.
   * **Mechanics**: Surfaces real-time per-AZ Kafka consumer lag, timing wheel bucket depths, Raft quorum health, and worker thread saturation.

---

### 15.3. Security, Multi-Tenant RBAC & Audit Logging

* **Enterprise SSO & mTLS**: The dashboard integrates with corporate Identity Providers (Okta, Google Workspace, Azure AD) over OIDC/OAuth2. All internal communications use mTLS.
* **Granular Role-Based Access Control (RBAC)**:
  - **Platform Administrator**: Full global control, shard rebalancing, tenant rate-limit overrides, and DLQ purge permissions.
  - **Tenant Operator**: Scoped strictly to their own `tenant_id`; can search, trigger, and cancel jobs belonging to their microservice.
  - **Read-Only Auditor**: Read-only access to execution logs and metrics without mutation rights.
* **Immutable Audit Trail**: Every administrative action (cancellations, manual replays, tenant pauses) emits an immutable structured audit log entry (`operator_email`, `action_type`, `job_id`, `timestamp`, `justification_ticket`) persisted to cold storage for compliance.

---

---

## 16. Failure Modes & Automated Recovery (FMEA Matrix)

The following Failure Mode and Effects Analysis (FMEA) details the catastrophic edge cases of planetary scheduling and their autonomous mitigation mechanisms:

1. **Scheduler Node Crashes Mid-Tick**
   * **Detection Mechanism**: Scheduler Coordinator misses 3 consecutive heartbeats ($3 \times 500\text{ms} = 1.5\text{s}$).
   * **System Impact**: Up to 1 second of tasks delayed in that node's Wheel 0/1.
   * **Autonomous Mitigation Strategy**: Zonal Coordinator bumps the fencing token ($\tau \to \tau + 1$), updates Smart LB via xDS (`< 50ms`), and reassigns shards to standby Node B.
     - **Band 2 (no ScyllaDB)**: Ephemeral Consumers replay `Now() - 10s` from `jobs.staging.ephemeral` via Smart LB (`StageTaskBatch`).
     - **Bands 3 & 4 (durable WAL in ScyllaDB)**: Node B's **In-Process Loader Engine** runs `mode = RECOVERY` (reloading both `ACTIVE_PUSH` Band 3 and `COLD_SCAN` Band 4 rows from `last_dispatched_watermark_ms` to `Now() + 30m`), cross-checks Redis Lease & Idempotency Stores (`MGET`), reloads un-executed jobs into its HTW, and resumes dispatch in $< 2\text{s}$ ([Section 7.6](#76-crash-recovery-rehydration-protocol-node-failover--duplicate-prevention)).

2. **Top-of-the-Hour Flash Mob (100M tasks at 00:00:00)**
   * **Detection Mechanism**: Ingress rate spike detector & predictive lookahead monitor.
   * **System Impact**: Potential queue saturation and dispatch latency spike.
   * **Autonomous Mitigation Strategy**:
     - Writes and reads fan out across **64 virtual salt shards per tenant** (`virtual_shard_id = hash(job_id) % 64` in ScyllaDB `scheduled_jobs`, [Section 6.3](#63-high-throughput-buffered-ingestion-at-100b-scale-bands-3--4)) to prevent single-partition hotspots.
     - **Dynamic ScyllaDB Lookahead Horizon Widening (`30m → 45–60m`) in the In-Process Loader Engine** ([Section 7.5](#75-scylladb-to-timing-wheel-loader-engine-steady-state-staging)):
       1. *Why the default `30m` horizon is not enough*: In steady state, each Scheduler Node's Loader scans `scheduled_jobs` in 1-minute buckets covering `[Now(), Now() + 30m]`. If `100M` cron/scheduled tasks all target `00:00:00`, waiting until `23:30:00` to ingest that single bucket would trigger a $50\times$ ScyllaDB read-IOPS cliff and saturate node NICs/CPU.
       2. *Predictive spike detection (`T - 60m`)*: Ingestion Consumers increment lightweight per-minute bucket density counters (`bucket_density:{epoch_min}`) in Prometheus/Redis. When an upcoming bucket `45–60m` ahead exceeds the flash-mob threshold (e.g., `> 5×` steady-state volume), the Loader enters **Predictive Pre-Staging Mode** for that target bucket.
       3. *Rate-limited smooth paging (`23:00–23:55`)*: Starting `45–60m` before `00:00:00`, each Scheduler Node widens its scan window to include the `00:00:00` bucket and drains its owned virtual shards via **token-bucket rate-limited CQL paging** (`page_size = 5,000`, capped at `~15%` of ScyllaDB read IOPS) spread evenly across `30–45 minutes` instead of a 30-second spike.
       4. *Memory-safe staging into Wheel 2/1 & pre-split protection*: Compact task pointers (`~128 B`; large payloads stay in S3 Claim-Check) are staged into **Wheel 2 (minute ring)** under a hard `75%` pod-RAM ceiling (if any shard approaches its memory cap early, the Scheduler Coordinator triggers **proactive hot-shard splitting** *before* `00:00:00`). At `23:59:55` (`T - 5s`), the **Async Cascade Pool** ([Section 7.4](#74-background-cascade-worker-pool-architecture)) smoothly rolls the `00:00:00` Wheel 2 bucket into Wheel 1/0 for on-time dispatch.
     - Kubernetes Event-driven Autoscaling (KEDA) pre-scales Worker pods based on predictive lookahead volume.

3. **Split-Brain Network Partition**
   * **Detection Mechanism**: Raft consensus quorum loss ($> \lfloor N/2 \rfloor$ unreachable).
   * **System Impact**: Isolated partition cannot elect a leader.
   * **Autonomous Mitigation Strategy**: Isolated minority partition immediately drops to read-only/standby mode and halts HTW dispatch. Majority partition continues operation. Storage fencing tokens reject any stale writes from isolated nodes.

4. **Cross-Continent Fiber Cut (Transatlantic Severed)**
   * **Detection Mechanism**: Loss of cross-region WAN ping; replication lag spikes.
   * **System Impact**: Regions isolated from each other.
   * **Autonomous Mitigation Strategy**: Multi-region active-active topology operates autonomously. Local tasks execute locally with zero cross-WAN dependencies. Cross-DC replication buffers in Kafka queues until connectivity is restored.

5. **Sudden Host Clock Jump (+10s or -10s NTP Slew)**
   * **Detection Mechanism**: Monotonic clock vs. wall clock delta monitor ($\Delta > \epsilon$).
   * **System Impact**: Risk of tasks firing 10s too early or freezing.
   * **Autonomous Mitigation Strategy**: The scheduler uses monotonic clock counters (`CLOCK_MONOTONIC_RAW`) for HTW ticking, coupled with HLC timestamps. If wall-clock error exceeds $\epsilon$, the node trips an internal circuit breaker and yields its shards to healthy peers.

---

---

## 17. Observability, SLIs/SLOs & Multi-Zone Operational Runbooks

In a Multi-Availability Zone regional cell (`Zone 1: us-central1-a`, `Zone 2: us-central1-b`, `Zone 3: us-central1-c`), **observability itself must never share a single-AZ failure domain** with the workloads it monitors, and telemetry must respect regional **GDPR / CCPA data sovereignty** boundaries.

### 17.1. Multi-Zone Observability Architecture (Per-Zone Collectors & Sovereign Aggregation)

![17.1 Multi-Zone Observability Architecture (Per-Zone Collectors & Sovereign Storage)](assets/obs_1_multi_zone_telemetry_architecture.png)

* **Independent Per-AZ Telemetry Collectors**: Each Availability Zone runs its own local **OpenTelemetry Collector DaemonSet** and **Prometheus Agent** scraping Envoy Gateways, Kafka brokers, ScyllaDB nodes, Zonal Coordinator Raft peers, Unified Scheduler Pods, Worker Pools, and `scheduler-idemp-redis`. If Zone 1 suffers a complete power or network outage, Zones 2 and 3 continue streaming metrics, logs, and traces with zero visibility blind spots.
* **3-AZ Regional Sovereign Storage**: Zonal agents remote-write to a **3-AZ Regional Metrics Backend** (Google Cloud Managed Service for Prometheus / Thanos / VictoriaMetrics) and **Regional Trace & Log Stores** (Google Cloud Trace / Regional ClickHouse) pinned strictly inside the sovereign region (`europe-west3` for EU, `us-central1` for US). Only sanitized, PII-free aggregate SLA rollups are surfaced to global executive dashboards.
* **Per-AZ Synthetic Canary Probes**: Lightweight synthetic canary tasks execute every `10s` across all 4 bands in every Availability Zone, validating end-to-end ingress $\to$ staging $\to$ dispatch $\to$ worker completion and immediately isolating silent zonal blackholes or grey failures before tenant traffic is impacted.
* **Prometheus High-Availability Design (Active-Active Replicas, Not Leader/Follower) & Zonal vs. Regional Trade-Off**:
  Unlike Kafka or Redis, Prometheus does **not** replicate TSDB blocks between a primary and followers. Industry-standard HA runs **stateless, active-active replicas** spread across all 3 Availability Zones (`replicas: 3`, 1 pod/AZ) where each replica stamps its series with a unique `external_labels.prometheus_replica` (`prometheus-0|1|2`). Alerting deduplication happens in a clustered **Alertmanager** gossip mesh, while query/storage deduplication happens in the **Regional Metrics Backend** (Google Cloud Managed Service for Prometheus / Thanos Querier / Grafana Mimir / VictoriaMetrics) using `prometheus_replica`.

  | Topology | **Zonal-Only Prometheus (Isolated per AZ)** | **Regional-Only Prometheus (Single Centralized Instance)** | **Hybrid: Zonal/3-AZ Active-Active Scrapers + Regional Deduplicated Backend — Standard Practice** |
  | :--- | :--- | :--- | :--- |
  | **Failure Domain** | **Excellent**: AZ-1 outage leaves AZ-2 & AZ-3 metrics intact. | **Poor**: Single-AZ outage blinds the entire region during the exact incident on-call must debug. | **Excellent**: 1 active-active Prometheus scraper per AZ (`3` replicas); survives 1–2 AZ failures with zero telemetry loss. |
  | **Cross-AZ Network Egress** | **Zero**: Scrapers only poll pods inside their local AZ. | **High**: Pulls `/metrics` across AZ boundaries every 5–15s, driving avoidable cross-AZ egress bills. | **Minimal**: Local-AZ Prometheus Agents / DaemonSets scrape within-AZ targets and stream compressed `remote_write` batches to the regional backend. |
  | **Region-Wide PromQL & SLO Burn Alerts** | **Hard**: Operators must manually stitch 3 separate AZ UIs to compute regional $P99$ or error budgets. | **Easy**: Single PromQL endpoint for the whole region. | **Easy**: Regional backend deduplicates on `prometheus_replica` and serves unified regional PromQL + global SLO rollups. |
  | **Recommendation** | Insufficient alone for regional SLO alerting & unified dashboards. | Anti-pattern for production Multi-AZ systems. | **Adopted**: 3-AZ active-active Prometheus StatefulSet/Agents (`external_labels.prometheus_replica`) + clustered Alertmanager + Regional Sovereign Metrics Backend (Managed Prometheus / Thanos / VictoriaMetrics). |

### 17.2. Zone-Aware Service Level Indicators (SLIs) & Error-Budget SLOs

![17.2 Zone-Aware Service Level Indicators (SLIs) & Error-Budget SLOs](assets/obs_2_zone_aware_slis_slos.png)

Every metric carries `{region, availability_zone, band, priority_tier, tenant_id}` labels so alerts pinpoint the **exact failing zone and band**:

1. **Scheduling Precision Drift (`scheduler_dispatch_drift_ms{az, tier, band}`)**:
   * *Definition*: $\text{Drift} = t_{\text{dispatch\_timestamp}} - t_{\text{scheduled\_timestamp}}$ tracked across $P50, P95, P99, P99.9$ per Availability Zone.
   * *SLO & Alert*: Pages on-call if any single AZ breaches Tier-0 $P99 > 20\text{ms}$ or Tier-1 $P99 > 200\text{ms}$ for 2 consecutive minutes.
2. **Multi-AZ Quorum & Replication Health**:
   * **Kafka ISR Shrinkage (`kafka_under_replicated_partitions{az}`)**: Warning when `ISR < 3`; P0 page if any partition hits `ISR < 2` (one broker away from `min.insync.replicas=2` write stall).
   * **ScyllaDB `LOCAL_QUORUM` Latency & Hinted Handoff (`scylladb_quorum_latency_ms{az}`)**: Alerts if inter-AZ `W=2` latency exceeds `5ms` or hinted-handoff backlog grows across racks.
   * **Zonal Coordinator Raft & Smart LB xDS Lag (`zonal_coordinator_raft_quorum_alive`, `smartlb_xds_sync_lag_ms{az}`)**: Warning on `2/3` Raft degradation; P0 page if xDS delta convergence exceeds `100ms` or `STALE_FENCING_TOKEN` rejections spike.
3. **Zonal Dispatch Lag & Cross-AZ Fallback Rate (`kafka_consumer_lag{az, tier}`)**:
   * Tracks per-AZ worker consumption lag (alerts if Tier-0 lag $> 100\text{ms}$) and monitors `client.rack` local-AZ follower-fetch miss rate—a sudden spike in cross-AZ fetches is an early warning of local-AZ Kafka broker distress.
4. **Worker Lease Expiration & Fencing Rejection Rate (`redis_lease_expired_total{az}`, `fencing_token_rejected_total{az}`)**:
   * Spikes in a single AZ isolate zonal GC pauses, hypervisor throttling, or network partitions; spikes across all 3 AZs indicate downstream target microservice latency.
5. **Idempotency Collision & Dedup Hit Rate (`idemp_dedup_hit_total{az, band}`)**:
   * Distinguishes normal client retry deduplication from abnormal Kafka rebalance redeliveries or Scheduler failover rehydration duplicates.

### 17.3. Multi-Zone Distributed Tracing with OpenTelemetry

![17.3 Multi-Zone Distributed Tracing with OpenTelemetry (W3C traceparent)](assets/obs_3_multi_zone_opentelemetry_tracing.png)

Every task submission initializes a W3C `traceparent` OpenTelemetry context propagated through Envoy $\to$ Kafka headers $\to$ Smart LB (`Envoy xDS`) $\to$ Unified Scheduler HTW $\to$ Worker execution $\to$ ClickHouse, stamped with **explicit zonal hop metadata** so engineers can immediately see whether a request stayed zone-local or crossed AZs during failover:

```json
{
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "attributes": {
    "cloud.region": "us-central1",
    "ingress.availability_zone": "us-central1-a",
    "scheduler.availability_zone": "us-central1-b",
    "worker.availability_zone": "us-central1-b",
    "kafka.client_rack": "us-central1-b",
    "tenant.id": "billing_service",
    "job.id": "550e8400-e29b-41d4-a716-446655440000",
    "job.band": "BAND_3_ACTIVE_PUSH",
    "job.priority": "TIER_0_REALTIME",
    "job.scheduled_ms": 1794790800000,
    "scheduler.node": "sched-pod-us-central1-b-042",
    "scheduler.shard_id": "billing_service:2026-11-16-01:42",
    "scheduler.fencing_token": 982143,
    "worker.node": "worker-pool-tier0-us-central1-b-089",
    "execution.duration_ms": 42
  }
}
```

### 17.4. Multi-Zone Operational Runbooks (Incident Playbooks)

![17.4 Multi-Zone Operational Runbooks (4 Incident Playbooks)](assets/obs_4_multi_zone_incident_runbooks.png)

1. **Runbook 1 — Full Availability Zone Outage (e.g., `us-central1-a` Dark)**
   * **Verify Autonomous Mitigation**: Confirm GCP Regional External NLB drained Zone 1 in `< 500ms`, Zonal Coordinator Raft holds `2/3` quorum, ScyllaDB `LOCAL_QUORUM (W=2)` error rate is `0%`, and Kafka ISR is `2/2` across Zones 2 & 3.
   * **Capacity & Headroom Check**: Verify GKE Regional Cluster Autoscaler is scaling Envoy, Consumer, Scheduler, and Worker pods in Zones 2 & 3 (and a 4th AZ if available) to keep utilization $< 75\%$.
   * **Safe Re-Admission on Recovery**: Before returning Zone 1 to service, confirm Kafka ISR catch-up (`URP == 0`) and ScyllaDB repair completion, then let Zonal Coordinator rebalance shards back at the configured `rebalance_rate_limit` (`5% fleet/min`).

2. **Runbook 2 — Single-AZ Grey Failure (Packet Loss / High Inter-AZ Jitter)**
   * **Symptom**: Zone 1 passes basic TCP liveness probes but exhibits elevated $P99$ dispatch drift, `scylladb_quorum_latency_ms` spikes, or partial packet drops.
   * **Action (Manual Zonal Evacuation)**: Drain Zone 1 at the GCP Regional External NLB and invoke Zonal Coordinator's `DrainZone("us-central1-a")` graceful handoff API ([Section 8.5](#85-graceful-shard-draining-during-planned-maintenance)), cleanly shifting 100% of ingress and shard ownership to Zones 2 & 3 within `< 30s` with zero duplicate dispatches.

3. **Runbook 3 — Kafka ISR Shrinkage or ScyllaDB Quorum Degradation**
   * **Symptom**: `kafka_under_replicated_partitions > 0` or elevated `LOCAL_QUORUM` timeouts.
   * **Action**: Isolate the degraded broker/node in the affected rack, temporarily clamp Tier-2 bulk tenant quotas via `envoy-rls-redis` to protect Tier-0/Tier-1 SLAs, and trigger automated node replacement while surviving 2 AZs carry full traffic.

4. **Runbook 4 — Smart LB (`Envoy xDS`) Desync or Fencing-Token Storm**
   * **Symptom**: Sudden spike in `STALE_FENCING_TOKEN` rejections between Consumers and Scheduler Nodes.
   * **Action**: Inspect `smartlb_xds_sync_lag_ms` per AZ, trigger an immediate Smart LB full-snapshot resync from durable `shard_leases` (ScyllaDB), and verify `etcd` Config Store version parity across all Zonal Coordinator Raft groups.

---

---

---

## 18. Comprehensive Architectural Trade-Offs & Alternative Deep Dives

### 18.1. Why Kafka Alone Fails for 100B Delayed Scheduling
Apache Kafka is a sequential FIFO log with no native delayed delivery or time-range query support:
* **Step-Delay Topics / Consumer Sleep**: Causes partition head-of-line blocking or 30x–50x write amplification (exploding 100 TB to **3–5 PB** of duplicate traffic) with impossible in-place cancellation.
* **Broker Delay Engines (Pulsar / SQS / RabbitMQ)**: Pulsar broker heap indexes OOM at 100B jobs; SQS caps delays at **15 minutes**; RabbitMQ Mnesia/RocksDB collapses at tens of millions.

![Kafka Delayed Delivery Problem](assets/kafka_delayed_delivery_problem.png)

| Required Primitive | Kafka Alone | ScyllaDB LSM + Clustering Key |
| :--- | :--- | :--- |
| **Time-Range Lookahead Scans** | Impossible (offset-only reads) | Sequential NVMe scan on `(scheduled_epoch_ms ASC)` |
| **In-Place `CANCEL` & Point Query** | Immutable log (cannot mutate) | In-place row update (`UPDATE jobs SET status = 'CANCELLED'`) |
| **Cold Economics (100B Tasks)** | Exhausts broker SSDs / page cache | Compressed cold SSTables at zero RAM cost until $T-30\text{m}$ |

### 18.2. Pure Cloud Spanner vs. Tiered Hybrid Architecture
At moderate scale ($10\text{K}\text{--}50\text{K}$ QPS), **Google Cloud Spanner Queues (`DeliverTime`)** collapse 5 systems into one linearizable engine. At **Planet Hyperscale (1.5M writes/s + 1.2M dispatches/s)**, distributed consensus hits physical ceilings regardless of cost:

![Cloud Spanner Hyperscale Bottlenecks](assets/spanner_vs_hyperscale_architecture.png)

1. **Paxos / TrueTime Commit Wait ($15\text{--}50\text{ms}$ vs. $< 1.5\text{ms}$ Kafka)**: Holding 1.5M QPS writes open for 30–50ms requires **$50{,}000\text{--}75{,}000$ concurrent Envoy sockets**, exhausting gateway connection pools.
2. **Monotonic Index & Double-Write Hotspotting**: Polling `DeliverTime <= NOW()` concentrates all dispatches on the rightmost B-Tree tablet split while generating **2.7M Paxos ACID txns/sec** (writes + tombstone deletes).

| Architectural Dimension | Enterprise Scale ($1\text{K}\text{--}50\text{K}$ QPS) | Planet Hyperscale (1.5M QPS / 100B Tasks) |
| :--- | :--- | :--- |
| **Recommended Stack** | **Google Cloud Spanner Queues** | **Tiered Hybrid (Kafka Buffer + ScyllaDB + HTW)** |
| **Ingress Write Latency / Drift** | $15\text{--}50\text{ms}$ write / $50\text{--}500\text{ms}$ drift | **$< 2\text{ms}$ write** / **$P99 < 20\text{ms}$ dispatch** |

### 18.3. Ingress & Storage Engine Selection (Why Kafka + ScyllaDB)
* **Why Buffered Ingress over Direct-to-ScyllaDB**: Direct writes expose DB coordinators to 5M QPS flash bursts and LSM compaction latency spikes ($200\text{ms}+$). Front-end Kafka absorbs bursts at $< 2\text{ms}$, feeding 1,000–2,000 row pipelined batches while retaining Edge Redis RAW point lookups.
* **Why ScyllaDB over Cassandra / RocksDB / Distributed SQL**:

| Storage Engine | Architecture & GC | NVMe Scan Latency | Verdict |
| :--- | :--- | :--- | :--- |
| **ScyllaDB (Selected)** | **C++ Seastar (Zero GC)**, LSM-Tree | **Sub-millisecond** | Native multi-DC Raft replication, native TTL/TWCS, zero STW GC pauses. |
| **Apache Cassandra** | JVM (STW GC pauses) | $15\text{--}80\text{ms}$ tail spikes | Violates Tier-0 $P99 < 20\text{ms}$ SLOs under heavy compaction. |
| **RocksDB** | C++ Embedded Library | Sub-millisecond | Not a distributed DB (requires building consensus/rebalancing from scratch). |
| **CockroachDB / Spanner** | Distributed B+/LSM + 2PC | High (cross-node Raft) | In-place B-Tree page updates & per-row 2PC collapse under 1.5M QPS writes. |

### 18.4. In-Memory Scheduling: Hierarchical Timing Wheels vs. Min-Heap
At $N = 200{,}000{,}000$ active tasks and $1.5\text{M writes/sec}$, a binary Min-Heap ($\log_2 N \approx 28$ comparisons per insert/delete under global tree lock contention) drives $\approx 42\times 10^6$ tree ops/sec, whereas **Hierarchical Timing Wheels** achieve **$O(1)$ insertion, cancellation, and tick advancement** across fine-grained per-slot mutexes.
---

---

---

## 19. Summary, Production Autoscaling & Reference Architecture Map

This system design addresses every theoretical and practical failure domain of planet-scale distributed scheduling:
* **Throughput Scalability**: Sharded LSM-tree storage (`ScyllaDB 2026.2` dual-keyspace 3-plane topology) + 2 isolated 3-AZ Kafka KRaft clusters (`kafka-realtime` + `kafka-bulk`) + 3 isolated 6-node Redis Clusters easily scale beyond **1.5M writes/sec**.
* **Scheduling Efficiency**: The **Lean 2-Tier Hierarchical Timing Wheel** (`Wheel 0`: `10ms × 100 = 1s` + `Wheel 1`: `1s × 3,600 = 60m`) converts $O(\log N)$ min-heap operations into constant-time $\mathbf{O(1)}$ lookups while keeping long-horizon (`> 30m` to `30d`) jobs cheaply on ScyllaDB NVMe until pulled by each node's **Band 4 Frontier Loader**.
* **Production Autoscaling & Disruption Protection**: Every regional deployment includes **10 Kubernetes `autoscaling/v2` HPAs** (plus **1 HPA** on `envoy-geo-lb`, with KEDA Kafka-lag scalers capping worker replicas at partition count `P`) and **10 `PodDisruptionBudget`s** (`minAvailable: 2` for 3-AZ quorum tiers, `minAvailable: 4` for 6-node Redis Clusters) — while keeping stateful/quorum tiers pinned to fixed replicas.
* **Resilience & Sovereignty**: 2 Jurisdictions × 5 Regions × 3 AZs (`us-east1/central1/west1` + `europe-west1/east1`), `HTTP 451` cross-border fencing, `etcd` Raft + `scheduler_strong.shard_leases` + Envoy Delta-xDS (`:18000`), and atomic Redis Lua fencing guarantee zero duplicate executions across node drains, AZ outages, and regional disasters.

### Companion Architecture & Implementation Guides
* **Storage & Messaging Deep Dives**: [SCYLLADB_ARCHITECTURE.md](SCYLLADB_ARCHITECTURE.md) | [KAFKA_ARCHITECTURE.md](KAFKA_ARCHITECTURE.md) | [REDIS_ARCHITECTURE.md](REDIS_ARCHITECTURE.md) | [HPA_AUTOSCALING_GUIDE.md](HPA_AUTOSCALING_GUIDE.md)
* **Microservice Design Specs**: [INGRESS_BATCH_SUBMIT_DESIGN.md](INGRESS_BATCH_SUBMIT_DESIGN.md) | [SCHEDULER_COORDINATOR_DESIGN.md](SCHEDULER_COORDINATOR_DESIGN.md) | [SCHEDULER_NODE_DESIGN.md](SCHEDULER_NODE_DESIGN.md) | [KAFKA_DISPATCH_CONSUMER_DESIGN.md](KAFKA_DISPATCH_CONSUMER_DESIGN.md) | [RECURRING_CRON_ENGINE_DESIGN.md](RECURRING_CRON_ENGINE_DESIGN.md) | [JOB_CANCELLATION_PROTOCOL_DESIGN.md](JOB_CANCELLATION_PROTOCOL_DESIGN.md) | [CONTROL_PLANE_DASHBOARD_DESIGN.md](CONTROL_PLANE_DASHBOARD_DESIGN.md) | [OBSERVABILITY_SLOS_RUNBOOKS_DESIGN.md](OBSERVABILITY_SLOS_RUNBOOKS_DESIGN.md)
