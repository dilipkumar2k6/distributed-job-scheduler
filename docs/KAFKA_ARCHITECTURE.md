# Apache Kafka Architecture: Multi-Jurisdiction, Multi-Region & 3-AZ Rack-Aware Read/Write Mechanics

> **Status**: Production Architecture Specification — **Apache Kafka `3.8` KRaft (ZooKeeper-less)** with **2 Physically Isolated Clusters per Region** (`kafka-realtime` + `kafka-bulk`)  
> **Scope**: Multi-Jurisdiction Data Sovereignty (US & EU), 5-Region Cell Topology (10 Kafka Clusters Total), 3-AZ Rack-Aware Fabric (`KIP-392` Local-AZ Follower Fetching), Data/Control/Management Planes, Produce/Consume Paths, and Single-AZ Failover.

---

## 1. Executive Summary: The 3-Plane Kafka `3.8` KRaft Architecture

Our Planet-Scale Distributed Job Scheduler runs **2 physically isolated 3-AZ Apache Kafka `3.8` (KRaft) clusters per region** — **10 isolated Kafka clusters** across **2 legal jurisdictions** (`3 US` + `2 EU`) — cleanly separated into **Data**, **Control**, and **Management** planes:

| Plane | Components & Ports | Consensus / Execution Model | Responsibilities in Our Scheduler |
| :--- | :--- | :--- | :--- |
| **1. Data Plane** | `kafka-realtime` & `kafka-bulk` brokers (`:9092` `PLAINTEXT`/TLS) | **Partition Leader + In-Sync Replicas (`RF=3`, `min.insync.replicas=2`)** | High-throughput ordered event streaming across 13 canonical topics (`1.5M+` msgs/sec regional peak), `acks=all` durability across ≥2 AZs, and **KIP-392 local-AZ follower fetching**. |
| **2. Control Plane** | Embedded **KRaft Controller Quorum** (`:9093` `CONTROLLER`) | **Raft Consensus Quorum (`2/3` AZ majority — zero ZooKeeper)** | Manages broker membership, topic/partition metadata, ISR transitions, and `< 500ms` partition leader election across the 3 AZs. |
| **3. Management Plane** | `topic-init-job`, `PodDisruptionBudget` (`minAvailable: 2`), `KEDA` lag scalers, Prometheus JMX/consumer-lag exporters, opt-in **MirrorMaker 2** | **Strictly Regional & Sovereign** | Declarative topic provisioning (`RF=3`, `min.insync.replicas=2`), partition-aware worker autoscaling (`maxReplicas <= P`), voluntary drain protection, and opt-in intra-jurisdiction DR replication. |

---

## 2. Single-Unit Architecture: One Self-Contained 3-AZ Kafka KRaft Cluster

### 2.1. Background: Brokers vs. Topics vs. Partitions (Why There Is No Single "Primary Broker")

A common point of confusion in Kafka is thinking one broker acts as the single "primary" for the whole cluster while the other two brokers sit idle as standbys. **Kafka does NOT work that way — leadership is per-Partition, not per-Broker:**

- **Broker**: A single Kafka server/pod (`broker-0` in AZ-a, `broker-1` in AZ-b, `broker-2` in AZ-c).
- **Topic**: A logical named stream (e.g., `jobs.dispatch.tier0`), split into **`P = 12` independent append-only logs called Partitions** (`P0, P1, ..., P11`).
- **Partition Leader vs. ISR Follower (`RF=3`)**: Every single partition has **1 Leader** (which accepts writes for *that* partition) and **2 In-Sync Replica (ISR) Followers** (on the other two AZs). Kafka spreads Partition Leaders **evenly (`1/3` each)** across all 3 brokers:

| Broker (AZ) | Partition **Leader** For (Handles Writes) | **ISR Follower** Replica For |
| :--- | :--- | :--- |
| **`broker-0` (AZ-a)** | `P0, P3, P6, P9` (`1/3`) | `P1, P2, P4, P5, P7, P8, P10, P11` (`2/3`) |
| **`broker-1` (AZ-b)** | `P1, P4, P7, P10` (`1/3`) | `P0, P2, P3, P5, P6, P8, P9, P11` (`2/3`) |
| **`broker-2` (AZ-c)** | `P2, P5, P8, P11` (`1/3`) | `P0, P1, P3, P4, P6, P7, P9, P10` (`2/3`) |

- **How a Write Routes**: When a producer (in any AZ) publishes a job, it hashes the key to pick a partition (say `P1`) and sends the write directly to **`P1`'s Leader (`broker-1` in AZ-b)**, which replicates it to `broker-0` (AZ-a) and `broker-2` (AZ-c). Meanwhile, a job hashing to `P0` writes to `broker-0` (AZ-a), and `P2` writes to `broker-2` (AZ-c). **All 3 AZs handle writes symmetrically (`1/3` each) with zero single-broker hotspot.**

### 2.2. Partitioning Strategy: Why We Do NOT Use `tenant_id` Alone as the Partition Key

Kafka chooses a message's partition using `murmur2(partition_key) % P`. Because Kafka guarantees **strict FIFO ordering only within a single partition** — and **at most 1 worker pod** in a consumer group can read a partition at a time — your partition key directly controls the trade-off between **ordering** and **parallelism**:

- **The `tenant_id` Trap (Hot Partition / "Whale Tenant" Bottleneck)**:
  - If you partition by `tenant_id` alone (just like partitioning an e-commerce stream by `user_id`), **100% of a tenant's jobs land in 1 single partition**.
  - Suppose a large "whale" tenant submits **200,000 jobs/sec** while small tenants submit 5 jobs/sec. All 200,000 jobs/sec pile into **1 single partition and 1 single worker pod**, saturating it while the other 11 partitions and 11 worker pods sit idle — and starving any small tenant that happens to hash to that same partition!
  - Even worse, independent jobs for the same tenant (e.g., two separate customer emails) do **not** need global ordering; they *should* execute in parallel across all worker pods.

- **Why `tenant_id:job_id` Spreads Evenly (Unlike `tenant_id` Alone)**:
  - Because `murmur2` hashes the **entire string**, changing even 1 character produces a completely different partition:
    - Key = `"stripe"` (`tenant_id` alone) → every job hashes to the **same** partition (`P4`, `P4`, `P4` → hot partition!).
    - Key = `"stripe:job-1"`, `"stripe:job-2"`, `"stripe:job-3"` (`tenant_id:job_id`) → each job hashes to a **different** partition (`P7`, `P2`, `P11` → evenly spread across all 12 partitions!).
  - We include `tenant_id:` only as a **collision-prevention prefix** (so Tenant A's `"order-1"` and Tenant B's `"order-1"` never collide), while `job_id` provides the high cardinality that spreads load across all `P` partitions.

- **Our Per-Topic Partition Key Strategy**:

| Topic(s) | Partition Key | Ordering Guaranteed | Why This Key? |
| :--- | :--- | :--- | :--- |
| **`jobs.dispatch.<tier>`**, **`*.deferred`**, **`jobs.dlq.*`**, **`jobs.ingress.buffered`** | **`tenant_id:job_id`** *(high-cardinality)* | Per-job | Spreads even a 200K QPS whale tenant evenly across **all `P` partitions & all `P` worker pods** — zero hot partitions, maximum parallelism. |
| **`jobs.events.lifecycle`** | **`tenant_id:job_id`** | Strict per-job lifecycle order | Ensures `SUBMITTED → STAGED → DISPATCHED → COMPLETED` for the *same* job always arrive in exact order on the same ClickHouse consumer, while different jobs parallelize fully. |
| **`jobs.staging.ephemeral`** *(Band 2)* | **`virtual_shard_id`** | Per-shard | Aligns Band 2 staging streams directly with the **Scheduler Node** owning each `virtual_shard_id` for fast, clean `Now() - 10s` crash replay. |
| **`jobs.recurring.project`** | **`tenant_id:recurring_job_id`** | Per-cron series | Serializes `T1 → T2 → T3` projection for the *same* recurring schedule (preventing `Skip`/`Replace`/`Queue` races) while different schedules for the same tenant run in parallel. |

- **Three Extra Kafka Partitioning Rules to Remember**:
  1. **Parallelism Ceiling (`max_active_workers <= P`)**: A consumer group can never have more active consumers than partitions (`P`). If a topic has `P = 12` partitions and you scale to 15 worker pods, **3 pods sit 100% idle** (our HPA/KEDA configs enforce `maxReplicas <= P`).
  2. **Null Keys (`key = null`, Sticky Partitioner)**: Gives maximum batching throughput and zero skew when you need *zero* ordering — we avoid it on `jobs.events.lifecycle` and `jobs.recurring.project` because we need per-job / per-series order.
  3. **Increasing `P` Changes Key Hashing**: Expanding a topic from `P = 12 → 24` changes `hash(key) % P`, so newly produced events for an existing key may temporarily land on a different partition than older in-flight events — always over-provision `P` thoughtfully up front.

### 2.3. The Atomic 3-AZ Kafka KRaft Deployment Unit

Before looking at multi-cluster isolation, multi-region, or data sovereignty, understand **one atomic deployment unit** — a single, physically isolated 3-AZ Apache Kafka `3.8` (KRaft) cluster:

```text
┌─────────────────────────── ONE 3-AZ KAFKA KRAFT UNIT (Zero ZooKeeper) ───────────────────────────┐
│                                                                                                  │
│   AZ-a: broker-0 (rack=AZ-a)      AZ-b: broker-1 (rack=AZ-b)      AZ-c: broker-2 (rack=AZ-c)     │
│  ┌──────────────────────────┐    ┌──────────────────────────┐    ┌──────────────────────────┐    │
│  │ Data (:9092) | KRaft:9093│◄──►│ Data (:9092) | KRaft:9093│◄──►│ Data (:9092) | KRaft:9093│    │
│  │ P0 [LEADER]   ───────────┼───►│ P0 [ISR Follower]        │───►│ P0 [ISR Follower]        │    │
│  │ P1 [ISR Follower]        │◄───┼── P1 [LEADER] ───────────┼───►│ P1 [ISR Follower]        │    │
│  │ P2 [ISR Follower]        │◄───┤ P2 [ISR Follower]        │◄───┼── P2 [LEADER]            │    │
│  │ Persistent NVMe PVC      │    │ Persistent NVMe PVC      │    │ Persistent NVMe PVC      │    │
│  └──────────────────────────┘    └──────────────────────────┘    └──────────────────────────┘    │
│                                                                                                  │
│   RF=3 | min.insync.replicas=2 | acks=all | KIP-392 RackAwareReplicaSelector | PDB minAvailable=2│
└──────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### How Kubernetes & Kafka Enforce 3-AZ Rack Awareness (`deploy/k8s/infra/kafka/*/statefulset.yaml`)
- **3 Broker+Controller Pods (1 per AZ)**: Embedded KRaft (`:9093`) replaces ZooKeeper with a 3-node Raft controller quorum (`2/3` majority).
- **Hard 3-AZ Spread & Region Pinning**: `nodeSelector` pins all 3 brokers to `topology.kubernetes.io/jurisdiction` + `topology.kubernetes.io/region`; `topologySpreadConstraints` (`maxSkew: 1`, `DoNotSchedule` on `topology.kubernetes.io/zone`) forces 1 broker per AZ.
- **Dynamic `broker.rack` (`resolve-az-rack` `initContainer`)**: Queries the node's `topology.kubernetes.io/zone` label on boot and exports `KAFKA_BROKER_RACK=<zone>`, guaranteeing every partition's 3 replicas (`RF=3`) span **3 distinct AZs** with symmetrical `1/3` leadership per AZ.
- **Durable PVCs & Quorum Guard**: Dedicated persistent NVMe `volumeClaimTemplates` (`/var/lib/kafka/data`) + `PodDisruptionBudget` (`minAvailable: 2`) protect KRaft quorum and `min.insync.replicas=2` during node upgrades.
- **How This Unit Scales Globally**: Inside each region we stamp out **2 isolated copies** (`kafka-realtime` + `kafka-bulk`); across our 5 sovereign regions (3 US + 2 EU), that gives **10 identical, air-gapped units**.

---

## 3. Multi-Region Topology: Why 2 Isolated Kafka Clusters Per Region (10 Clusters Total)

Sharing a single Kafka cluster between sub-10ms mission-critical Tier-0 dispatches and massive bulk/retry/OLAP backlogs causes **page-cache eviction, disk I/O contention, and Head-of-Line (HoL) tail-latency spikes**. Every region therefore deploys **two physically isolated 3-AZ KRaft clusters**:

| Regional Cluster | PVC / Broker | Isolation Purpose | Canonical Topics (`RF=3`, `min.insync.replicas=2`) |
| :--- | :---: | :--- | :--- |
| **`kafka-realtime`**<br>(`CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk`) | `100Gi` NVMe | **Ultra-low-latency hot path** — zero disk thrashing from bulk backlogs, retries, or OLAP streams. | • `jobs.dispatch.tier0` (**Band 1 immediate** + due Bands 2–4 P0 Critical Dispatch)<br>• `jobs.staging.ephemeral` (Band 2 `1s–10s` Staging) |
| **`kafka-bulk`**<br>(`CLUSTER_ID: NkU3OEVBNTcwNTJENDM2Qk`) | `200Gi` NVMe | **High-throughput / bursty / durable backlog isolation** — absorbs downstream outage storms, `.deferred` retries, DLQ dumps, and ClickHouse OLAP streams without ever touching Tier-0. | • `jobs.dispatch.tier1`, `jobs.dispatch.tier2` (**Band 1 immediate** + due Bands 2–4)<br>• `jobs.dispatch.{tier0,tier1,tier2}.deferred`<br>• `jobs.dlq.{tier0,tier1,tier2}`<br>• `jobs.ingress.buffered` (Bands 3 & 4 Async Ingest)<br>• `jobs.recurring.project` (Cron Projection)<br>• `jobs.events.lifecycle` (Control Plane / ClickHouse OLAP) |

Across our **5 sovereign regions** (`us-east1`, `us-central1`, `us-west1`, `europe-west1`, `europe-east1`), this yields **10 independent 3-AZ Kafka KRaft clusters** (30 brokers total).

### 3.1. Why One Shared Kafka Cluster Breaks Tier-0 SLOs (3 Failure Modes)

Even when Tier-0 and Tier-2 use *separate topics*, putting them on the **same Kafka brokers** forces them to share the same OS RAM, NVMe disks, and broker thread pools — creating three well-known failure modes:

1. **Page-Cache Eviction (RAM Thrashing)**:
   - Kafka achieves `< 1ms` reads by serving freshly written messages directly out of the **Linux OS Page Cache (RAM)** via zero-copy `sendfile()` — never touching disk.
   - If a lagging ClickHouse OLAP or bulk retry consumer starts reading 30-minute-old messages from `jobs.events.lifecycle` or `*.deferred`, the OS pulls gigabytes of cold data from disk into RAM, **evicting hot `jobs.dispatch.tier0` messages out of the page cache**. Tier-0 reads suddenly fall back to disk (`10–50ms` spikes), blowing our `< 20ms` P99 SLO.
2. **Disk I/O Contention (NVMe Queue Saturation)**:
   - All topics on a broker share the same NVMe volume and I/O queue. During a downstream outage storm (millions of `.deferred` retries + DLQ dumps) or a 10M-job bulk batch submission, heavy sequential writes and log-segment flushes saturate NVMe bandwidth — delaying `acks=all` commit latency for tiny, latency-sensitive Tier-0 jobs.
3. **Head-of-Line (HoL) Tail-Latency Spikes (Broker Thread & Network Queue Contention)**:
   - Each broker has a fixed pool of network threads, request-handler threads, and socket queues. Thousands of giant bulk/OLAP produce and fetch batches pile up in front of tiny Tier-0 requests inside the broker's request queue, causing Tier-0 tail latency to spike even when Tier-0 traffic volume is low.

Splitting **`kafka-realtime`** and **`kafka-bulk`** onto physically separate broker pods and NVMe PVCs eliminates all three failure modes by construction.

---

## 4. Multi-Jurisdiction Architecture (Strict Data Sovereignty)

Task payloads, scheduling triggers, DLQ poison pills, and lifecycle audit streams are legally restricted to their contractual jurisdiction (**GDPR** in EU, **CCPA/FedRAMP** in US).

```text
┌─────────────────── US SOVEREIGN JURISDICTION (3 Regions × 2 Clusters = 6 Clusters / 18 Brokers) ─┐
│  [us-east1:     kafka-realtime + kafka-bulk]  <-- opt-in MirrorMaker 2 -->  [us-central1: 2]     │
│                                                                             [us-west1:    2]     │
└──────────────────────────────────────────────────────────────────────────────────────────────────┘
                          ╳  HARD LEGAL AIR-GAP (Zero US <-> EU Traffic | HTTP 451)  ╳
┌─────────────────── EU SOVEREIGN JURISDICTION (2 Regions × 2 Clusters = 4 Clusters / 12 Brokers) ─┐
│  [europe-west1: kafka-realtime + kafka-bulk]  <-- opt-in MirrorMaker 2 -->  [europe-east1: 2]    │
└──────────────────────────────────────────────────────────────────────────────────────────────────┘

Cluster Count Math:
  • Per Region : 2 isolated clusters (`kafka-realtime` + `kafka-bulk`) × 3 AZ brokers = 6 brokers
  • US Total   : 3 regions × 2 clusters = 6 Kafka clusters (18 brokers across 9 US AZs)
  • EU Total   : 2 regions × 2 clusters = 4 Kafka clusters (12 brokers across 6 EU AZs)
  • Global     : 10 isolated Kafka clusters (30 brokers across 15 AZs)
```

### Sovereignty Enforcement Controls
1. **Physically Air-Gapped Regional Clusters**: Each region runs its own VPC-isolated `kafka-realtime` and `kafka-bulk` KRaft clusters. There is **no cross-border Kafka cluster** and no cross-border broker peering.
2. **Sovereign MirrorMaker 2 Exclusion**: Cross-region **Kafka MirrorMaker 2** operates strictly *within* a legal jurisdiction (e.g., `us-east1 → us-central1` or `europe-west1 → europe-east1`) and **only** for opt-in multi-region DR tenants — never crossing US ↔ EU borders.
3. **Edge Admission Gate (`HTTP 451`)**: Sovereign Envoy Geo-LB + `ingress-service` validate tenant `home_region` before producing any message, rejecting cross-border requests with **`HTTP 451 Unavailable For Legal Reasons`**.

---

## 5. How Writes (Produces) Work

All producers (`ingress-service`, `scheduler-node`, `recurring-engine`, `dispatch-worker` deferral/DLQ paths) produce with **`acks=all`** and **`enable.idempotence=true`**:

```text
Producer Pod (e.g., Scheduler Node in AZ-a)
   │  1. Hashes partition key -> selects Partition P's Leader Broker (e.g., broker-0 in AZ-a)
   ▼
Partition Leader (broker-0, AZ-a)
   ├──► Appends batch to local NVMe log segment (/var/lib/kafka/data)  ──► Local ACK #1
   ├──► ISR Follower (broker-1, AZ-b) fetches & appends over <1ms link ──► Remote ACK #2 ─┐
   └──► ISR Follower (broker-2, AZ-c) fetches & appends over <1ms link ──► Remote ACK #3  │
                                                                                           ▼
   ◄── Returns Producer ACK once min.insync.replicas=2 is satisfied (Leader + ≥1 Remote AZ, < 1ms)
```

- **Why writes must cross 1 AZ even when healthy**: If `acks=1` were used, losing the leader's AZ before follower replication completed would permanently drop committed jobs. Enforcing `RF=3`, `min.insync.replicas=2`, and `acks=all` guarantees **zero data loss** on any single-AZ crash.
- **Partition Key Strategy**:
  - Dispatch & lifecycle topics partition by `tenant_id` / `job_id` hash to spread load evenly across all `P` partitions.
  - `jobs.staging.ephemeral` partitions by `virtual_shard_id` so Band 2 consumers map cleanly to Scheduler Node shard owners.

---

## 6. How Reads (Consumes) Work — KIP-392 Local-AZ Follower Fetching

Cross-AZ network egress is one of the largest cloud costs at 1.5M+ QPS. Our brokers enable `KAFKA_REPLICA_SELECTOR_CLASS=org.apache.kafka.common.replica.RackAwareReplicaSelector` (**KIP-392**), and every `dispatch-worker` pod runs the same `resolve-az-rack` `initContainer` to set `client.rack=<zone>`:

```text
Dispatch Worker Pod (AZ-b, client.rack=us-central1-b)
   │  1. Sends FetchRequest for Partition P0 (whose Leader is in AZ-a!)
   ▼
Kafka Metadata tells worker: "Read from your local-AZ ISR Follower: broker-1 in AZ-b"
   │
   ▼
broker-1 (AZ-b, ISR Follower) ──► Serves full message batch locally inside AZ-b (0 cross-AZ read egress!)
```

```text
Healthy Consumer Group (P=12 partitions, 3 Worker Pods):
  Worker-0 (AZ-a) ◄── owns P0, P1, P2, P3   (reads local AZ-a broker via KIP-392)
  Worker-1 (AZ-b) ◄── owns P4, P5, P6, P7   (reads local AZ-b broker via KIP-392)
  Worker-2 (AZ-c) ◄── owns P8, P9, P10, P11 (reads local AZ-c broker via KIP-392)

If Worker-1 Crashes (CooperativeStickyAssignor — zero stop-the-world pause):
  Worker-0 (AZ-a) ◄── keeps P0..P3 + takes P4, P5
  Worker-2 (AZ-c) ◄── keeps P8..P11 + takes P6, P7
```

- **Zero Cross-AZ Read Bandwidth in Steady State**: Even when a partition's Leader lives in AZ-a, a worker pod running in AZ-b fetches the full payload directly from AZ-b's local ISR follower broker.
- **Strict Single-Partition Ownership**: Within a Consumer Group, each partition is owned by at most **1** worker pod at any moment (`maxReplicas <= P` enforced by HPA/KEDA).
- **Safe Manual Offset Commit**: Workers commit offsets only *after* execution succeeds, is fenced as a duplicate/cancelled job, or is durably handed off to `.deferred` / DLQ — using `CooperativeStickyAssignor` for zero stop-the-world rebalances.

---

## 7. Network Locality: Same-AZ vs. Cross-AZ vs. Cross-Region Traffic

### 7.1. When Does Kafka Traffic Stay In-Zone vs. Go Cross-Zone?

| Traffic Path | Stays In-Zone (Same AZ)? | When Does It Cross AZs (`< 1ms` intra-region)? |
| :--- | :--- | :--- |
| **Reads / Consumes (Healthy)** | **Yes — 100% Same-AZ** | **Never in steady state.** KIP-392 (`RackAwareReplicaSelector` + `client.rack`) routes every worker's `FetchRequest` to the local-AZ ISR follower — even when that partition's Leader lives in another AZ. |
| **Reads / Consumes (Broker Crash)** | **No — Fails Over Cross-AZ** | Only if the consumer's local AZ broker dies (e.g., `broker-1` in AZ-b crashes while AZ-b workers stay up) — consumers transparently fetch from surviving ISR brokers in AZ-a or AZ-c until AZ-b recovers. |
| **Writes / Produces (Producer → Leader)** | **~1/3 Same-AZ, ~2/3 Cross-AZ** | Producers must write to the specific Partition's Leader. Because leaders are spread `1/3` per AZ, a producer in AZ-a hashing to `P0` writes locally to AZ-a, while hashing to `P1` or `P2` sends the produce request over `< 1ms` links to AZ-b or AZ-c. |
| **Writes / Produces (Broker → ISR Replication)** | **Always Crosses ≥1 AZ** | Even when 100% healthy, `acks=all` + `min.insync.replicas=2` requires the Leader to replicate to at least 1 remote-AZ follower before ACKing — guaranteeing zero data loss if the leader's AZ loses power. |

### 7.2. Will There Ever Be Cross-Region Network Calls for Kafka?

| Scenario | Cross-Region Kafka Call? | Explanation |
| :--- | :---: | :--- |
| **Normal Operation (Live Produces & Consumes)** | **No (`0` cross-region calls)** | Every tenant is pinned to its home region (`us-east1`, `europe-west1`, etc.). All producers and consumers talk exclusively to their local region's `kafka-realtime` and `kafka-bulk` clusters. |
| **Full-Region Failover (`us-east1` Dies → `us-central1`)** | **No (`0` live cross-region calls)** | Sovereign Envoy Geo-LB shifts client ingress to `us-central1`, which produces and consumes strictly against `us-central1`'s own local `kafka-realtime` and `kafka-bulk`. |
| **Opt-In Intra-Jurisdiction DR (Background Only)** | **Yes — Async MirrorMaker 2 Only** | The **only** cross-region Kafka traffic is background, asynchronous **Kafka MirrorMaker 2** replicating task-definition/configuration streams between paired regions *inside the same legal jurisdiction* (e.g., `us-east1 → us-central1` or `europe-west1 → europe-east1`) for opt-in DR tenants — completely off the critical path. |
| **Cross-Border (`US ↔ EU`)** | **Never (Hard Prohibition)** | Physically air-gapped VPCs + MirrorMaker 2 sovereignty exclusion guarantee US and EU Kafka clusters never exchange traffic. |

---

## 8. Single-AZ Crash & Self-Healing (`< 500ms`)

| Layer | Impact When AZ-a (`broker-0`) Goes Dark | Autonomous Self-Healing | Recovery |
| :--- | :--- | :--- | :---: |
| **KRaft Controller Quorum** | 1 of 3 controllers offline | Surviving 2 controllers in AZ-b & AZ-c keep `2/3` majority quorum with zero stall. | **`0s` (quorum intact)** |
| **Partition Leaders** | `1/3` of partitions led in AZ-a lose leader | KRaft elects an in-sync follower in AZ-b or AZ-c as new leader; `2/3` of partitions are 100% untouched. | **`< 500ms`** |
| **Produces (`acks=all`)** | Writes continue against AZ-b + AZ-c (`ISR=2 >= min.insync.replicas=2`) | Zero lost messages, zero producer write downtime. | **`0s` downtime** |
| **KIP-392 Consumer Reads** | Workers in AZ-b & AZ-c continue reading local-AZ replicas | Any surviving consumer whose local broker vanished transparently falls back to AZ-b/AZ-c replicas. | **`< 500ms`** |
| **AZ-a Recovery** | `broker-0` rejoins cluster | Catches up missed segments from AZ-b/AZ-c leaders, re-enters ISR, and restores preferred leader balance. | **`0s` downtime** |

---

## 9. Implementation & Deployment Reference

| Plane / Component | File | Purpose |
| :--- | :--- | :--- |
| **`kafka-realtime` (Hot Path)** | [`deploy/k8s/infra/kafka/kafka-realtime/`](../deploy/k8s/infra/kafka/kafka-realtime/) | 3-AZ KRaft StatefulSet (`100Gi` PVCs, `resolve-az-rack`, `RackAwareReplicaSelector`), headless service, `minAvailable: 2` PDB, `topic-init-job` (`tier0` + `staging.ephemeral`) |
| **`kafka-bulk` (Bulk / Deferred / DLQ / OLAP)** | [`deploy/k8s/infra/kafka/kafka-bulk/`](../deploy/k8s/infra/kafka/kafka-bulk/) | 3-AZ KRaft StatefulSet (`200Gi` PVCs, `resolve-az-rack`, `RackAwareReplicaSelector`), headless service, `minAvailable: 2` PDB, `topic-init-job` (11 bulk/retry/DLQ/lifecycle topics) |
| **Rack-Aware Workers & KEDA** | [`deploy/k8s/services/dispatch-worker/`](../deploy/k8s/services/dispatch-worker/) | `client.rack` `initContainer` + Tier 0/1/2 Deployments + HPA & KEDA lag scalers |
| **Rust Kafka Client** | [`libs/kafka-kit/`](../libs/kafka-kit/) | Topic constants, idempotent producer config, and rack-aware consumer abstractions |
