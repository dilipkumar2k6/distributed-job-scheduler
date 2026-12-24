# ScyllaDB 2026.2 Hybrid Architecture: Multi-Jurisdiction, Multi-Region & 3-AZ Read/Write Mechanics

> **Status**: Production Architecture Specification — **ScyllaDB `2026.2` 3-Plane Topology** (Independent 3-AZ Cluster per Region + Per-Tablet Raft Strongly Consistent Tables)  
> **Scope**: Multi-Jurisdiction Data Sovereignty (US & EU), 5-Region Cell Topology, 3-AZ Hybrid Architecture (Leaderless Data + Raft Group 0 Control Plane + Per-Tablet Raft Strongly Consistent Tables), Read/Write Paths, AZ Failover, and Kubernetes Deployment.

---

## 1. Executive Summary: The 3-Plane ScyllaDB `2026.2` Architecture

Modern ScyllaDB (`2026.2`) cleanly separates database execution, cluster consensus, and lifecycle operations into **three distinct planes** — **Data Plane**, **Control Plane**, and **Management Plane**. We deploy **1 Independent, Rack-Aware 3-AZ ScyllaDB `2026.2` Stack (all 3 planes) per Region** — **5 isolated regional stacks** across **2 legal jurisdictions** (`3 US` + `2 EU`) *(see [Section 4.2](#42-multi-region-topology-trade-off-per-region-clusters-vs-multi-dc-per-jurisdiction) for why independent per-region clusters are chosen over a native Multi-DC cluster per jurisdiction)*:

| Plane | Components & Ports | Consensus / Execution Model | Responsibilities in Our Scheduler |
| :--- | :--- | :--- | :--- |
| **1. Data Plane** | `scylla` (`:9042` CQL, `:19042` Shard-Aware CQL) | **Hybrid Dual-Keyspace**:<br>• **`scheduler`**: Leaderless Peer-to-Peer Tablets (`LOCAL_QUORUM` `W=2`, `R=2`)<br>• **`scheduler_strong`**: Leader-Based **Per-Tablet Raft Groups** (`consistency = 'global'`) | • `scheduler.scheduled_jobs` (TWCS) & `job_lookup`: **1.5M+ QPS** writes, local-AZ full-row reads, CDC-ready for intra-jurisdiction DR.<br>• `scheduler_strong.shard_leases`, `shard_progress`, `recurring_job_definitions`: **1-RTT `< 1.5ms`** linearizable commits across 3 AZs. |
| **2. Control Plane** | `scylla` Raft Group 0 (`:7000` / `:7001` intra-node, `:10000` local REST API) + `resolve-az-rack` `initContainer` | **Leader-Based Raft Group 0** (`2/3` AZ majority — mandatory in `2025.2+`) | Serializes DDL (`CREATE`/`ALTER`/`DROP`), node membership/bootstrapping, `GossipingPropertyFileSnitch` rack awareness, and dynamic Tablet placement/rebalancing across the 3 AZs without schema split-brain. |
| **3. Management Plane** | Regional **`scylla-manager`** (`:5080` REST/`sctool`, `:5090` Prometheus) + per-pod **`scylla-manager-agent`** sidecar (`:10001` HTTPS) + `:9180` Scylla metrics | **Strictly Regional & Sovereign** (zero cross-region or cross-border management traffic) | Automated intensity-throttled 3-AZ **anti-entropy repairs**, scheduled incremental **sovereign backups** directly to regional S3/MinIO (`http://minio:9000`), continuous CQL/REST health checks, and 3-AZ HA Prometheus scraping. |

> **Why Two Keyspaces (`scheduler` vs. `scheduler_strong`)?**  
> In ScyllaDB `2026.2`, Strongly Consistent Tables (`consistency = 'global'`) do not yet support CDC or LWT syntax on the same keyspace. Splitting into `scheduler` (high-throughput leaderless job rows + TWCS + CDC) and `scheduler_strong` (linearizable control-plane leases, watermarks, and recurring schedules via Per-Tablet Raft) gives us **both** 1.5M+ QPS leaderless job storage and 1-RTT linearizable Raft consensus on the same 3-AZ cluster.

### 1.1. Core Concepts: Keyspaces, Partitions, Tablets & Shards

#### What Is a Keyspace?
A **Keyspace** is the top-level logical namespace inside a single ScyllaDB cluster (similar to a database/schema in PostgreSQL) that groups related tables **and** defines their **replication strategy, tablet mode, and consistency model**. We deploy **1 single 3-AZ ScyllaDB cluster per region** and create **2 logical keyspaces** inside it:

1. **Standard Leaderless Keyspace (`scheduler`)**: Uses tunable peer-to-peer replication (`LOCAL_QUORUM` `W=2`, `R=2`) with zero single-leader bottleneck, TWCS compaction, and ScyllaDB CDC support — holds `scheduled_jobs` and `job_lookup`.
2. **Strongly Consistent Keyspace (`scheduler_strong`, `consistency = 'global'`)**: Uses **Per-Tablet Raft Groups** where every tablet elects a Raft leader across the 3 AZs for 1-RTT linearizable reads and writes — holds `shard_leases`, `shard_progress`, and `recurring_job_definitions`.

#### Shards vs. Partitions (Why Both Words Are Used)
In distributed systems, **"Shard"** and **"Partition"** refer to the **same fundamental concept**: slicing a large dataset or workload horizontally into smaller independent units so no single node becomes a bottleneck. In our stack, that concept appears at three aligned layers:

| Term | Layer | What It Means Here |
| :--- | :--- | :--- |
| **Virtual Shard (`virtual_shard_id`)** | **Application / Scheduler Layer** | The logical unit of work assigned by the **Scheduler Coordinator** to a **Scheduler Node** (recorded in `scheduler_strong.shard_leases`). Each Scheduler Node owns a subset of virtual shards in its in-memory Timing Wheel and checkpoints progress per `(tenant_id, virtual_shard_id)`. |
| **Partition / Tablet** | **ScyllaDB Storage Layer** | The storage unit distributed across ScyllaDB nodes. Because `virtual_shard_id` is part of our ScyllaDB **Partition Key** `((tenant_id, time_bucket, virtual_shard_id), ...)`, each Scheduler Virtual Shard maps directly to ScyllaDB Partitions (grouped dynamically into Raft-managed **Tablets**), preventing hot spots and enabling sequential NVMe scans. |
| **CPU Core Shard** | **ScyllaDB Node-Internal Layer** | Inside a single ScyllaDB pod, ScyllaDB's Seastar engine pins 1 thread per CPU core (`--smp=2` = 2 core shards per pod); shard-aware CQL (`:19042`) routes queries directly to the exact CPU core owning that partition. |

---

## 2. Single-Unit Architecture: One Self-Contained 3-AZ ScyllaDB Cluster

Before scaling out across multiple regions or jurisdictions, understand **one atomic deployment unit** — a single, physically isolated 3-AZ ScyllaDB `2026.2` cluster inside one region:

```text
┌─────────────────────────── ONE REGIONAL SCYLLADB UNIT (3 AZs, 1 Ring) ───────────────────────────┐
│                                                                                                  │
│   ┌───────────────────────┐   ┌───────────────────────┐   ┌───────────────────────┐              │
│   │ AZ-a: scylla-0        │   │ AZ-b: scylla-1        │   │ AZ-c: scylla-2        │              │
│   │  • Data (:9042/:19042)│◄─►│  • Data (:9042/:19042)│◄─►│  • Data (:9042/:19042)│              │
│   │  • Raft G0 (:7000)    │   │  • Raft G0 (:7000)    │   │  • Raft G0 (:7000)    │              │
│   │  • Agent (:10001)     │   │  • Agent (:10001)     │   │  • Agent (:10001)     │              │
│   │  • 100Gi NVMe PVC     │   │  • 100Gi NVMe PVC     │   │  • 100Gi NVMe PVC     │              │
│   └───────────┬───────────┘   └───────────┬───────────┘   └───────────┬───────────┘              │
│               └───────────────────────────┼───────────────────────────┘                          │
│                                           │                                                      │
│   2 Logical Keyspaces inside this ONE cluster (RF=3: 1 replica per AZ):                          │
│     • `scheduler`        (Leaderless Tablets, LOCAL_QUORUM W=2/R=2, TWCS) -> scheduled_jobs,     │
│                                                                              job_lookup          │
│     • `scheduler_strong` (Per-Tablet Raft, consistency='global', 1-RTT)   -> shard_leases,       │
│                                                                              shard_progress,     │
│                                                                              recurring_job_defs  │
│                                                                                                  │
│   Management Plane: 1 `scylla-manager` (:5080/:5090) -> repairs & backups to local MinIO/S3      │
│   Availability Guard: PodDisruptionBudget (minAvailable: 2) + DoNotSchedule 3-AZ spread          │
└──────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Key Facts About This Single Unit
- **1 Ring, 3 Equal Peers (1 per AZ)**: `scylla-0`, `scylla-1`, and `scylla-2` form one single token/tablet ring with `RF=3`. Every AZ holds a complete copy of all data in this region, so losing any 1 AZ leaves `2/3` quorum intact (`0s` downtime).
- **2 Logical Keyspaces, Not 2 Clusters**: Both `scheduler` (leaderless high-throughput jobs) and `scheduler_strong` (Per-Tablet Raft leases/watermarks) live inside these **exact same 3 pods**.
- **How It Scales Globally**: Our entire planet-scale footprint is simply **5 identical, physically air-gapped copies of this exact unit** — 3 in the US (`us-east1`, `us-central1`, `us-west1`) and 2 in the EU (`europe-west1`, `europe-east1`).

---

## 3. Multi-Jurisdiction Architecture (Strict Data Sovereignty)

Regulatory frameworks (**GDPR** in the EU, **CCPA/FedRAMP** in the US) prohibit tenant job payloads, metadata, and execution state from crossing legal borders — even as encrypted background database or Raft replication traffic.

![Symmetrical Multi-AZ ScyllaDB & Multi-Region Data Sovereignty (US & EU)](assets/zonal_3b_scylladb_symmetric_3az_coordinators.png)

### Four Defense-in-Depth Sovereignty Controls
1. **Physically Air-Gapped Clusters (No Global Gossip or Cross-Border Raft)**:
   - US and EU ScyllaDB clusters share **no gossip ring, no Raft Group 0, and no per-tablet Raft groups**. It is physically impossible for a European row or Raft log entry to replicate to a US node.
2. **Region-Pinned `NetworkTopologyStrategy` Keyspaces**:
   - Every regional cluster binds both `scheduler` and `scheduler_strong` strictly to its own local datacenter:
     ```sql
     -- Plane 1: Leaderless Standard Data Plane (Tablets + TWCS + CDC-compatible)
     CREATE KEYSPACE IF NOT EXISTS scheduler
       WITH replication = {'class': 'NetworkTopologyStrategy', 'europe-west1': 3}
       AND tablets = {'enabled': true}
       AND durable_writes = true;

     -- Plane 3: Leader-Based Per-Tablet Raft Strongly Consistent Data Plane
     CREATE KEYSPACE IF NOT EXISTS scheduler_strong
       WITH replication = {'class': 'NetworkTopologyStrategy', 'europe-west1': 3}
       AND tablets = {'enabled': true}
       AND consistency = 'global'
       AND durable_writes = true;
     ```
3. **Edge Sovereign Routing & `HTTP 451` Fence**:
   - Sovereign Envoy Geo-LB routes US tenants strictly to US regions (`us-east1 → us-central1 → us-west1`) and EU tenants strictly to EU regions (`europe-west1 → europe-east1`).
   - `ingress-service` validates the tenant's residency claim before touching ScyllaDB, rejecting misrouted cross-border requests with **`HTTP 451 Unavailable For Legal Reasons`**.
4. **Region-Locked KMS Encryption & Sovereign Backups**:
   - All NVMe SSTables, commit logs, Raft logs, and snapshots are encrypted with region-bound Customer Managed Keys (CMKs) supporting GDPR crypto-shredding, and backups write exclusively to in-region object storage.

---

## 4. Multi-Region Architecture (5 Autonomous Regional Cells)

### 4.1. Complete 5-Region × 3-AZ Footprint (15 AZs)

| Jurisdiction | Region (`dc`) | Availability Zones (`rack`) | ScyllaDB `2026.2` Cluster | Replication (`scheduler` & `scheduler_strong`) |
| :--- | :--- | :--- | :--- | :--- |
| **US** | `us-east1` | `us-east1-b`, `us-east1-c`, `us-east1-d` | `scylla` (`scheduler-us-east`) | `{'us-east1': 3}` (`tablets=true`) |
| **US** | `us-central1` | `us-central1-a`, `us-central1-b`, `us-central1-c` | `scylla` (`scheduler-us-central`) | `{'us-central1': 3}` (`tablets=true`) |
| **US** | `us-west1` | `us-west1-a`, `us-west1-b`, `us-west1-c` | `scylla` (`scheduler-us-west`) | `{'us-west1': 3}` (`tablets=true`) |
| **EU** | `europe-west1` | `europe-west1-b`, `europe-west1-c`, `europe-west1-d` | `scylla` (`scheduler-eu-west`) | `{'europe-west1': 3}` (`tablets=true`) |
| **EU** | `europe-east1` | `europe-east1-b`, `europe-east1-c`, `europe-east1-d` | `scylla` (`scheduler-eu-east`) | `{'europe-east1': 3}` (`tablets=true`) |

### 4.2. Multi-Region Topology Trade-Off: Per-Region Clusters vs. Multi-DC per Jurisdiction

When deploying ScyllaDB across multiple regions within US and EU sovereignty boundaries, there are two valid architectural topologies *(a single global US+EU cluster is ruled out by GDPR/CCPA data sovereignty)*:

- **Per-Region Independent Clusters (Chosen — 5 Clusters Total)**: Each region (`us-east1`, `us-central1`, `us-west1`, `europe-west1`, `europe-east1`) runs its own completely independent 3-AZ ScyllaDB cluster. Intra-jurisdiction Disaster Recovery uses async **ScyllaDB CDC + Kafka MirrorMaker 2**.
- **Native Multi-DC Cluster per Jurisdiction (Alternative — 2 Clusters Total)**: All regions inside the same jurisdiction join one shared ScyllaDB ring and Raft Group 0 — 1 US Multi-DC cluster (3 DCs: `us-east1` + `us-central1` + `us-west1`) and 1 EU Multi-DC cluster (2 DCs: `europe-west1` + `europe-east1`), replicating natively across DCs via `NetworkTopologyStrategy`.

| Dimension | **Independent 3-AZ Cluster per Region (Chosen)** | **Native Multi-DC Cluster per Jurisdiction (Alternative)** |
| :--- | :--- | :--- |
| **Raft Group 0 & Per-Tablet Raft Quorum (2-DC EU Issue)** | Every region has an odd **3-AZ Raft majority (`2/3`)** locally — both Raft Group 0 and every `scheduler_strong` tablet survive AZ loss with zero stalls. | EU has only **2 regions** (`europe-west1` + `europe-east1` = 6 nodes). Losing 1 EU region leaves 50% (no majority), **stalling both Raft Group 0 AND every `consistency = 'global'` Raft tablet** unless a 3rd EU witness DC is added. |
| **Per-Tablet Raft Write Latency** | Every `scheduler_strong` tablet's 3 Raft replicas live in AZ-a, AZ-b, AZ-c (`< 1ms` intra-region) → **1-RTT `< 1.5ms` linearizable commits**. | `consistency = 'global'` runs a single Raft group across all DCs — every write to `shard_leases` or `shard_progress` would pay **40–100ms cross-WAN Raft consensus**. |
| **Duplicate Job Execution Safety** | Each region owns its own `scheduled_jobs` & `shard_leases` exclusively — **zero risk** of two regions firing the same job. | Replicating `scheduled_jobs` across regions risks multi-region double-firing unless per-home-region keyspaces + active/passive gating are built. |
| **Blast Radius & Cell Autonomy** | A bad schema migration or ScyllaDB upgrade bug is **100% contained** to 1 region. | Shared Raft Group 0 and upgrade lifecycle across all regions in the jurisdiction. |
| **Intra-Jurisdiction DR** | Async **ScyllaDB CDC** (from leaderless `scheduler` keyspace) + **Kafka MirrorMaker 2** (`RTO < 30s`, zero WAN latency on critical path). | Native async cross-DC replication (requires VPC peering + cross-region K8s pod mesh routing). |

---

## 5. Multi-Zone (3-AZ) Topology & Rack-Aware Placement

Inside each region, `scylla-0` (AZ-a), `scylla-1` (AZ-b), and `scylla-2` (AZ-c) form a single **3-AZ cluster** where Kubernetes physical placement and ScyllaDB's `GossipingPropertyFileSnitch` work together so **every Tablet's 3 replicas (both leaderless and Raft-backed) always land in 3 distinct AZs**:

![Rack-Aware ScyllaDB Storage (Parallel Leaderless LOCAL_QUORUM & Sovereignty)](assets/zonal_3_scylladb_rack_aware_storage.png)

1. **Kubernetes Physical Placement ([`deploy/k8s/infra/scylla/statefulset.yaml`](../deploy/k8s/infra/scylla/statefulset.yaml))**:
   - `nodeSelector` pins the StatefulSet to the region (`topology.kubernetes.io/jurisdiction` + `topology.kubernetes.io/region`).
   - `topologySpreadConstraints` enforces `maxSkew: 1` on `topology.kubernetes.io/zone` with `whenUnsatisfiable: DoNotSchedule` — forcing `scylla-0` → AZ-a, `scylla-1` → AZ-b, `scylla-2` → AZ-c.
   - `volumeClaimTemplates` mounts a dedicated `100Gi` persistent NVMe volume (`/var/lib/scylla`) per pod.
   - `PodDisruptionBudget` (`minAvailable: 2`) prevents voluntary node drains/upgrades from ever breaking `2/3` Raft or `LOCAL_QUORUM` majority.
2. **ScyllaDB Logical Rack Awareness (`GossipingPropertyFileSnitch` + Raft Group 0)**:
   - On startup, the `resolve-az-rack` `initContainer` reads the node's `topology.kubernetes.io/region` and `topology.kubernetes.io/zone` labels and writes `/etc/scylla/cassandra-rackdc.properties`:
     ```properties
     dc=us-central1
     rack=us-central1-a
     prefer_local=true
     ```
   - ScyllaDB `2026.2` boots with `--endpoint-snitch=GossipingPropertyFileSnitch` and `--experimental-features=strongly-consistent-tables`.
   - Raft Group 0 (Control Plane) places **1 tablet replica per rack (AZ)** and balances **Per-Tablet Raft leaders** evenly across AZ-a, AZ-b, and AZ-c so no single AZ becomes a leader hotspot.

> **Scaling Beyond 3 Nodes per Region**: For 3 nodes per region (1 node per AZ), a single `StatefulSet` with `maxSkew: 1` produces an exact 1-1-1 AZ split. When scaling to `N > 3` nodes per region (e.g., 9 or 30 nodes = 3–10 nodes per AZ), deploy **1 `StatefulSet` per AZ/rack** (or use the **Scylla Operator**) so each pod's PVC stays permanently pinned to its AZ during rolling upgrades, while Tablets dynamically rebalance data across shards automatically.

---

## 6. How Writes Work (Standard Leaderless vs. Strongly Consistent Raft Tablets)

### 6.1. Standard Data Plane Writes (`scheduler.scheduled_jobs`, `scheduler.job_lookup` — Leaderless `LOCAL_QUORUM`, `W = 2`)

```text
App Pod (AZ-a)
   │  1. Token/tablet-aware + rack-aware driver routes directly to local-AZ replica
   ▼
scylla-0 (AZ-a)  [Coordinator + Local Replica — 0 extra hop]
   ├──► Local NVMe CommitLog + MemTable write  ──► ACK #1 (local, ~0.1ms)
   ├──► Parallel mutation over <1ms AZ link    ──► scylla-1 (AZ-b) ──► ACK #2 ─┐
   └──► Parallel mutation over <1ms AZ link    ──► scylla-2 (AZ-c) ──► ACK #3  │
                                                                                ▼
   ◄── Returns OK as soon as Local ACK #1 + 1st Remote ACK arrive (W=2, < 1ms)
```

- **Why writes cross 1 AZ even when healthy**: If a write stayed local-only (`LOCAL_ONE`), losing AZ-a 1ms later would lose a committed job. `W = 2` guarantees durability in **at least 2 physical AZs**.
- **Hinted Handoff**: If AZ-c is briefly unreachable, AZ-a + AZ-b satisfy `W = 2` with zero errors while buffering bounded Hinted Handoffs for AZ-c.

### 6.2. Strongly Consistent Data Plane Writes (`scheduler_strong.shard_leases`, `shard_progress`, `recurring_job_definitions` — Per-Tablet Raft)

```text
App Pod (any AZ)
   │  1. Leader-aware driver routes directly to this Tablet's Raft Leader
   │     (if sent to a follower replica, follower transparently forwards to the Raft Leader)
   ▼
Tablet Raft Leader (e.g., scylla-1 in AZ-b)
   ├──► Appends entry to local Raft log (AZ-b)
   ├──► Replicates AppendEntries in parallel to Follower (AZ-a) & Follower (AZ-c)
   └──► Commits & applies to state machine as soon as 1 Follower ACKs (2/3 majority, 1 RTT < 1.5ms)
   ◄── Returns linearizable OK to App Pod
```

- **Why this is faster & cleaner than legacy Paxos LWT**: Traditional Paxos LWT required 3–4 network round trips (`Prepare → Promise → Propose → Commit`) and explicit `IF` syntax. Per-Tablet Raft uses a stable elected leader per tablet, committing standard CQL `INSERT`/`UPDATE` in **1 single intra-region RTT** with strict linearizability and ScyllaDB-assigned Raft log timestamps (eliminating client clock-skew LWW anomalies).

---

## 7. How Reads Work (Standard Leaderless vs. Strongly Consistent Raft Tablets)

### 7.1. Standard Data Plane Reads (`scheduler` — Leaderless `LOCAL_QUORUM`, `R = 2`)

```text
App Pod (AZ-a)
   │  1. Rack-aware driver sends read to local-AZ replica
   ▼
scylla-0 (AZ-a)  [Coordinator + Local Replica]
   ├──► Full Row Read from local NVMe / Row Cache  (0 cross-AZ payload transfer!)
   └──► Digest Checksum Read (~32-byte hash only)  ──► scylla-1 (AZ-b)
          └─ (Speculative retry to scylla-2 in AZ-c on tail-latency spike)
```

- **Fast Path (99.9%)**: Local hash matches remote ~32-byte digest → returns local row immediately (**full job payloads never cross AZs on reads**).
- **Mismatch Path**: Fetches full row from remote replica, reconciles via LWW timestamp, returns freshest row, and triggers background **Read Repair**.
- **Optional `LOCAL_ONE` (`R = 1`)**: 100% local-AZ, zero cross-AZ hops for immutable/eventually-consistent lookups.

### 7.2. Strongly Consistent Data Plane Reads (`scheduler_strong` — Per-Tablet Raft Linearizable Reads)
- Leader-aware drivers send `SELECT` directly to the tablet's **Raft leader** (or a follower forwards it to the leader).
- The Raft leader serves a **linearizable read** (confirming leadership via Raft ReadIndex / lease with `2/3` AZ quorum) — guaranteeing every Scheduler Coordinator and Scheduler Node immediately sees the exact latest `fencing_token` and `shard_progress` watermark with zero stale-read windows.

### 7.3. Full Single-AZ Outage Behavior (e.g., AZ-a / `scylla-0` Goes Dark)

| Plane / Operation | Behavior When AZ-a (`scylla-0`) Crashes | Recovery / Downtime |
| :--- | :--- | :---: |
| **Plane 1: Leaderless Reads & Writes (`scheduler`)** | Clients route to `scylla-1` (AZ-b) or `scylla-2` (AZ-c); `LOCAL_QUORUM` (`W=2`, `R=2`) succeeds across AZ-b & AZ-c for **100% of partitions**; Hinted Handoffs buffer mutations for AZ-a. | **`0s` downtime** |
| **Plane 2: Raft Group 0 Control Plane** | Surviving 2 peers in AZ-b & AZ-c hold `2/3` majority; if AZ-a held Group 0 leadership, AZ-b/AZ-c elect a new leader automatically. | **`< 500ms` (quorum intact)** |
| **Plane 3: Per-Tablet Raft (`scheduler_strong`)** | Tablets led in AZ-b or AZ-c (`2/3` of tablets) are **100% unaffected**. Tablets led in AZ-a (`1/3` of tablets) elect a new Raft leader in AZ-b or AZ-c (`2/3` majority), and leader-aware drivers auto-refresh routes. | **`< 500ms` for `1/3` of tablets; `0s` for `2/3`** |
| **AZ-a Recovery** | `scylla-0` rejoins via Raft Group 0; Raft log catch-up + Hinted Handoffs restore full 3-AZ symmetry. | **`0s` downtime** |

---

## 8. Management Plane Architecture (ScyllaDB Manager + Per-Pod Agent)

In production, database reliability requires a dedicated **Management Plane** completely decoupled from client CQL traffic so background maintenance never degrades P99 scheduling latency and backups never cross legal borders:

```text
Regional 3-AZ HA Prometheus (scrapes :9180 on Scylla & :5090 on Scylla Manager)
                           ▲
                           │ /metrics (:5090)
┌──────────────────────────────────────────────────────────┐
│  Regional ScyllaDB Manager (deploy: scylla-manager)      │  ◄── sctool / REST API (:5080)
│  Pinned to local __JURISDICTION__ + __REGION__           │
└──────────────┬─────────────────────────┬─────────────────┘
               │ HTTPS (:10001)          │ CQL (:9042, scylla_manager state)
               ▼                         ▼
┌──────────────────────────────────────────────────────────┐
│  ScyllaDB Pods (scylla-0 AZ-a, scylla-1 AZ-b, scylla-2 AZ-c)
│   ├─ scylla-manager-agent sidecar (:10001)               │
│   │    ├── Local REST API (127.0.0.1:10000) → throttled 3-AZ repairs & health checks
│   │    └── Mounted /var/lib/scylla PVC ─────► Regional MinIO / S3 (sovereign backups)
│   └─ scylla 2026.2 engine (:9042, :19042, :7000, :7001, :9180)
└──────────────────────────────────────────────────────────┘
```

### Core Management Plane Guarantees
1. **Sovereign Per-Region Isolation**: Each of our 5 regions runs its own `scylla-manager` Deployment pinned via `nodeSelector` (`topology.kubernetes.io/jurisdiction` + `topology.kubernetes.io/region`). EU management tasks, backup snapshots, and repair logs never leave the EU region.
2. **Automated Throttled 3-AZ Repairs**: `scylla-manager` orchestrates token-range / tablet-aware anti-entropy repairs across `scylla-0`, `scylla-1`, and `scylla-2` via `scylla-manager-agent` (`:10001` → `127.0.0.1:10000`), keeping repair load bounded below the Data Plane SLA.
3. **Zero-Downtime Sovereign Backups**: `scylla-manager-agent` mounts `/var/lib/scylla` directly inside each pod and streams incremental SSTable snapshots straight to the region's local S3/MinIO endpoint (`http://minio:9000`) with `disk_space_free_min_percent: 10` safety guards.
4. **Unified Telemetry**: Both ScyllaDB pods (`prometheus.io/port: "9180"`) and `scylla-manager` (`prometheus.io/port: "5090"`) expose Prometheus metrics automatically discovered by our regional 3-AZ HA Prometheus StatefulSet.

---

## 9. Storage Engine Optimizations (Tablets, Virtual Sharding, NVMe Scanning & TWCS)

1. **Tablets (`tablets = {'enabled': true}`)**: Replaces legacy static vNodes with fine-grained, Raft-managed dynamic fragments for fast, elastic rebalancing across cores and nodes.
2. **Virtual Sharding (`(tenant_id, time_bucket, virtual_shard_id)`)**: Prevents hot partitions when millions of jobs target the exact same second (e.g., `00:00:00 UTC`).
3. **Sequential NVMe Range Scans**: `CLUSTERING ORDER BY (scheduled_time ASC, job_id ASC)` lets Band 4 Scheduler Loaders stream upcoming jobs sequentially off NVMe.
4. **TimeWindowCompactionStrategy (TWCS)**: Groups SSTables into 1-hour windows on `scheduler.scheduled_jobs` so expired jobs drop whole SSTables at TTL expiry with **zero tombstones**.

![Virtual Sharding (No Hotspots)](assets/scylladb_virtual_sharding_no_hotspots.png)

![TWCS Compaction Lifecycle](assets/scylladb_twcs_compaction_lifecycle.png)

---

## 10. Implementation & Deployment Reference

| Plane | File | Purpose |
| :--- | :--- | :--- |
| **Data + Control + Management (Pods)** | [`deploy/k8s/infra/scylla/statefulset.yaml`](../deploy/k8s/infra/scylla/statefulset.yaml) | `scylladb/scylla:2026.2` (`:9042`, `:19042`, `:7000`, `:7001`, `:10000`, `:9180`), `--experimental-features=strongly-consistent-tables`, `GossipingPropertyFileSnitch`, `resolve-az-rack` `initContainer`, `scylla-manager-agent:3.4` sidecar (`:10001`), `100Gi` PVCs, `nodetool drain` `preStop` |
| **Data + Control + Management (Service)** | [`deploy/k8s/infra/scylla/service-headless.yaml`](../deploy/k8s/infra/scylla/service-headless.yaml) | `publishNotReadyAddresses: true` seed discovery + all Data, Control, and Management ports |
| **Control Plane (Quorum Guard)** | [`deploy/k8s/infra/scylla/pdb.yaml`](../deploy/k8s/infra/scylla/pdb.yaml) | `minAvailable: 2` protecting `2/3` Raft Group 0, Per-Tablet Raft, and `LOCAL_QUORUM` during node drains |
| **Data Plane (Dual-Keyspace Schema)** | [`deploy/k8s/infra/scylla/schema-init-job.yaml`](../deploy/k8s/infra/scylla/schema-init-job.yaml) | Creates region-pinned `scheduler` (leaderless Tablets + TWCS) and `scheduler_strong` (`consistency = 'global'` Per-Tablet Raft) across all 5 tables |
| **Management Plane (Config)** | [`deploy/k8s/infra/scylla/manager-configmap.yaml`](../deploy/k8s/infra/scylla/manager-configmap.yaml) | Regional `scylla-manager.yaml` + `scylla-manager-agent.yaml` (sovereign MinIO/S3 backup endpoint, repair polling & healthcheck config) |
| **Management Plane (Server)** | [`deploy/k8s/infra/scylla/manager-deployment.yaml`](../deploy/k8s/infra/scylla/manager-deployment.yaml) & [`manager-service.yaml`](../deploy/k8s/infra/scylla/manager-service.yaml) | Regional `scylladb/scylla-manager:3.4` Deployment & Service (`:5080` REST/`sctool`, `:5090` Prometheus) pinned to local jurisdiction & region |
| **Regional Overlays** | [`deploy/k8s/environments/`](../deploy/k8s/environments/) | Per-region `op: replace` patches for `jurisdiction`, `region`, and `LOCAL_REGION` across all 5 sovereign regions |
| **Data Plane (Rust Client)** | [`libs/scylla-kit/src/lib.rs`](../libs/scylla-kit/src/lib.rs) | Routes `scheduled_jobs`/`job_lookup` to `scheduler.*` and linearizable `shard_leases`/`shard_progress` to `scheduler_strong.*` |
