# 01 — Architecture Deep-Dive

> Comprehensive architecture documentation for the 100-store WMS CDC pipeline from Azure PostgreSQL Flexible Server to Microsoft Fabric Lakehouse.

---

## System Context

This architecture solves a critical enterprise retail challenge: capturing real-time warehouse movement and shipment changes across 100 geographically distributed stores, consolidating them into a single analytical platform with sub-15-minute latency while minimizing Fabric compute unit (CU) consumption.

### Architecture Diagram

![Architecture Overview](images/architecture-overview.png)

*Three-tier architecture: Source Extraction → Consolidation → Fabric Ingestion with DR failover*

---

## Tier 1 — Source Layer (100 Store Databases)

### Database Topology

Each of the 100 retail stores operates an independent Azure PostgreSQL Flexible Server instance hosting the WMS operational database. These databases are provisioned in the `Southeast Asia` region with zone-redundant high availability.

```
Store Database Naming Convention:
  Server:   psql-wms-store-{NNN}.postgres.database.azure.com
  Database: wms_operations
  Schema:   wms
  
  Where {NNN} = zero-padded store ID (001 through 100)
```

### CDC Strategy: Timestamp-Based Incremental Capture

We deliberately chose **timestamp-based incremental capture** over PostgreSQL logical replication (WAL-based CDC) for the following reasons:

| Factor | Timestamp-Based | WAL-Based (Logical Replication) |
|--------|----------------|----------------------------------|
| Source DB impact | Minimal (indexed reads) | Moderate (WAL retention, replication slots) |
| Operational complexity | Low (standard SQL queries) | High (slot management × 100 databases) |
| Failure recovery | Simple (re-query from last watermark) | Complex (slot recreation, snapshot) |
| Schema evolution | Handled via column detection | Requires publication updates |
| Scale to 100 databases | Linear, parallelizable | 100 replication slots to manage |
| Risk of WAL bloat | None | High if subscriber disconnects |

### Timestamp Contract

Every CDC-eligible table must implement the following contract:

```sql
-- Required columns (enforced by pre-deployment validation)
updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()   -- Indexed, used as watermark
created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()   -- Audit trail
_cdc_operation VARCHAR(1)  NOT NULL DEFAULT 'I'     -- I=Insert, U=Update, D=SoftDelete
_store_id      VARCHAR(3)  NOT NULL                 -- Store identifier injected at source

-- Required index for efficient incremental extraction
CREATE INDEX CONCURRENTLY idx_{table}_cdc_watermark 
    ON wms.{table} (updated_at) 
    WHERE _cdc_operation != 'D';
```

### Soft Delete Pattern

Physical deletes are prohibited in CDC-tracked tables. All deletes are captured as soft deletes:

```sql
-- Instead of DELETE, the application issues:
UPDATE wms.inventory_movements
SET _cdc_operation = 'D',
    updated_at = NOW(),
    movement_status = 'CANCELLED'
WHERE movement_id = $1;
```

This ensures the consolidation layer always sees the "delete" as an update with a new `updated_at` timestamp, preventing data loss in the incremental pipeline.

---

## Tier 2 — Consolidation Layer

### Why Consolidate Before Fabric?

Feeding 100 individual PostgreSQL connections directly into Fabric would result in:

- **100× EventStream instances** — each consuming base CU even when idle
- **Uncoordinated micro-batches** — causing CU spike storms
- **Schema drift risk** — 100 databases evolving independently
- **Monitoring nightmare** — 100 separate lag metrics to track

The consolidation layer solves this by merging all 100 streams into a single, schema-validated, deduplicated table before Fabric ingestion.

### Consolidation Architecture

```
  100 Store PostgreSQL Flex Servers
           │
           │  ADF Parameterized Pipeline (ForEach Store)
           │  5-minute schedule, Managed IR (4-8 nodes auto-scale)
           ▼
  ┌─────────────────────────────────────────────┐
  │  Consolidation PostgreSQL Flexible Server    │
  │                                              │
  │  Schema: consolidation                       │
  │  ├── wms_movements_consolidated              │
  │  │   (PK: store_id + movement_id)            │
  │  │   (Partitioned by store_id range)         │
  │  ├── wms_shipments_consolidated              │
  │  │   (PK: store_id + shipment_id)            │
  │  │   (Partitioned by store_id range)         │
  │  ├── _cdc_watermarks                         │
  │  │   (High-water marks per store per table)  │
  │  └── _cdc_ingestion_log                      │
  │      (Audit trail of all extraction runs)    │
  └─────────────────────────────────────────────┘
```

### ADF Pipeline Design

The parameterized ADF pipeline executes the following for each store:

```
ForEach (store in store_registry):
  1. Lookup: Get last watermark from _cdc_watermarks WHERE store_id = {store}
  2. Copy Activity: 
       Source: SELECT * FROM wms.inventory_movements 
               WHERE updated_at > @{watermark} AND updated_at <= @{pipeline_start_time}
       Sink:   consolidation.wms_movements_staging_{store_id}
  3. Stored Procedure: CALL consolidation.upsert_movements(@store_id)
       - MERGE/UPSERT into wms_movements_consolidated
       - Handles INSERT, UPDATE, soft-DELETE
       - Deduplicates on (store_id, movement_id)
  4. Update Watermark: UPDATE _cdc_watermarks SET last_watermark = @{pipeline_start_time}
  5. Log: INSERT INTO _cdc_ingestion_log (store_id, table_name, rows_extracted, duration)
```

### Partitioning Strategy

Consolidation tables use range partitioning on `store_id` for optimal query performance and maintenance:

```sql
-- Parent table
CREATE TABLE consolidation.wms_movements_consolidated (
    store_id         VARCHAR(3)   NOT NULL,
    movement_id      BIGINT       NOT NULL,
    movement_type    VARCHAR(20)  NOT NULL,
    sku_code         VARCHAR(50)  NOT NULL,
    quantity         INTEGER      NOT NULL,
    from_location    VARCHAR(100),
    to_location      VARCHAR(100),
    movement_timestamp TIMESTAMPTZ NOT NULL,
    movement_status  VARCHAR(20)  NOT NULL,
    operator_id      VARCHAR(50),
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL,
    _cdc_operation   VARCHAR(1)   NOT NULL,
    _ingested_at     TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (store_id, movement_id)
) PARTITION BY RANGE (store_id);

-- Partition per 10-store group
CREATE TABLE consolidation.wms_movements_p001_010 
    PARTITION OF consolidation.wms_movements_consolidated
    FOR VALUES FROM ('001') TO ('011');
-- ... repeat for 011-020, 021-030, etc.
```

---

## Tier 3 — Microsoft Fabric Layer

### Fabric Real-Time Intelligence Architecture

![Fabric RTI Architecture](images/fabric-rti-architecture.png)

*Fabric Real-Time Intelligence: EventStream → Eventhouse + Lakehouse → Power BI, Activator, KQL, Real-Time Dashboard*

### Component Responsibilities

| Component | Role in WMS CDC Pipeline |
|-----------|-------------------------|
| **EventStream** | Ingests CDC events from consolidation PostgreSQL via Fabric Mirroring; routes to Eventhouse and Lakehouse simultaneously |
| **Mirroring** | Automatically replicates consolidation tables into Fabric with CDC semantics (insert/update/delete tracking) |
| **Eventhouse** | Hot-path storage for real-time KQL queries on movement and shipment data (last 7 days) |
| **Lakehouse** | Cold-path storage implementing medallion architecture (Bronze → Silver → Gold) for historical analytics |
| **KQL Queryset** | Pre-built analytical queries for movement velocity, shipment SLA tracking, inventory discrepancy detection |
| **Real-Time Dashboard** | Operational dashboards refreshing every 30 seconds for warehouse managers |
| **Power BI** | Executive dashboards, trend analysis, cross-store performance comparison |
| **Activator** | Event-driven alerts: shipment delays, inventory anomalies, SLA breaches |
| **OneLake** | Unified data lake storage backing all Fabric workloads |

### Data Flow Through Fabric

```
Consolidation PostgreSQL
        │
        │  Fabric Mirroring (automatic CDC replication)
        ▼
   EventStream
        │
        ├──────────────────┐
        ▼                  ▼
   Eventhouse          Lakehouse (Bronze)
   (Hot Path)              │
        │                  ▼
        │            Notebook: Transform
        │            & Write to Silver
        │                  │
        │                  ▼
        │            Lakehouse (Silver)
        │                  │
        │                  ▼
        │            Notebook: Enrich
        │            & Write to Gold
        │                  │
        ├──────────────────┘
        ▼
   Power BI / Activator / Real-Time Dashboard
```

---

## Disaster Recovery & Backup Strategy

### DR Architecture

The architecture implements a multi-tier backup strategy:

| Tier | Component | RPO | RTO | Mechanism |
|------|-----------|-----|-----|-----------|
| **Tier 0** | Source stores | 0 min | Auto | Zone-redundant HA (PostgreSQL Flex built-in) |
| **Tier 1** | Consolidation DB | 5 min | 15 min | Continuous backup + geo-replication |
| **Tier 2** | Fabric Lakehouse | 5 min | 30 min | OneLake geo-redundant storage (GRS) |
| **Tier 3** | Atlanta PostgreSQL Flex | 15 min | 1 hr | Cross-region Fabric Mirroring target |
| **Tier 4** | Blob Storage (archive) | 1 hr | 4 hr | Nightly export to cool/archive blob |

### Failover Scenarios

**Scenario: Single store database failure**
- Impact: CDC extraction for 1/100 stores pauses
- Detection: ADF pipeline failure alert within 5 minutes
- Recovery: PostgreSQL Flex auto-failover to standby; pipeline auto-retries with exponential backoff

**Scenario: Consolidation database failure**
- Impact: All CDC ingestion pauses; Fabric data becomes stale
- Detection: EventStream lag alert within 10 minutes
- Recovery: Failover to geo-replica; update ADF connection strings via Key Vault rotation

**Scenario: Fabric capacity exhaustion**
- Impact: EventStream throttling; pipeline rejections
- Detection: CU utilization > 8000% peak alert
- Recovery: Enable autoscale burst; defer non-critical workloads; escalate to capacity upgrade

---

## Network Architecture

### Connectivity Model

```
┌────────────────────────────────────────────────────────┐
│  Azure Virtual Network: vnet-wms-prod (10.0.0.0/16)   │
│                                                         │
│  ┌──────────────────┐  ┌──────────────────────────┐    │
│  │ Subnet: stores   │  │ Subnet: consolidation    │    │
│  │ 10.0.1.0/24      │  │ 10.0.2.0/24              │    │
│  │                   │  │                           │    │
│  │ PostgreSQL Flex   │  │ PostgreSQL Flex (consol.) │    │
│  │ (100 servers)     │  │ ADF Managed IR            │    │
│  │ Private Endpoints │  │ Private Endpoints          │    │
│  └──────────────────┘  └──────────────────────────┘    │
│                                                         │
│  ┌──────────────────────────────────────────────┐      │
│  │ Subnet: fabric-gateway  10.0.3.0/24          │      │
│  │ Fabric On-Premises Data Gateway              │      │
│  │ (for Mirroring to Fabric)                    │      │
│  └──────────────────────────────────────────────┘      │
└────────────────────────────────────────────────────────┘
         │
         │  Private Link / VNet Integration
         ▼
   Microsoft Fabric (SaaS) — F16 Capacity
```

### Security Controls

| Control | Implementation |
|---------|---------------|
| Encryption at rest | Azure Storage encryption (AES-256) for all databases |
| Encryption in transit | TLS 1.3 enforced on all PostgreSQL connections |
| Authentication | Azure AD + Managed Identity (no passwords in pipelines) |
| Secret management | Azure Key Vault with automatic rotation |
| Network isolation | Private endpoints for all data services; no public endpoints |
| RBAC | Workspace-level roles in Fabric; database-level roles in PostgreSQL |

---

## Capacity Planning

### Sizing Assumptions (100 Stores)

| Metric | Value | Basis |
|--------|-------|-------|
| Avg daily movements per store | 5,000 | Historical WMS data |
| Avg daily shipments per store | 500 | Historical logistics data |
| Peak multiplier (month-end) | 3× | Inventory count periods |
| Avg row size (movements) | 512 bytes | Schema + overhead |
| Avg row size (shipments) | 1 KB | JSON line items |
| Daily data volume | ~300 MB | 100 × (5000 × 512B + 500 × 1KB) |
| Monthly data volume | ~9 GB | 30 × daily |
| Annual data volume | ~110 GB | 365 × daily |

### Fabric F16 Capacity Allocation

| Workload | CU Budget (%) | Notes |
|----------|---------------|-------|
| EventStream ingestion | 15% | 5-min micro-batch windows |
| Mirroring replication | 10% | Continuous CDC replication |
| Lakehouse notebooks (Bronze → Gold) | 25% | Scheduled transformations |
| KQL / Eventhouse queries | 15% | Real-time dashboards |
| Power BI dataset refresh | 20% | Hourly refresh schedule |
| Buffer / burst headroom | 15% | Month-end peak absorption |

---

## Decision Records

### ADR-001: Timestamp CDC over WAL-based CDC

**Status**: Accepted  
**Context**: Need reliable CDC from 100 PostgreSQL databases with minimal operational overhead.  
**Decision**: Use `updated_at` timestamp watermarks instead of PostgreSQL logical decoding.  
**Consequences**: Requires soft-delete pattern (no physical deletes); slightly higher extraction latency (5-min batch vs. near-real-time WAL); significantly lower operational risk and maintenance burden.

### ADR-002: Single Consolidation Layer

**Status**: Accepted  
**Context**: Must balance real-time latency against Fabric CU cost.  
**Decision**: Consolidate all 100 stores into a single PostgreSQL before Fabric ingestion.  
**Consequences**: Adds ~5 minutes latency per cycle; reduces Fabric CU consumption by 60-70%; simplifies schema governance; creates single point that requires HA configuration.

### ADR-003: F16 SKU with Burst Strategy

**Status**: Accepted  
**Context**: Need cost-effective Fabric capacity for 100-store workload.  
**Decision**: Start with F16 SKU; leverage burst/smoothing rather than upgrading to F32.  
**Consequences**: Requires careful workload scheduling; Copilot-assisted optimization; proactive capacity monitoring. Upgrade path to F32 documented if sustained utilization exceeds 60%.

---

> **Next**: [02 — CDC Implementation Guide](02-cdc-implementation.md)
