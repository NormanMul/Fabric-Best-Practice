# 03 — Fabric Mirroring & EventStream Configuration

> Detailed configuration guide for Microsoft Fabric Mirroring, EventStream, and Real-Time Intelligence components that ingest CDC data from the consolidation layer.

---

## Fabric Real-Time Intelligence Overview

![Fabric RTI Architecture](images/fabric-rti-architecture.png)

*Microsoft Fabric Real-Time Intelligence: Ingest & Process → Analyze & Transform → Visualize & Act, all backed by OneLake*

The Fabric layer serves as the analytical backbone, receiving consolidated CDC events and routing them through both hot-path (Eventhouse) and cold-path (Lakehouse) processing.

---

## Fabric Mirroring Configuration

### What is Fabric Mirroring?

Fabric Mirroring provides automatic, near real-time replication of operational database tables into Fabric OneLake. For our CDC pipeline, it replicates the consolidation PostgreSQL tables into the Fabric Lakehouse, preserving CDC semantics (inserts, updates, deletes).

### Prerequisites for Mirroring

| Requirement | Configuration |
|-------------|---------------|
| PostgreSQL version | 16.x on Azure Flexible Server |
| `wal_level` | `logical` (required for Fabric Mirroring) |
| Fabric capacity | F16 or higher |
| Network connectivity | Private endpoint or gateway to consolidation DB |
| Database user | Dedicated user with `REPLICATION` and `SELECT` privileges |

### Enable Logical Replication on Consolidation DB

```sql
-- Server parameter (Azure Portal or CLI)
-- Set wal_level = logical (requires restart)
ALTER SYSTEM SET wal_level = 'logical';

-- Create dedicated replication user
CREATE ROLE fabric_mirror_user WITH LOGIN REPLICATION PASSWORD NULL;
-- (Use Azure AD auth instead of password)

-- Grant access to consolidation schema
GRANT USAGE ON SCHEMA consolidation TO fabric_mirror_user;
GRANT SELECT ON ALL TABLES IN SCHEMA consolidation TO fabric_mirror_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA consolidation 
    GRANT SELECT ON TABLES TO fabric_mirror_user;

-- Create publication for mirrored tables
CREATE PUBLICATION fabric_wms_publication
FOR TABLE 
    consolidation.wms_movements_consolidated,
    consolidation.wms_shipments_consolidated;
```

### Fabric Mirroring Setup

```powershell
# scripts/deploy/configure-fabric-mirroring.ps1

param(
    [Parameter(Mandatory=$true)]
    [string]$WorkspaceId,
    
    [Parameter(Mandatory=$true)]
    [string]$ConsolidationServer,
    
    [Parameter(Mandatory=$true)]
    [string[]]$MirrorTargets  # "Lakehouse", "Eventhouse"
)

# Step 1: Create Mirrored Database in Fabric
$mirrorConfig = @{
    displayName = "WMS_CDC_Mirror"
    type = "MirroredDatabase"
    definition = @{
        parts = @(
            @{
                path = "mirroring.json"
                payload = @{
                    properties = @{
                        source = @{
                            type = "AzurePostgreSql"
                            connectionString = "Server=$ConsolidationServer;Database=wms_consolidation;Authentication=ActiveDirectoryManagedIdentity"
                            publication = "fabric_wms_publication"
                        }
                        destination = @{
                            type = "Lakehouse"
                            lakehouseName = "wms_bronze_lakehouse"
                        }
                        tableSelections = @(
                            @{ schemaName = "consolidation"; tableName = "wms_movements_consolidated" },
                            @{ schemaName = "consolidation"; tableName = "wms_shipments_consolidated" }
                        )
                    }
                } | ConvertTo-Json -Depth 10
            }
        )
    }
}

# Step 2: Configure initial snapshot + continuous replication
Write-Host "Configuring mirroring: initial snapshot followed by continuous CDC..."
# Mirroring automatically handles:
# - Initial full snapshot of existing data
# - Continuous CDC replication via logical replication
# - Automatic schema evolution for compatible changes
```

### Mirroring Behavior

| Scenario | Mirroring Behavior |
|----------|-------------------|
| INSERT in consolidation | New row appears in Lakehouse Delta table |
| UPDATE in consolidation | Row updated in-place in Delta table (merge on PK) |
| Soft DELETE (`_cdc_operation = 'D'`) | Row updated with delete flag; queryable for audit |
| Column added to source | Auto-added to mirror (schema evolution) |
| Column removed from source | Requires manual mirror reconfiguration |
| Consolidation DB failover | Mirror auto-reconnects after brief pause |

---

## EventStream Configuration

### EventStream Design

EventStream serves as the real-time event router, decoupling CDC ingestion from downstream consumers. It enables parallel delivery to both Eventhouse (hot path) and Lakehouse (cold path).

```
Consolidation DB (CDC via Mirroring)
        │
        ▼
   EventStream: es-wms-cdc-movements
        │
        ├── Route 1: Eventhouse (wms_realtime_db)
        │   └── Table: movements_realtime (7-day retention)
        │
        ├── Route 2: Lakehouse (wms_bronze_lakehouse)
        │   └── Table: bronze_movements (append-only Delta)
        │
        └── Route 3: Activator (wms_alerts)
            └── Rules: SLA breach, anomaly detection
```

### EventStream Configuration

```json
{
    "name": "es-wms-cdc-movements",
    "properties": {
        "source": {
            "type": "MirroredDatabaseCDC",
            "mirrorName": "WMS_CDC_Mirror",
            "tableName": "wms_movements_consolidated",
            "captureMode": "incremental"
        },
        "transformations": [
            {
                "name": "EnrichWithMetadata",
                "type": "ManagedIngest",
                "operations": [
                    {
                        "operationType": "AddField",
                        "field": "_fabric_ingested_at",
                        "expression": "SystemTimestamp()"
                    },
                    {
                        "operationType": "AddField", 
                        "field": "_event_id",
                        "expression": "CreateGuid()"
                    },
                    {
                        "operationType": "Cast",
                        "field": "movement_timestamp",
                        "targetType": "DateTime"
                    }
                ]
            },
            {
                "name": "FilterActiveOnly",
                "type": "Filter",
                "expression": "_cdc_operation != 'D'"
            }
        ],
        "destinations": [
            {
                "name": "ToEventhouse",
                "type": "Eventhouse",
                "database": "wms_realtime_db",
                "table": "movements_realtime",
                "dataFormat": "JSON",
                "flushConditions": {
                    "rowCount": 1000,
                    "timeoutSeconds": 30
                }
            },
            {
                "name": "ToLakehouse",
                "type": "Lakehouse",
                "lakehouse": "wms_bronze_lakehouse",
                "table": "bronze_movements",
                "dataFormat": "Delta",
                "flushConditions": {
                    "rowCount": 5000,
                    "timeoutSeconds": 300
                }
            },
            {
                "name": "ToActivator",
                "type": "Activator",
                "activator": "wms_alerts",
                "eventType": "MovementCDC"
            }
        ]
    }
}
```

### Flush Conditions Tuning

Flush conditions directly impact CU consumption. Aggressive flushing (small batches) increases CU; larger batches reduce CU but increase latency.

| Destination | Row Count | Timeout | Rationale |
|-------------|-----------|---------|-----------|
| Eventhouse | 1,000 | 30 sec | Near real-time for operational dashboards |
| Lakehouse | 5,000 | 5 min | Balanced latency vs. CU for analytical workloads |
| Activator | 1 | 5 sec | Immediate alerting for SLA breaches |

---

## Eventhouse Configuration

### Database & Table Setup

```kql
// sql/fabric/00-kql-realtime-queries.kql
// Create real-time database in Eventhouse

.create table movements_realtime (
    store_id: string,
    movement_id: long,
    movement_type: string,
    sku_code: string,
    quantity: int,
    from_location: string,
    to_location: string,
    movement_timestamp: datetime,
    movement_status: string,
    operator_id: string,
    updated_at: datetime,
    _cdc_operation: string,
    _fabric_ingested_at: datetime,
    _event_id: guid
)

// Retention policy: 7 days for hot-path data
.alter-merge table movements_realtime policy retention 
```
{ "SoftDeletePeriod": "7.00:00:00", "Recoverability": "Enabled" }
```

// Ingestion batching policy (optimize CU)
.alter table movements_realtime policy ingestionbatching
```
{ "MaximumBatchingTimeSpan": "00:00:30", "MaximumNumberOfItems": 1000, "MaximumRawDataSizeMB": 100 }
```

// Materialized view for real-time movement velocity
.create materialized-view MovementVelocityByStore on table movements_realtime
{
    movements_realtime
    | where movement_timestamp > ago(24h)
    | summarize 
        total_movements = count(),
        total_quantity = sum(quantity),
        avg_quantity = avg(quantity),
        inbound = countif(movement_type == "INBOUND"),
        outbound = countif(movement_type == "OUTBOUND"),
        transfers = countif(movement_type == "TRANSFER")
      by store_id, bin(movement_timestamp, 1h)
}
```

### Key KQL Queries

```kql
// Real-time CDC lag monitoring
movements_realtime
| where _fabric_ingested_at > ago(1h)
| summarize 
    avg_lag = avg(datetime_diff('second', _fabric_ingested_at, updated_at)),
    max_lag = max(datetime_diff('second', _fabric_ingested_at, updated_at)),
    p95_lag = percentile(datetime_diff('second', _fabric_ingested_at, updated_at), 95)
  by store_id
| order by avg_lag desc

// Anomaly detection: stores with unusual movement patterns
movements_realtime
| where movement_timestamp > ago(1h)
| summarize movement_count = count() by store_id
| join kind=inner (
    movements_realtime
    | where movement_timestamp between(ago(7d) .. ago(1d))
    | summarize avg_hourly = count() / (24.0 * 6) by store_id
) on store_id
| extend deviation = (movement_count - avg_hourly) / avg_hourly * 100
| where abs(deviation) > 50
| project store_id, movement_count, avg_hourly, deviation
| order by abs(deviation) desc

// Shipment SLA tracking
shipments_realtime
| where shipment_status == "DELIVERED" and actual_delivery > expected_delivery
| summarize 
    sla_breaches = count(),
    avg_delay_hours = avg(datetime_diff('hour', expected_delivery, actual_delivery))
  by store_id, carrier_code
| order by sla_breaches desc
```

---

## Real-Time Dashboard Configuration

### Dashboard Tiles

| Tile | KQL Query | Refresh Rate |
|------|-----------|--------------|
| **CDC Lag Heatmap** | Lag by store (100-cell grid) | 30 seconds |
| **Movement Throughput** | Movements/min last 1 hour | 30 seconds |
| **Shipment Status Distribution** | Active shipments by status | 1 minute |
| **Anomaly Alerts** | Stores with >50% deviation | 1 minute |
| **Top 10 Active SKUs** | Movement volume by SKU | 5 minutes |

### Activator Alert Rules

```json
{
    "rules": [
        {
            "name": "ShipmentSLABreach",
            "condition": "shipment_status == 'SHIPPED' AND datetime_diff('hour', NOW(), expected_delivery) < 2 AND actual_delivery IS NULL",
            "action": "Teams notification to logistics-alerts channel",
            "severity": "High"
        },
        {
            "name": "CDCLagCritical",
            "condition": "avg_lag_seconds > 1200",
            "action": "PagerDuty incident + Teams notification",
            "severity": "Critical"
        },
        {
            "name": "StoreOffline",
            "condition": "last_movement_timestamp < ago(30m) AND store_status == 'ACTIVE'",
            "action": "Teams notification to store-ops channel",
            "severity": "Medium"
        }
    ]
}
```

---

## OneLake Integration

All data ultimately resides in OneLake, Fabric's unified storage layer. The OneLake structure for this deployment:

```
OneLake/
└── wms-cdc-workspace/
    ├── wms_bronze_lakehouse.Lakehouse/
    │   └── Tables/
    │       ├── bronze_movements/          (Delta, append-only)
    │       ├── bronze_shipments/          (Delta, append-only)
    │       └── bronze_shipment_lines/     (Delta, append-only)
    │
    ├── wms_silver_lakehouse.Lakehouse/
    │   └── Tables/
    │       ├── silver_movements/          (Delta, merge-on-write)
    │       ├── silver_shipments/          (Delta, merge-on-write)
    │       └── silver_inventory_snapshot/ (Delta, daily snapshot)
    │
    ├── wms_gold_lakehouse.Lakehouse/
    │   └── Tables/
    │       ├── dim_stores/
    │       ├── dim_skus/
    │       ├── dim_locations/
    │       ├── fact_movements/
    │       ├── fact_shipments/
    │       └── fact_inventory_daily/
    │
    ├── wms_realtime_db.Eventhouse/
    │   └── movements_realtime/
    │   └── shipments_realtime/
    │
    └── WMS_CDC_Mirror.MirroredDatabase/
        └── (auto-managed by Fabric Mirroring)
```

### OneLake Shortcuts

For cross-workspace or external access, OneLake shortcuts provide zero-copy references:

```
# Example: Analytics workspace accesses Gold layer without data duplication
Analytics_Workspace/
└── wms_analytics.Lakehouse/
    └── Tables/
        ├── fact_movements → SHORTCUT → wms_gold_lakehouse/Tables/fact_movements
        └── dim_stores → SHORTCUT → wms_gold_lakehouse/Tables/dim_stores
```

---

## Mirroring Health Monitoring

### Key Metrics to Track

| Metric | Source | Healthy Range |
|--------|--------|---------------|
| Mirroring replication lag | Fabric Admin Portal | < 5 minutes |
| EventStream throughput | EventStream metrics | > 0 events/min per stream |
| Eventhouse ingestion success rate | Eventhouse diagnostics | > 99.9% |
| Lakehouse write latency | Pipeline run history | < 2 minutes per batch |
| OneLake storage growth | Fabric Capacity Metrics | Predictable daily growth |

### Common Failure Modes

| Failure | Detection | Resolution |
|---------|-----------|------------|
| Mirroring paused (source unavailable) | Replication lag spike | Check consolidation DB connectivity; mirror auto-resumes |
| EventStream backpressure | Event queue depth > 10K | Scale EventStream processing units; check destination throughput |
| Eventhouse ingestion failures | Failed ingestion count > 0 | Check schema compatibility; review ingestion mapping |
| Delta table compaction needed | Query performance degradation | Run OPTIMIZE on Lakehouse tables; schedule regular VACUUM |

---

> **Next**: [04 — Medallion Pipeline](04-medallion-pipeline.md)
