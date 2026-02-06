# 02 — CDC Implementation Guide

> Step-by-step implementation of timestamp-based Change Data Capture across 100 retail store PostgreSQL databases, covering source configuration, extraction patterns, and consolidation merge logic.

---

## Overview

This guide covers the end-to-end CDC implementation from source database preparation through consolidation merge. The pipeline captures all changes to **movement** and **shipment** tables using timestamp-based incremental extraction with a 5-minute polling interval.

```
Extraction Cycle (every 5 minutes):
  
  For each store (parallelized, 10 concurrent):
    1. Read high-water mark for store + table
    2. Query: WHERE updated_at > watermark AND updated_at <= cycle_start
    3. Stage extracted rows in consolidation
    4. Upsert into consolidated table
    5. Advance watermark
    6. Log metrics
```

---

## Source Database Configuration

### Step 1: Schema Preparation

Run the following on **every store database** to establish the CDC contract. This script is idempotent and safe to re-run.

```sql
-- sql/source/00-enable-cdc-tracking.sql
-- Run on: Each of 100 store databases
-- Purpose: Add CDC tracking columns to all WMS tables

DO $$
DECLARE
    target_tables TEXT[] := ARRAY[
        'wms.inventory_movements',
        'wms.shipments',
        'wms.shipment_line_items',
        'wms.location_transfers',
        'wms.receiving_orders',
        'wms.dispatch_orders'
    ];
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY target_tables
    LOOP
        -- Add timestamp columns if not present
        EXECUTE format(
            'ALTER TABLE %s 
             ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
             ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
             ADD COLUMN IF NOT EXISTS _cdc_operation VARCHAR(1) NOT NULL DEFAULT ''I'',
             ADD COLUMN IF NOT EXISTS _store_id VARCHAR(3) NOT NULL DEFAULT current_setting(''app.store_id'')',
            tbl
        );
        
        -- Backfill existing rows (one-time operation)
        EXECUTE format(
            'UPDATE %s SET updated_at = COALESCE(updated_at, created_at, NOW()) 
             WHERE updated_at IS NULL',
            tbl
        );
        
        RAISE NOTICE 'CDC columns configured on %', tbl;
    END LOOP;
END $$;
```

### Step 2: Index Creation

Indexes are critical for extraction performance. Without them, each 5-minute poll scans the full table.

```sql
-- sql/source/01-create-cdc-indexes.sql
-- Run on: Each of 100 store databases
-- Purpose: Create optimized indexes for incremental extraction

-- Primary CDC watermark index (most critical)
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_movements_cdc_watermark
    ON wms.inventory_movements (updated_at)
    INCLUDE (store_id, movement_id, movement_type, sku_code, quantity, 
             from_location, to_location, movement_status)
    WHERE _cdc_operation != 'D';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shipments_cdc_watermark
    ON wms.shipments (updated_at)
    INCLUDE (store_id, shipment_id, shipment_type, carrier_code,
             shipment_status, tracking_number)
    WHERE _cdc_operation != 'D';

-- Composite index for reconciliation queries
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_movements_store_date
    ON wms.inventory_movements (store_id, updated_at DESC);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shipments_store_date
    ON wms.shipments (store_id, updated_at DESC);

-- Partial index for active (non-deleted) records only
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_movements_active
    ON wms.inventory_movements (movement_id)
    WHERE _cdc_operation != 'D' AND movement_status IN ('PENDING', 'IN_TRANSIT');
```

### Step 3: Automatic Timestamp Triggers

```sql
-- sql/source/02-movement-shipment-triggers.sql
-- Run on: Each of 100 store databases
-- Purpose: Automatically update CDC columns on data changes

-- Generic timestamp update function
CREATE OR REPLACE FUNCTION wms.fn_cdc_timestamp_update()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    
    -- Set operation type based on trigger event
    IF TG_OP = 'INSERT' THEN
        NEW._cdc_operation = 'I';
        NEW.created_at = COALESCE(NEW.created_at, NOW());
    ELSIF TG_OP = 'UPDATE' THEN
        -- Detect soft delete
        IF NEW._cdc_operation = 'D' THEN
            NEW._cdc_operation = 'D';
        ELSE
            NEW._cdc_operation = 'U';
        END IF;
    END IF;
    
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Apply trigger to movements table
DROP TRIGGER IF EXISTS trg_movements_cdc ON wms.inventory_movements;
CREATE TRIGGER trg_movements_cdc
    BEFORE INSERT OR UPDATE ON wms.inventory_movements
    FOR EACH ROW
    EXECUTE FUNCTION wms.fn_cdc_timestamp_update();

-- Apply trigger to shipments table
DROP TRIGGER IF EXISTS trg_shipments_cdc ON wms.shipments;
CREATE TRIGGER trg_shipments_cdc
    BEFORE INSERT OR UPDATE ON wms.shipments
    FOR EACH ROW
    EXECUTE FUNCTION wms.fn_cdc_timestamp_update();

-- Apply trigger to shipment line items
DROP TRIGGER IF EXISTS trg_shipment_lines_cdc ON wms.shipment_line_items;
CREATE TRIGGER trg_shipment_lines_cdc
    BEFORE INSERT OR UPDATE ON wms.shipment_line_items
    FOR EACH ROW
    EXECUTE FUNCTION wms.fn_cdc_timestamp_update();
```

---

## Consolidation Database Setup

### Schema Creation

```sql
-- sql/consolidation/00-create-consolidation-schema.sql
-- Run on: Consolidation PostgreSQL Flexible Server
-- Purpose: Create schema for consolidated WMS data

CREATE SCHEMA IF NOT EXISTS consolidation;

-- Watermark tracking table
CREATE TABLE IF NOT EXISTS consolidation._cdc_watermarks (
    store_id        VARCHAR(3)    NOT NULL,
    table_name      VARCHAR(100)  NOT NULL,
    last_watermark  TIMESTAMPTZ   NOT NULL DEFAULT '1970-01-01T00:00:00Z',
    last_row_count  INTEGER       DEFAULT 0,
    last_run_at     TIMESTAMPTZ   DEFAULT NOW(),
    status          VARCHAR(20)   DEFAULT 'ACTIVE',
    PRIMARY KEY (store_id, table_name)
);

-- Initialize watermarks for all 100 stores
INSERT INTO consolidation._cdc_watermarks (store_id, table_name, last_watermark)
SELECT 
    LPAD(s::TEXT, 3, '0') AS store_id,
    t.table_name,
    '1970-01-01T00:00:00Z'::TIMESTAMPTZ
FROM generate_series(1, 100) s
CROSS JOIN (VALUES ('inventory_movements'), ('shipments'), ('shipment_line_items')) AS t(table_name)
ON CONFLICT DO NOTHING;

-- Ingestion audit log
CREATE TABLE IF NOT EXISTS consolidation._cdc_ingestion_log (
    log_id              BIGSERIAL PRIMARY KEY,
    run_id              UUID NOT NULL,
    store_id            VARCHAR(3) NOT NULL,
    table_name          VARCHAR(100) NOT NULL,
    rows_extracted      INTEGER NOT NULL DEFAULT 0,
    rows_inserted       INTEGER NOT NULL DEFAULT 0,
    rows_updated        INTEGER NOT NULL DEFAULT 0,
    rows_soft_deleted   INTEGER NOT NULL DEFAULT 0,
    extraction_start    TIMESTAMPTZ NOT NULL,
    extraction_end      TIMESTAMPTZ NOT NULL,
    watermark_from      TIMESTAMPTZ NOT NULL,
    watermark_to        TIMESTAMPTZ NOT NULL,
    duration_seconds    NUMERIC(10,2),
    status              VARCHAR(20) NOT NULL DEFAULT 'SUCCESS',
    error_message       TEXT,
    created_at          TIMESTAMPTZ DEFAULT NOW()
);

-- Partition ingestion log by month for efficient maintenance
CREATE INDEX idx_ingestion_log_run ON consolidation._cdc_ingestion_log (run_id);
CREATE INDEX idx_ingestion_log_store ON consolidation._cdc_ingestion_log (store_id, created_at DESC);

-- Consolidated movements table (partitioned by store group)
CREATE TABLE consolidation.wms_movements_consolidated (
    store_id            VARCHAR(3)    NOT NULL,
    movement_id         BIGINT        NOT NULL,
    movement_type       VARCHAR(20)   NOT NULL,
    sku_code            VARCHAR(50)   NOT NULL,
    quantity            INTEGER       NOT NULL,
    from_location       VARCHAR(100),
    to_location         VARCHAR(100),
    movement_timestamp  TIMESTAMPTZ   NOT NULL,
    movement_status     VARCHAR(20)   NOT NULL,
    operator_id         VARCHAR(50),
    created_at          TIMESTAMPTZ   NOT NULL,
    updated_at          TIMESTAMPTZ   NOT NULL,
    _cdc_operation      VARCHAR(1)    NOT NULL,
    _ingested_at        TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    _source_updated_at  TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (store_id, movement_id)
) PARTITION BY RANGE (store_id);

-- Create partitions for 10-store groups
DO $$
DECLARE
    i INTEGER;
    start_id TEXT;
    end_id TEXT;
BEGIN
    FOR i IN 0..9 LOOP
        start_id := LPAD(((i * 10) + 1)::TEXT, 3, '0');
        end_id := LPAD(((i + 1) * 10 + 1)::TEXT, 3, '0');
        
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS consolidation.wms_movements_p%s_%s 
             PARTITION OF consolidation.wms_movements_consolidated
             FOR VALUES FROM (%L) TO (%L)',
            start_id, LPAD(((i + 1) * 10)::TEXT, 3, '0'),
            start_id, end_id
        );
    END LOOP;
END $$;
```

### Merge/Upsert Procedure

The core of the consolidation logic — handles insert, update, and soft-delete in a single atomic operation:

```sql
-- sql/consolidation/01-merge-upsert-procedure.sql
-- Purpose: Atomic upsert from staging to consolidated table

CREATE OR REPLACE PROCEDURE consolidation.upsert_movements(
    p_store_id VARCHAR(3),
    p_run_id UUID,
    INOUT p_inserted INTEGER DEFAULT 0,
    INOUT p_updated INTEGER DEFAULT 0,
    INOUT p_soft_deleted INTEGER DEFAULT 0
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_staging_table TEXT;
BEGIN
    v_staging_table := format('consolidation.movements_staging_%s', p_store_id);
    
    -- Perform UPSERT from staging into consolidated
    WITH upsert_result AS (
        INSERT INTO consolidation.wms_movements_consolidated (
            store_id, movement_id, movement_type, sku_code, quantity,
            from_location, to_location, movement_timestamp, movement_status,
            operator_id, created_at, updated_at, _cdc_operation,
            _ingested_at, _source_updated_at
        )
        SELECT 
            store_id, movement_id, movement_type, sku_code, quantity,
            from_location, to_location, movement_timestamp, movement_status,
            operator_id, created_at, updated_at, _cdc_operation,
            NOW(), updated_at
        FROM consolidation.movements_staging
        WHERE store_id = p_store_id
        ON CONFLICT (store_id, movement_id)
        DO UPDATE SET
            movement_type      = EXCLUDED.movement_type,
            sku_code           = EXCLUDED.sku_code,
            quantity           = EXCLUDED.quantity,
            from_location      = EXCLUDED.from_location,
            to_location        = EXCLUDED.to_location,
            movement_timestamp = EXCLUDED.movement_timestamp,
            movement_status    = EXCLUDED.movement_status,
            operator_id        = EXCLUDED.operator_id,
            updated_at         = EXCLUDED.updated_at,
            _cdc_operation     = EXCLUDED._cdc_operation,
            _ingested_at       = NOW(),
            _source_updated_at = EXCLUDED.updated_at
        WHERE consolidation.wms_movements_consolidated.updated_at < EXCLUDED.updated_at
        RETURNING 
            CASE WHEN xmax = 0 THEN 'INSERT' ELSE 'UPDATE' END AS operation,
            _cdc_operation
    )
    SELECT 
        COUNT(*) FILTER (WHERE operation = 'INSERT'),
        COUNT(*) FILTER (WHERE operation = 'UPDATE' AND _cdc_operation != 'D'),
        COUNT(*) FILTER (WHERE _cdc_operation = 'D')
    INTO p_inserted, p_updated, p_soft_deleted
    FROM upsert_result;
    
    -- Clean staging
    DELETE FROM consolidation.movements_staging WHERE store_id = p_store_id;
    
    -- Log metrics
    INSERT INTO consolidation._cdc_ingestion_log (
        run_id, store_id, table_name, rows_inserted, rows_updated, 
        rows_soft_deleted, rows_extracted, extraction_start, extraction_end,
        watermark_from, watermark_to, status
    )
    SELECT 
        p_run_id, p_store_id, 'inventory_movements',
        p_inserted, p_updated, p_soft_deleted,
        p_inserted + p_updated + p_soft_deleted,
        NOW(), NOW(),
        last_watermark, NOW()
    FROM consolidation._cdc_watermarks
    WHERE store_id = p_store_id AND table_name = 'inventory_movements';
    
END;
$$;
```

---

## Extraction Query Patterns

### Standard Incremental Extract

The extraction query used by ADF Copy Activity:

```sql
-- Parameterized: @store_id, @last_watermark, @cycle_end_time
SELECT 
    _store_id AS store_id,
    movement_id,
    movement_type,
    sku_code,
    quantity,
    from_location,
    to_location,
    movement_timestamp,
    movement_status,
    operator_id,
    created_at,
    updated_at,
    _cdc_operation
FROM wms.inventory_movements
WHERE updated_at > @{last_watermark}
  AND updated_at <= @{cycle_end_time}
ORDER BY updated_at ASC;
```

### Why `updated_at <= cycle_end_time`?

The upper bound (`cycle_end_time`) is captured once at pipeline start and used consistently across all store extractions. This prevents:

- **Moving target problem** — rows updated during extraction being partially captured
- **Duplicate processing** — same row appearing in consecutive cycles
- **Gap in watermarks** — ensures next cycle starts exactly where this one ended

### Handling Clock Skew

Source databases may have slight clock drift. The pipeline adds a configurable overlap window:

```yaml
# config/store-registry.yaml (per-store config)
extraction:
  overlap_seconds: 30        # Re-query 30 seconds before last watermark
  max_rows_per_batch: 50000  # Safety limit per extraction
  timeout_seconds: 300       # 5-minute query timeout
  retry_count: 3
  retry_delay_seconds: 60
```

The actual extraction query includes the overlap:

```sql
WHERE updated_at > (@{last_watermark} - INTERVAL '30 seconds')
  AND updated_at <= @{cycle_end_time}
```

The upsert procedure handles duplicates caused by the overlap via the `ON CONFLICT` clause.

---

## ADF Pipeline Configuration

### Parameterized 100-Store Pipeline

```json
{
    "name": "WMS_CDC_100Store_Incremental",
    "properties": {
        "activities": [
            {
                "name": "GetActiveStores",
                "type": "Lookup",
                "typeProperties": {
                    "source": {
                        "type": "AzurePostgreSqlSource",
                        "query": "SELECT store_id, table_name, last_watermark FROM consolidation._cdc_watermarks WHERE status = 'ACTIVE' ORDER BY store_id"
                    },
                    "firstRowOnly": false
                }
            },
            {
                "name": "ForEachStore",
                "type": "ForEach",
                "typeProperties": {
                    "isSequential": false,
                    "batchCount": 10,
                    "items": "@activity('GetActiveStores').output.value",
                    "activities": [
                        {
                            "name": "ExtractStoreData",
                            "type": "Copy",
                            "typeProperties": {
                                "source": {
                                    "type": "AzurePostgreSqlSource",
                                    "query": "SELECT * FROM wms.inventory_movements WHERE updated_at > '@{item().last_watermark}'::timestamptz - INTERVAL '30 seconds' AND updated_at <= '@{pipeline().parameters.cycle_end_time}'::timestamptz ORDER BY updated_at ASC LIMIT 50000"
                                },
                                "sink": {
                                    "type": "AzurePostgreSqlSink",
                                    "writeBatchSize": 5000,
                                    "writeBatchTimeout": "00:05:00",
                                    "tableOption": "autoCreate"
                                }
                            },
                            "linkedServiceName": {
                                "referenceName": "ls_store_@{item().store_id}",
                                "type": "LinkedServiceReference"
                            }
                        },
                        {
                            "name": "UpsertToConsolidated",
                            "type": "SqlServerStoredProcedure",
                            "dependsOn": [
                                {
                                    "activity": "ExtractStoreData",
                                    "dependencyConditions": ["Succeeded"]
                                }
                            ],
                            "typeProperties": {
                                "storedProcedureName": "consolidation.upsert_movements",
                                "storedProcedureParameters": {
                                    "p_store_id": "@{item().store_id}",
                                    "p_run_id": "@{pipeline().RunId}"
                                }
                            }
                        },
                        {
                            "name": "AdvanceWatermark",
                            "type": "SqlServerStoredProcedure",
                            "dependsOn": [
                                {
                                    "activity": "UpsertToConsolidated",
                                    "dependencyConditions": ["Succeeded"]
                                }
                            ],
                            "typeProperties": {
                                "storedProcedureName": "consolidation.advance_watermark",
                                "storedProcedureParameters": {
                                    "p_store_id": "@{item().store_id}",
                                    "p_table_name": "inventory_movements",
                                    "p_new_watermark": "@{pipeline().parameters.cycle_end_time}",
                                    "p_row_count": "@{activity('ExtractStoreData').output.rowsCopied}"
                                }
                            }
                        }
                    ]
                }
            }
        ],
        "parameters": {
            "cycle_end_time": {
                "type": "String",
                "defaultValue": "@utcnow()"
            }
        },
        "concurrency": 1
    }
}
```

### Parallelism Configuration

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `batchCount` (ForEach) | 10 | 10 concurrent store extractions; balances throughput vs. source DB load |
| ADF Managed IR nodes | 4-8 (auto-scale) | Scales with extraction volume; returns to 4 during quiet periods |
| Pipeline concurrency | 1 | Prevents overlapping cycles (next cycle waits for current to finish) |
| Copy batch size | 5,000 rows | Optimal for PostgreSQL → PostgreSQL bulk insert |
| Query timeout | 5 minutes | Prevents runaway queries on large delta extractions |

---

## Handling Edge Cases

### Late-Arriving Data

Stores in areas with intermittent connectivity may have data that arrives after the extraction window. The overlap window (30 seconds) handles minor delays, but for extended outages:

```sql
-- Scheduled reconciliation job (runs daily at 02:00 WIB)
-- Re-extracts last 24 hours for all stores, deduplicates via UPSERT
CALL consolidation.reconcile_store(
    p_store_id := 'ALL',
    p_lookback_hours := 24,
    p_run_id := gen_random_uuid()
);
```

### Schema Drift Detection

Before each extraction cycle, the pipeline validates source schema compatibility:

```sql
-- Schema validation query (run before extraction)
SELECT column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_schema = 'wms' 
  AND table_name = 'inventory_movements'
ORDER BY ordinal_position;
```

If schema differences are detected, the pipeline logs a warning and skips the store until manual review.

### Watermark Reset

If a store requires full re-extraction (e.g., after data corruption fix):

```sql
-- Reset watermark for a specific store + table
UPDATE consolidation._cdc_watermarks
SET last_watermark = '1970-01-01T00:00:00Z',
    status = 'RESYNC'
WHERE store_id = '042'
  AND table_name = 'inventory_movements';

-- The next pipeline cycle will extract all historical data
-- UPSERT ensures no duplicates in consolidated table
```

---

## Monitoring Extraction Health

### Key Metrics per Store

```sql
-- Daily extraction health summary
SELECT 
    store_id,
    table_name,
    COUNT(*) AS extraction_runs,
    SUM(rows_extracted) AS total_rows,
    AVG(duration_seconds)::NUMERIC(10,2) AS avg_duration_sec,
    MAX(watermark_to) AS latest_watermark,
    NOW() - MAX(watermark_to) AS watermark_lag,
    COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_runs
FROM consolidation._cdc_ingestion_log
WHERE created_at >= CURRENT_DATE
GROUP BY store_id, table_name
ORDER BY watermark_lag DESC NULLS FIRST;
```

### Alerting Thresholds

| Metric | Warning | Critical |
|--------|---------|----------|
| Extraction duration (single store) | > 120 seconds | > 300 seconds |
| Watermark lag (store) | > 15 minutes | > 30 minutes |
| Failed consecutive runs (store) | 2 | 5 |
| Zero rows extracted (normally active store) | 3 consecutive cycles | 6 consecutive cycles |
| Total cycle duration (all 100 stores) | > 4 minutes | > 4.5 minutes |

---

> **Next**: [03 — Fabric Mirroring & EventStream](03-fabric-mirroring.md)
