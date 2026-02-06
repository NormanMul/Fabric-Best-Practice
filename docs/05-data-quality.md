# 05 — Data Quality & Discrepancy Management

> Comprehensive data quality framework for ensuring accuracy, completeness, and consistency across the 100-store WMS CDC pipeline — from source extraction through Gold layer consumption.

---

## DQ Framework Overview

Data quality in a 100-store CDC pipeline presents unique challenges: each store is an independent system with its own data entry patterns, timezone handling, and operational quirks. The DQ framework operates at four checkpoints.

```
Source Stores        Consolidation         Fabric Bronze         Silver/Gold
     │                    │                     │                    │
     ▼                    ▼                     ▼                    ▼
 ┌────────┐         ┌──────────┐          ┌──────────┐         ┌──────────┐
 │ DQ-L0  │         │  DQ-L1   │          │  DQ-L2   │         │  DQ-L3   │
 │ Source  │         │ Consol.  │          │ Bronze   │         │ Silver   │
 │ Checks │         │ Checks   │          │ Gate     │         │ Gate     │
 │        │         │          │          │          │         │          │
 │• Schema│         │• Row     │          │• Format  │         │• Business│
 │  valid │         │  counts  │          │  valid   │         │  rules   │
 │• Index │         │• Dedup   │          │• Type    │         │• Cross-  │
 │  health│         │  check   │          │  check   │         │  table   │
 │• Trggr │         │• Watermark│         │• Range   │         │• Trend   │
 │  active│         │  gaps    │          │  check   │         │  anomaly │
 └────────┘         └──────────┘          └──────────┘         └──────────┘
```

---

## DQ-L0: Source Database Health

### Automated Health Check (per store)

```sql
-- scripts/monitoring/source-dq-check.sql
-- Run: Every 30 minutes per store via ADF diagnostic pipeline

-- Check 1: CDC trigger is active
SELECT tgname, tgenabled 
FROM pg_trigger 
WHERE tgname LIKE 'trg_%_cdc' AND tgenabled != 'O';

-- Check 2: Index health (no bloated indexes)
SELECT 
    schemaname, tablename, indexname,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size,
    idx_scan AS times_used
FROM pg_stat_user_indexes
WHERE schemaname = 'wms'
ORDER BY pg_relation_size(indexrelid) DESC;

-- Check 3: No orphaned updated_at (NULLs)
SELECT 
    'inventory_movements' AS table_name,
    COUNT(*) FILTER (WHERE updated_at IS NULL) AS null_updated_at,
    COUNT(*) FILTER (WHERE _store_id IS NULL OR _store_id = '') AS null_store_id,
    COUNT(*) AS total_rows
FROM wms.inventory_movements;

-- Check 4: Timestamp distribution (detect clock issues)
SELECT 
    date_trunc('hour', updated_at) AS hour_bucket,
    COUNT(*) AS row_count
FROM wms.inventory_movements
WHERE updated_at > NOW() - INTERVAL '24 hours'
GROUP BY 1
ORDER BY 1 DESC;
```

---

## DQ-L1: Consolidation Reconciliation

### Row Count Reconciliation

The most critical DQ check — ensures no data loss between source and consolidation.

```sql
-- sql/consolidation/02-dedup-reconciliation.sql
-- Reconciliation procedure: compares source counts with consolidated counts

CREATE OR REPLACE PROCEDURE consolidation.reconcile_counts(
    p_date DATE DEFAULT CURRENT_DATE,
    p_tolerance_pct NUMERIC DEFAULT 0.01  -- 1% tolerance
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_store RECORD;
    v_source_count BIGINT;
    v_consol_count BIGINT;
    v_diff_pct NUMERIC;
BEGIN
    FOR v_store IN 
        SELECT DISTINCT store_id FROM consolidation._cdc_watermarks 
        WHERE status = 'ACTIVE'
    LOOP
        -- Get consolidated count for the date
        SELECT COUNT(*) INTO v_consol_count
        FROM consolidation.wms_movements_consolidated
        WHERE store_id = v_store.store_id
          AND updated_at::DATE = p_date;
        
        -- Compare with source count (via linked server query)
        -- In practice, source counts are captured during extraction
        SELECT COALESCE(SUM(rows_extracted), 0) INTO v_source_count
        FROM consolidation._cdc_ingestion_log
        WHERE store_id = v_store.store_id
          AND table_name = 'inventory_movements'
          AND extraction_start::DATE = p_date
          AND status = 'SUCCESS';
        
        -- Calculate discrepancy
        IF v_source_count > 0 THEN
            v_diff_pct := ABS(v_consol_count - v_source_count)::NUMERIC / v_source_count;
        ELSE
            v_diff_pct := 0;
        END IF;
        
        -- Log reconciliation result
        INSERT INTO consolidation._dq_reconciliation_log (
            check_date, store_id, table_name,
            source_count, consolidated_count, difference_pct,
            status
        ) VALUES (
            p_date, v_store.store_id, 'inventory_movements',
            v_source_count, v_consol_count, v_diff_pct,
            CASE 
                WHEN v_diff_pct > p_tolerance_pct THEN 'DISCREPANCY'
                WHEN v_source_count = 0 AND v_consol_count = 0 THEN 'NO_DATA'
                ELSE 'OK'
            END
        );
        
        -- Alert on discrepancy
        IF v_diff_pct > p_tolerance_pct THEN
            RAISE WARNING 'DISCREPANCY: Store % - Source: %, Consolidated: %, Diff: %%',
                v_store.store_id, v_source_count, v_consol_count, 
                ROUND(v_diff_pct * 100, 2);
        END IF;
    END LOOP;
END;
$$;
```

### Watermark Gap Detection

Identifies stores where extraction may have skipped time windows:

```sql
-- Detect gaps in watermark progression
WITH watermark_progression AS (
    SELECT 
        store_id,
        table_name,
        watermark_from,
        watermark_to,
        LAG(watermark_to) OVER (
            PARTITION BY store_id, table_name 
            ORDER BY extraction_start
        ) AS prev_watermark_to,
        EXTRACT(EPOCH FROM (watermark_from - LAG(watermark_to) OVER (
            PARTITION BY store_id, table_name 
            ORDER BY extraction_start
        ))) AS gap_seconds
    FROM consolidation._cdc_ingestion_log
    WHERE created_at >= CURRENT_DATE - INTERVAL '7 days'
      AND status = 'SUCCESS'
)
SELECT 
    store_id, table_name,
    prev_watermark_to AS gap_start,
    watermark_from AS gap_end,
    gap_seconds,
    ROUND(gap_seconds / 60.0, 1) AS gap_minutes
FROM watermark_progression
WHERE gap_seconds > 600  -- Gaps larger than 10 minutes
ORDER BY gap_seconds DESC;
```

---

## DQ-L2: Bronze Gate Rules

| Rule ID | Rule Name | Check | Threshold | Action on Failure |
|---------|-----------|-------|-----------|-------------------|
| BZ-001 | PK Completeness | `store_id` and `movement_id` NOT NULL | 100% | Quarantine batch |
| BZ-002 | Store ID Validity | `store_id` matches `^0[0-9]{2}$\|^100$` | 100% | Quarantine rows |
| BZ-003 | Movement Type Enum | Value in allowed set | 99.5% | Log & pass |
| BZ-004 | Quantity Range | quantity > 0 (except ADJUSTMENT) | 99% | Log & pass |
| BZ-005 | Timestamp Sanity | Between 2020-01-01 and NOW() | 99.9% | Quarantine rows |
| BZ-006 | Batch Uniqueness | No duplicate (store_id, movement_id) in batch | 100% | Deduplicate |
| BZ-007 | Schema Stability | Column count and types match expected | 100% | Block pipeline |
| BZ-008 | Freshness | Data timestamp within last 30 minutes | 95% | Warning alert |

### Quarantine Table

```sql
CREATE TABLE IF NOT EXISTS wms_bronze_lakehouse._dq_quarantine (
    quarantine_id       STRING      NOT NULL,
    source_table        STRING      NOT NULL,
    store_id            STRING,
    record_key          STRING,     -- Concatenated business key
    failed_rules        ARRAY<STRING>,
    raw_record          STRING,     -- JSON serialization of original row
    quarantined_at      TIMESTAMP   NOT NULL DEFAULT current_timestamp(),
    resolution_status   STRING      DEFAULT 'PENDING',  -- PENDING, FIXED, DISCARDED
    resolved_at         TIMESTAMP,
    resolved_by         STRING
)
USING DELTA
PARTITIONED BY (date_format(quarantined_at, 'yyyy-MM'));
```

---

## DQ-L3: Silver Gate Rules

| Rule ID | Rule Name | Check | Threshold | Action on Failure |
|---------|-----------|-------|-----------|-------------------|
| SV-001 | Referential Integrity | Every `store_id` exists in reference data | 100% | Block & alert |
| SV-002 | Business Key Uniqueness | No duplicate (store_id, movement_id) in Silver | 100% | Merge conflict investigation |
| SV-003 | Movement Sequence | OUTBOUND qty ≤ available inventory | 95% | Warning + flag |
| SV-004 | Temporal Order | `created_at` ≤ `updated_at` | 99.9% | Fix & log |
| SV-005 | Cross-Table Consistency | Shipment line items sum = shipment total_qty | 98% | Reconciliation alert |
| SV-006 | Trend Anomaly | Daily movement count within 3σ of 30-day mean | 90% | Investigation alert |
| SV-007 | Completeness Score | All required fields populated | 98% | Log & pass |

### Trend Anomaly Detection

```python
# Detect stores with anomalous daily movement volumes
from pyspark.sql.functions import *

df_daily = spark.sql("""
    SELECT 
        store_id,
        movement_date,
        COUNT(*) AS daily_count
    FROM wms_silver_lakehouse.silver_movements
    WHERE movement_date >= current_date() - INTERVAL 30 DAYS
    GROUP BY store_id, movement_date
""")

# Calculate 30-day statistics per store
df_stats = df_daily.groupBy("store_id").agg(
    avg("daily_count").alias("mean_daily"),
    stddev("daily_count").alias("stddev_daily")
)

# Join today's count with historical stats
df_anomaly = df_daily \
    .filter(col("movement_date") == current_date()) \
    .join(df_stats, "store_id") \
    .withColumn("z_score", 
        (col("daily_count") - col("mean_daily")) / col("stddev_daily")
    ) \
    .filter(abs(col("z_score")) > 3)

if df_anomaly.count() > 0:
    print("⚠️ ANOMALY DETECTED — Stores with unusual movement volumes:")
    df_anomaly.select(
        "store_id", "daily_count", "mean_daily", "stddev_daily", "z_score"
    ).show()
```

---

## Data Lag Monitoring

### Lag Measurement Points

```
                                                    End-to-end lag
  ◄──────────────────────────────────────────────────────────────────────►
  
  Source DB          ADF Extract      Consolidation     Fabric Mirror     Silver
  updated_at         copy_start       upsert_complete   mirrored_at       processed_at
      │                  │                 │                 │                │
      ├──── Lag A ───────┤                 │                 │                │
      │   (extraction)   ├─── Lag B ───────┤                 │                │
      │                  │  (consolidation)├──── Lag C ──────┤                │
      │                  │                 │   (mirroring)   ├─── Lag D ──────┤
      │                  │                 │                 │  (processing)  │
```

### Lag Monitoring Query

```kql
// Eventhouse KQL: Real-time lag monitoring
movements_realtime
| where _fabric_ingested_at > ago(1h)
| extend 
    source_to_fabric_lag = datetime_diff('second', _fabric_ingested_at, updated_at),
    source_to_fabric_lag_min = datetime_diff('minute', _fabric_ingested_at, updated_at)
| summarize 
    avg_lag_sec = avg(source_to_fabric_lag),
    p50_lag_sec = percentile(source_to_fabric_lag, 50),
    p95_lag_sec = percentile(source_to_fabric_lag, 95),
    p99_lag_sec = percentile(source_to_fabric_lag, 99),
    max_lag_sec = max(source_to_fabric_lag),
    record_count = count()
  by store_id
| extend 
    sla_status = iff(p95_lag_sec > 900, "BREACH", "OK")  // 15-min SLA
| order by avg_lag_sec desc
```

### Lag SLA Definition

| Segment | Lag Budget | Measurement |
|---------|-----------|-------------|
| Source → ADF extraction | ≤ 5 min | Pipeline trigger to copy start |
| ADF extraction → Consolidation | ≤ 2 min | Copy complete to upsert complete |
| Consolidation → Fabric Mirror | ≤ 5 min | Upsert complete to mirror complete |
| Fabric Mirror → Silver ready | ≤ 3 min | Mirror event to Silver notebook end |
| **Total end-to-end** | **≤ 15 min** | Source `updated_at` to Silver `processed_at` |

---

## Discrepancy Resolution Runbook

### Scenario 1: Row Count Mismatch (Source vs. Consolidated)

**Symptoms**: Reconciliation check shows >1% difference for a store.

```
Step 1: Identify affected time range
  → Query _cdc_ingestion_log for the store's recent extractions
  → Compare extracted row counts with consolidated counts

Step 2: Check for watermark gaps
  → Run watermark gap detection query
  → If gap found: trigger backfill extraction for the missing window

Step 3: Check for duplicate prevention
  → Run: SELECT store_id, movement_id, COUNT(*) 
         FROM consolidation.wms_movements_consolidated 
         WHERE store_id = '{STORE}' GROUP BY 1,2 HAVING COUNT(*) > 1
  → If duplicates found: investigate upsert logic

Step 4: Validate source data
  → Direct query to source store database
  → Compare row-by-row for the discrepant time range
  → Identify missing/extra records

Step 5: Resolution
  → If missing in consolidation: reset watermark, re-extract
  → If extra in consolidation: investigate duplicate trigger firing
  → Document in _dq_reconciliation_log
```

### Scenario 2: Stale Data (CDC Lag Exceeding SLA)

```
Step 1: Identify bottleneck
  → Check ADF pipeline run history → extraction delays?
  → Check consolidation DB CPU/connections → merge bottleneck?
  → Check Fabric Mirroring status → replication lag?
  → Check EventStream metrics → backpressure?

Step 2: Immediate mitigation
  → If ADF bottleneck: increase IR node count, reduce batch parallelism
  → If consolidation bottleneck: check for lock contention, table bloat
  → If Fabric bottleneck: check CU utilization, defer non-critical workloads
  → If network: check private endpoint connectivity

Step 3: Root cause analysis
  → Correlate with Fabric Capacity Metrics (CU spike?)
  → Check for bulk operations (month-end inventory count?)
  → Verify no schema drift causing processing failures
```

---

## DQ Dashboard Metrics

| Metric | Source | Update Frequency |
|--------|--------|-----------------|
| Overall DQ Score (Bronze) | Bronze gate results | Every 5 minutes |
| Overall DQ Score (Silver) | Silver gate results | Every 15 minutes |
| Store-level freshness heatmap | `_cdc_ingestion_log` | Every 5 minutes |
| Discrepancy count (open) | `_dq_reconciliation_log` | Hourly |
| Quarantine queue depth | `_dq_quarantine` | Every 5 minutes |
| End-to-end lag distribution | Eventhouse KQL | Every 30 seconds |
| Anomaly alerts (last 24h) | Activator | Real-time |

---

> **Next**: [06 — Performance Optimization](06-performance-optimization.md)
