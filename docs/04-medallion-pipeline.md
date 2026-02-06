# 04 — Medallion Pipeline (Bronze → Silver → Gold)

> Data transformation pipeline implementing the medallion architecture within Microsoft Fabric Lakehouse, with data quality gates between each layer.

---

## Pipeline Overview

![Medallion Pipeline](images/medallion-pipeline.png)

*Fabric Pipeline: Copy to Bronze → DQ Validation → Transform to Silver → DQ Checks → Enrich to Gold*

The medallion architecture ensures data quality improves at each layer while maintaining full traceability. Each layer serves distinct consumers with appropriate data quality guarantees.

---

## Layer Definitions

| Layer | Purpose | Update Pattern | Retention | Consumers |
|-------|---------|---------------|-----------|-----------|
| **Bronze** | Raw CDC events, exactly as received from mirroring | Append-only | 90 days | Data engineers, debugging, audit |
| **Silver** | Validated, deduplicated, conformed data | Merge-on-write (SCD Type 1) | 2 years | Analysts, data scientists, Silver-direct reports |
| **Gold** | Business-ready dimensional model | Merge + aggregations | Unlimited | Power BI, executive dashboards, business users |

---

## Bronze Layer

### Design Principles

Bronze is the system of record. No data is ever modified or deleted in Bronze — it serves as the immutable audit trail.

```
Bronze Table Contract:
  ✓ Exact copy of source data (no transformations)
  ✓ Append-only writes (never update or delete)
  ✓ System metadata columns added (_bronze_ingested_at, _bronze_batch_id)
  ✓ Partitioned by ingestion date for efficient retention management
  ✗ No schema changes, no data type casting, no null handling
```

### Bronze Schema: Movements

```sql
-- Fabric Lakehouse SQL (Spark SQL dialect)
CREATE TABLE IF NOT EXISTS wms_bronze_lakehouse.bronze_movements (
    -- Source columns (exact mirror)
    store_id            STRING      NOT NULL,
    movement_id         BIGINT      NOT NULL,
    movement_type       STRING,
    sku_code            STRING,
    quantity            INT,
    from_location       STRING,
    to_location         STRING,
    movement_timestamp  TIMESTAMP,
    movement_status     STRING,
    operator_id         STRING,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    _cdc_operation      STRING,
    _source_updated_at  TIMESTAMP,
    
    -- Bronze metadata
    _bronze_ingested_at TIMESTAMP   NOT NULL DEFAULT current_timestamp(),
    _bronze_batch_id    STRING      NOT NULL,
    _bronze_source      STRING      NOT NULL DEFAULT 'fabric_mirroring'
)
USING DELTA
PARTITIONED BY (date_format(_bronze_ingested_at, 'yyyy-MM-dd'))
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true',
    'delta.logRetentionDuration' = 'interval 90 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days'
);
```

### Bronze Ingestion Notebook

```python
# pipelines/fabric/bronze-ingestion.py
# Fabric Notebook: Bronze Ingestion from Mirrored Database

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, col
from datetime import datetime
import uuid

spark = SparkSession.builder.getOrCreate()

# Configuration
BATCH_ID = str(uuid.uuid4())
MIRROR_TABLE = "WMS_CDC_Mirror.consolidation_wms_movements_consolidated"
BRONZE_TABLE = "wms_bronze_lakehouse.bronze_movements"

# Read from mirrored database (incremental via watermark)
last_ingestion = spark.sql(f"""
    SELECT COALESCE(MAX(_bronze_ingested_at), '1970-01-01T00:00:00') AS watermark
    FROM {BRONZE_TABLE}
""").collect()[0]['watermark']

# Extract new/changed records
df_source = spark.sql(f"""
    SELECT *
    FROM {MIRROR_TABLE}
    WHERE _source_updated_at > '{last_ingestion}'
""")

if df_source.count() > 0:
    # Add Bronze metadata (no transformations on source data)
    df_bronze = df_source \
        .withColumn("_bronze_ingested_at", current_timestamp()) \
        .withColumn("_bronze_batch_id", lit(BATCH_ID)) \
        .withColumn("_bronze_source", lit("fabric_mirroring"))
    
    # Append to Bronze (never merge, never overwrite)
    df_bronze.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(BRONZE_TABLE)
    
    print(f"Bronze ingestion complete: {df_bronze.count()} rows, batch {BATCH_ID}")
else:
    print("No new records to ingest into Bronze")
```

---

## Bronze DQ Gate

Before data flows to Silver, it must pass the Bronze DQ validation gate. This ensures only clean data enters the analytical layers.

### DQ Rules

```python
# pipelines/fabric/bronze-dq-checks.py
# Fabric Notebook: Bronze Data Quality Validation

from pyspark.sql.functions import col, when, count, sum as spark_sum, lit
from datetime import datetime, timedelta

BRONZE_TABLE = "wms_bronze_lakehouse.bronze_movements"
DQ_LOG_TABLE = "wms_bronze_lakehouse._dq_validation_log"
DQ_THRESHOLD = 0.98  # 98% pass rate required

# Load recent Bronze data (last batch)
df_bronze = spark.sql(f"""
    SELECT * FROM {BRONZE_TABLE}
    WHERE _bronze_ingested_at >= (
        SELECT MAX(_bronze_ingested_at) - INTERVAL 5 MINUTES
        FROM {BRONZE_TABLE}
    )
""")

total_rows = df_bronze.count()

# DQ Rule 1: Primary key completeness
pk_valid = df_bronze.filter(
    col("store_id").isNotNull() & col("movement_id").isNotNull()
).count()

# DQ Rule 2: Valid store_id format (3-digit, 001-100)
store_valid = df_bronze.filter(
    col("store_id").rlike("^0[0-9]{2}$|^100$")
).count()

# DQ Rule 3: Movement type in allowed values
type_valid = df_bronze.filter(
    col("movement_type").isin("INBOUND", "OUTBOUND", "TRANSFER", "ADJUSTMENT")
).count()

# DQ Rule 4: Quantity is positive (except adjustments)
qty_valid = df_bronze.filter(
    (col("quantity") > 0) | (col("movement_type") == "ADJUSTMENT")
).count()

# DQ Rule 5: Timestamp sanity (not in future, not before 2020)
ts_valid = df_bronze.filter(
    (col("movement_timestamp") <= current_timestamp()) &
    (col("movement_timestamp") >= lit("2020-01-01"))
).count()

# DQ Rule 6: No duplicate (store_id, movement_id) in same batch
dedup_count = df_bronze.groupBy("store_id", "movement_id").count() \
    .filter(col("count") > 1).count()

# Calculate pass rate
rules = {
    "pk_completeness": pk_valid / total_rows if total_rows > 0 else 1,
    "store_id_validity": store_valid / total_rows if total_rows > 0 else 1,
    "movement_type_validity": type_valid / total_rows if total_rows > 0 else 1,
    "quantity_validity": qty_valid / total_rows if total_rows > 0 else 1,
    "timestamp_sanity": ts_valid / total_rows if total_rows > 0 else 1,
    "uniqueness": 1 - (dedup_count / total_rows) if total_rows > 0 else 1
}

overall_score = min(rules.values())
all_passed = overall_score >= DQ_THRESHOLD

# Log results
print(f"DQ Validation Results ({total_rows} rows):")
for rule, score in rules.items():
    status = "✅ PASS" if score >= DQ_THRESHOLD else "❌ FAIL"
    print(f"  {rule}: {score:.4f} {status}")
print(f"\nOverall Score: {overall_score:.4f} — {'PASS' if all_passed else 'FAIL'}")

if not all_passed:
    # Quarantine failed records for investigation
    raise Exception(f"Bronze DQ gate FAILED. Overall score: {overall_score:.4f}")
```

---

## Silver Layer

### Design Principles

Silver is the validated, deduplicated, business-conformed layer. It implements SCD Type 1 (overwrite with latest values) and applies standardization transformations.

```
Silver Table Contract:
  ✓ Deduplicated on business key (store_id, movement_id)
  ✓ Latest version of each record (SCD Type 1)
  ✓ Data types cast to correct types
  ✓ Null handling applied (defaults, COALESCE)
  ✓ Business rules validated
  ✓ Partitioned by store_id for query performance
  ✗ No business enrichment (joins, lookups) — that's Gold
```

### Silver Transformation Notebook

```python
# pipelines/fabric/silver-transform.py
# Fabric Notebook: Bronze → Silver Transformation

from delta.tables import DeltaTable
from pyspark.sql.functions import *
from pyspark.sql.types import *

BRONZE_TABLE = "wms_bronze_lakehouse.bronze_movements"
SILVER_TABLE = "wms_silver_lakehouse.silver_movements"

# Read Bronze data (incremental from last Silver load)
last_silver_load = spark.sql(f"""
    SELECT COALESCE(MAX(_silver_processed_at), '1970-01-01') AS watermark
    FROM {SILVER_TABLE}
""").collect()[0]['watermark']

df_bronze = spark.sql(f"""
    SELECT * FROM {BRONZE_TABLE}
    WHERE _bronze_ingested_at > '{last_silver_load}'
""")

if df_bronze.count() == 0:
    print("No new Bronze records to process")
    dbutils.notebook.exit("NO_NEW_DATA")

# === Transformations ===

# 1. Deduplicate within batch (keep latest updated_at per business key)
df_deduped = df_bronze \
    .withColumn("_row_num", row_number().over(
        Window.partitionBy("store_id", "movement_id")
        .orderBy(col("updated_at").desc(), col("_bronze_ingested_at").desc())
    )) \
    .filter(col("_row_num") == 1) \
    .drop("_row_num")

# 2. Data type standardization
df_typed = df_deduped \
    .withColumn("movement_id", col("movement_id").cast(LongType())) \
    .withColumn("quantity", col("quantity").cast(IntegerType())) \
    .withColumn("movement_timestamp", to_timestamp(col("movement_timestamp"))) \
    .withColumn("updated_at", to_timestamp(col("updated_at"))) \
    .withColumn("created_at", to_timestamp(col("created_at")))

# 3. Null handling and defaults
df_cleaned = df_typed \
    .withColumn("from_location", coalesce(col("from_location"), lit("UNKNOWN"))) \
    .withColumn("to_location", coalesce(col("to_location"), lit("UNKNOWN"))) \
    .withColumn("operator_id", coalesce(col("operator_id"), lit("SYSTEM"))) \
    .withColumn("movement_status", 
        coalesce(col("movement_status"), lit("UNKNOWN")))

# 4. Derived columns
df_enriched = df_cleaned \
    .withColumn("movement_date", to_date(col("movement_timestamp"))) \
    .withColumn("movement_hour", hour(col("movement_timestamp"))) \
    .withColumn("is_active", when(col("_cdc_operation") != "D", True).otherwise(False)) \
    .withColumn("_silver_processed_at", current_timestamp()) \
    .withColumn("_silver_version", lit(1))

# 5. Select final Silver columns
df_silver = df_enriched.select(
    "store_id", "movement_id", "movement_type", "sku_code", "quantity",
    "from_location", "to_location", "movement_timestamp", "movement_date",
    "movement_hour", "movement_status", "operator_id", "is_active",
    "created_at", "updated_at", "_cdc_operation",
    "_silver_processed_at", "_silver_version"
)

# === MERGE into Silver (SCD Type 1) ===
if DeltaTable.isDeltaTable(spark, f"Tables/silver_movements"):
    silver_delta = DeltaTable.forName(spark, SILVER_TABLE)
    
    silver_delta.alias("target").merge(
        df_silver.alias("source"),
        "target.store_id = source.store_id AND target.movement_id = source.movement_id"
    ).whenMatchedUpdate(
        condition="source.updated_at > target.updated_at",
        set={
            "movement_type": "source.movement_type",
            "sku_code": "source.sku_code",
            "quantity": "source.quantity",
            "from_location": "source.from_location",
            "to_location": "source.to_location",
            "movement_timestamp": "source.movement_timestamp",
            "movement_date": "source.movement_date",
            "movement_hour": "source.movement_hour",
            "movement_status": "source.movement_status",
            "operator_id": "source.operator_id",
            "is_active": "source.is_active",
            "updated_at": "source.updated_at",
            "_cdc_operation": "source._cdc_operation",
            "_silver_processed_at": "source._silver_processed_at",
            "_silver_version": "target._silver_version + 1"
        }
    ).whenNotMatchedInsertAll().execute()
else:
    # First load: create table
    df_silver.write.format("delta").mode("overwrite") \
        .partitionBy("store_id") \
        .saveAsTable(SILVER_TABLE)

print(f"Silver merge complete: {df_silver.count()} records processed")
```

---

## Gold Layer

### Design Principles

Gold implements a dimensional model (star schema) optimized for business analytics and Power BI consumption.

```
Gold Schema:
  ┌─────────────────┐
  │   dim_stores     │
  ├─────────────────┤     ┌─────────────────────┐
  │ store_key (SK)   │     │   fact_movements      │
  │ store_id (NK)    │◄────┤ movement_key (SK)     │
  │ store_name       │     │ store_key (FK)         │
  │ region           │     │ sku_key (FK)           │
  │ city             │     │ location_from_key (FK) │
  │ format_type      │     │ location_to_key (FK)   │
  │ opening_date     │     │ date_key (FK)          │
  └─────────────────┘     │ movement_type          │
                          │ quantity               │
  ┌─────────────────┐     │ movement_status        │
  │   dim_skus       │     │ operator_id            │
  ├─────────────────┤     │ is_active              │
  │ sku_key (SK)     │◄────┤                        │
  │ sku_code (NK)    │     └─────────────────────┘
  │ sku_name         │
  │ category         │     ┌─────────────────────┐
  │ subcategory      │     │   fact_shipments      │
  │ unit_cost        │     │ shipment_key (SK)     │
  └─────────────────┘     │ store_key (FK)         │
                          │ carrier_key (FK)       │
  ┌─────────────────┐     │ date_key (FK)          │
  │  dim_date        │     │ shipment_type          │
  ├─────────────────┤     │ shipment_status        │
  │ date_key (SK)    │◄────┤ sla_met (boolean)      │
  │ full_date        │     │ delay_hours            │
  │ year / quarter   │     │ line_item_count        │
  │ month / week     │     │ total_quantity         │
  │ day_of_week      │     └─────────────────────┘
  │ is_weekend       │
  │ fiscal_period    │
  └─────────────────┘
```

### Gold Enrichment Notebook

```python
# pipelines/fabric/gold-enrichment.py
# Fabric Notebook: Silver → Gold Dimensional Model

from delta.tables import DeltaTable
from pyspark.sql.functions import *

SILVER_MOVEMENTS = "wms_silver_lakehouse.silver_movements"
SILVER_SHIPMENTS = "wms_silver_lakehouse.silver_shipments"
GOLD_LAKEHOUSE = "wms_gold_lakehouse"

# === Dimension: dim_stores ===
# (Loaded from reference data; slowly changing)
df_dim_stores = spark.sql(f"""
    SELECT DISTINCT
        store_id,
        store_id AS store_name,  -- Replace with actual lookup
        CASE 
            WHEN store_id BETWEEN '001' AND '025' THEN 'Region West'
            WHEN store_id BETWEEN '026' AND '050' THEN 'Region Central'
            WHEN store_id BETWEEN '051' AND '075' THEN 'Region East'
            ELSE 'Region North'
        END AS region,
        current_timestamp() AS _gold_updated_at
    FROM {SILVER_MOVEMENTS}
""")

df_dim_stores.write.format("delta").mode("overwrite") \
    .saveAsTable(f"{GOLD_LAKEHOUSE}.dim_stores")

# === Fact: fact_movements ===
df_fact_movements = spark.sql(f"""
    SELECT
        m.store_id,
        m.movement_id,
        m.sku_code,
        m.movement_type,
        m.quantity,
        m.from_location,
        m.to_location,
        m.movement_date,
        m.movement_hour,
        m.movement_status,
        m.operator_id,
        m.is_active,
        m.movement_timestamp,
        m.updated_at,
        
        -- Derived metrics
        CASE m.movement_type
            WHEN 'INBOUND' THEN m.quantity
            WHEN 'OUTBOUND' THEN -m.quantity
            WHEN 'TRANSFER' THEN 0
            WHEN 'ADJUSTMENT' THEN m.quantity
        END AS net_quantity_impact,
        
        DATEDIFF(m.updated_at, m.movement_timestamp) AS processing_delay_days,
        
        current_timestamp() AS _gold_updated_at
    FROM {SILVER_MOVEMENTS} m
    WHERE m.is_active = true
""")

# Merge into Gold fact table
if DeltaTable.isDeltaTable(spark, f"Tables/fact_movements"):
    gold_delta = DeltaTable.forName(spark, f"{GOLD_LAKEHOUSE}.fact_movements")
    
    gold_delta.alias("t").merge(
        df_fact_movements.alias("s"),
        "t.store_id = s.store_id AND t.movement_id = s.movement_id"
    ).whenMatchedUpdateAll(
        condition="s.updated_at > t.updated_at"
    ).whenNotMatchedInsertAll().execute()
else:
    df_fact_movements.write.format("delta").mode("overwrite") \
        .partitionBy("movement_date") \
        .saveAsTable(f"{GOLD_LAKEHOUSE}.fact_movements")

# === Aggregation: fact_inventory_daily ===
spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_LAKEHOUSE}.fact_inventory_daily AS
    SELECT
        store_id,
        sku_code,
        movement_date,
        SUM(CASE WHEN movement_type = 'INBOUND' THEN quantity ELSE 0 END) AS inbound_qty,
        SUM(CASE WHEN movement_type = 'OUTBOUND' THEN quantity ELSE 0 END) AS outbound_qty,
        SUM(CASE WHEN movement_type = 'TRANSFER' THEN quantity ELSE 0 END) AS transfer_qty,
        SUM(CASE WHEN movement_type = 'ADJUSTMENT' THEN quantity ELSE 0 END) AS adjustment_qty,
        SUM(net_quantity_impact) AS net_change,
        COUNT(*) AS total_movements,
        current_timestamp() AS _gold_updated_at
    FROM {GOLD_LAKEHOUSE}.fact_movements
    GROUP BY store_id, sku_code, movement_date
""")

print("Gold enrichment complete")
```

---

## Pipeline Orchestration

The full medallion pipeline is orchestrated as a single Fabric Pipeline with sequential activities and DQ gates:

```
┌──────────────┐    ┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐    ┌──────────────────┐
│  Copy to     │    │  Bronze DQ      │    │  Transform &     │    │  Silver DQ      │    │  Enrich &        │
│  Bronze      │───▶│  Validation     │───▶│  Write to Silver │───▶│  Checks         │───▶│  Write to Gold   │
│  Layer       │    │  (DQ Pipeline)  │    │  (Notebook)      │    │  (DQ Pipeline)  │    │  (Notebook)      │
└──────────────┘    └─────────────────┘    └──────────────────┘    └─────────────────┘    └──────────────────┘
                          │                                              │
                          ▼                                              ▼
                    On Failure:                                    On Failure:
                    Quarantine &                                  Quarantine &
                    Alert                                         Alert
```

### Schedule

| Pipeline | Schedule | Duration (typical) | CU Impact |
|----------|----------|-------------------|-----------|
| Bronze Ingestion | Every 5 minutes | 30 seconds | Low |
| Bronze DQ Gate | Every 5 minutes (after Bronze) | 15 seconds | Minimal |
| Silver Transform | Every 15 minutes | 2-3 minutes | Medium |
| Silver DQ Gate | Every 15 minutes (after Silver) | 15 seconds | Minimal |
| Gold Enrichment | Hourly | 3-5 minutes | Medium |
| Gold Aggregations | Daily (02:00 WIB) | 10-15 minutes | High |

---

## Delta Table Maintenance

### Automated Optimization

```python
# scripts/maintenance/delta-maintenance.py
# Schedule: Daily at 03:00 WIB

tables = [
    "wms_bronze_lakehouse.bronze_movements",
    "wms_bronze_lakehouse.bronze_shipments",
    "wms_silver_lakehouse.silver_movements",
    "wms_silver_lakehouse.silver_shipments",
    "wms_gold_lakehouse.fact_movements",
    "wms_gold_lakehouse.fact_shipments",
    "wms_gold_lakehouse.fact_inventory_daily"
]

for table in tables:
    # Compact small files into larger ones
    spark.sql(f"OPTIMIZE {table}")
    
    # Z-Order on frequently filtered columns
    if "movements" in table:
        spark.sql(f"OPTIMIZE {table} ZORDER BY (store_id, movement_date)")
    elif "shipments" in table:
        spark.sql(f"OPTIMIZE {table} ZORDER BY (store_id, shipment_status)")
    
    # Clean up old file versions
    spark.sql(f"VACUUM {table} RETAIN 168 HOURS")  # 7 days
    
    print(f"Maintenance complete: {table}")
```

---

> **Next**: [05 — Data Quality Framework](05-data-quality.md)
