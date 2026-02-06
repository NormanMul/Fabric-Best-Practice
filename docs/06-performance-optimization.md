# 06 — Performance Optimization & CU Cost Management

> Strategies for minimizing Microsoft Fabric compute unit (CU) consumption while maintaining sub-15-minute CDC latency SLAs across the 100-store WMS pipeline.

---

## Fabric Capacity Metrics Baseline

![Fabric Capacity Metrics](images/fabric-capacity-metrics.png)

*Current F16 capacity: 4.17% avg utilization, 7148.63% peak burst — significant room for optimization*

![Fabric Capacity Metrics Detail](images/fabric-capacity-metrics-detail.png)

### Current State Analysis (F16 SKU)

| Metric | Value | Assessment |
|--------|-------|------------|
| SKU | F16 | 16 Capacity Units |
| Average utilization | 4.17% | Well under-utilized — room for consolidation |
| Peak utilization | 7148.63% | Burst spikes from unscheduled concurrent workloads |
| Throttling events | Observed | Brief throttling during peak CU bursts |
| Top CU consumers | Activator Alerts, SynapseNotebooks, Pipelines | See breakdown below |

### Top CU Consumers (from Capacity Metrics)

| Item | Type | CU (s) | Duration (s) | Optimization Opportunity |
|------|------|--------|-------------|-------------------------|
| Power BI Activator Alerts | Activator | High | 1,215,390 | Reduce alert frequency; batch evaluations |
| CapacityMetrics Transfer | SynapseNotebook | Medium | 803 | Optimize data transfer patterns |
| Fabric Capacity Metrics | Dataset | Medium | 2,161 | Reduce refresh frequency |
| FUAM Config Lakehouse | Lakehouse | Medium | 1,247 | Optimize file layout |
| Transfer Notebooks | SynapseNotebook | Medium | 548-437 | Consolidate notebooks |

---

## CU Optimization Strategies

### Strategy 1: Consolidation Before Fabric (Primary Savings)

This is the most impactful optimization — consolidating 100 store connections into a single stream before Fabric ingestion.

```
WITHOUT Consolidation (Anti-pattern):
  100 stores × EventStream instance = 100 EventStream CU baseline
  100 stores × Mirroring connection = 100 Mirroring CU baseline
  Estimated CU: ~200 base CU (always running) + burst

WITH Consolidation (Current Architecture):
  1 consolidated DB × EventStream = 1 EventStream CU baseline
  1 consolidated DB × Mirroring = 1 Mirroring CU baseline
  Estimated CU: ~2 base CU (always running) + burst
  
  Savings: ~99% reduction in baseline CU consumption
```

### Strategy 2: Micro-Batch Window Tuning

EventStream flush conditions directly control CU consumption. Wider windows = fewer flushes = less CU, but higher latency.

```json
// BEFORE: Aggressive flushing (high CU)
{
    "flushConditions": {
        "rowCount": 100,
        "timeoutSeconds": 10
    }
}
// CU Impact: ~150 flushes/hour, high overhead per flush

// AFTER: Optimized micro-batch (balanced)
{
    "flushConditions": {
        "rowCount": 5000,
        "timeoutSeconds": 300
    }
}
// CU Impact: ~12 flushes/hour, batched writes to Delta
// Latency impact: max 5-minute delay (within SLA)
```

### Strategy 3: Notebook Compute Optimization

```python
# BEFORE: Inefficient notebook patterns
# ❌ Reading entire Bronze table every run
df = spark.read.table("bronze_movements")  # Scans ALL data

# AFTER: Incremental reads with predicate pushdown
# ✅ Only read new data since last run
df = spark.sql("""
    SELECT * FROM bronze_movements
    WHERE _bronze_ingested_at > '{last_watermark}'
    AND _bronze_ingested_at <= '{current_time}'
""")
# Delta predicate pushdown skips irrelevant partitions
```

### Strategy 4: KQL Query Optimization

```kql
// BEFORE: Expensive full-scan query
// ❌ Scans entire table for every dashboard refresh
movements_realtime
| where movement_type == "OUTBOUND"
| summarize count() by store_id, bin(movement_timestamp, 1h)

// AFTER: Use materialized view + time filter
// ✅ Reads pre-computed results, minimal CU
MovementVelocityByStore  // Materialized view
| where movement_timestamp > ago(24h)
| where outbound > 0
| project store_id, movement_timestamp, outbound
```

### Strategy 5: Off-Peak Scheduling

Shift heavy workloads to off-peak hours to avoid CU burst stacking:

```yaml
# config/fabric-capacity-config.yaml
scheduling:
  # Critical CDC pipeline (always running)
  bronze_ingestion:
    schedule: "*/5 * * * *"     # Every 5 minutes, 24/7
    priority: HIGH
    
  silver_transform:
    schedule: "*/15 * * * *"    # Every 15 minutes, 24/7
    priority: HIGH
    
  # Heavy workloads shifted to off-peak (00:00-06:00 WIB = 17:00-23:00 UTC)
  gold_enrichment:
    schedule: "0 * * * *"       # Hourly during business hours
    off_peak_schedule: "0 */2 * * *"  # Every 2 hours during off-peak
    priority: MEDIUM
    
  gold_daily_aggregations:
    schedule: "0 19 * * *"      # 02:00 WIB (19:00 UTC previous day)
    priority: LOW
    
  delta_maintenance:
    schedule: "0 20 * * *"      # 03:00 WIB
    priority: LOW
    
  power_bi_refresh:
    schedule: "30 * * * *"      # Half-past each hour (offset from pipelines)
    priority: MEDIUM

  # Avoid concurrent heavy workloads
  concurrency_groups:
    heavy_compute:
      max_concurrent: 1
      members: [gold_daily_aggregations, delta_maintenance]
```

### Strategy 6: Power BI Activator Optimization

The Activator Alerts item is the single largest CU consumer. Optimization targets:

```json
{
    "activator_optimization": {
        "current": {
            "evaluation_frequency": "every_event",
            "active_rules": 15,
            "cu_impact": "Very High"
        },
        "optimized": {
            "evaluation_frequency": "every_5_minutes",
            "active_rules": 8,
            "rule_consolidation": [
                "Merge 5 store-level SLA rules into 1 parameterized rule",
                "Replace 3 threshold rules with single anomaly detection rule",
                "Disable 4 low-priority informational alerts"
            ],
            "estimated_cu_reduction": "60-70%"
        }
    }
}
```

### Strategy 7: Delta Table File Optimization

Small files cause excessive CU during reads. Aggressive compaction reduces this:

```python
# Optimized Delta table properties for CDC workloads
spark.sql("""
    ALTER TABLE wms_bronze_lakehouse.bronze_movements SET TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact' = 'true',
        'delta.targetFileSize' = '134217728',          -- 128MB target file size
        'delta.tuneFileSizesForRewrites' = 'true',
        'delta.checkpoint.writeStatsAsStruct' = 'true', -- Faster stats reading
        'delta.checkpoint.writeStatsAsJson' = 'false'
    )
""")

# Z-Order clustering for frequently filtered columns
spark.sql("""
    OPTIMIZE wms_silver_lakehouse.silver_movements
    ZORDER BY (store_id, movement_date)
""")
# This clusters data physically by store and date,
# making partition pruning extremely efficient
```

---

## Copilot-Assisted Optimization

Microsoft Copilot in Fabric provides AI-driven optimization suggestions at multiple levels.

### Copilot for KQL Queries

```
Prompt: "Optimize this KQL query to reduce CU consumption while 
maintaining the same result set for our WMS real-time dashboard"

Input Query:
  movements_realtime
  | where movement_timestamp > ago(24h)
  | join kind=inner shipments_realtime on $left.store_id == $right.store_id
  | summarize count() by store_id, movement_type, shipment_status

Copilot Suggestion:
  "Consider using materialized views for the join pattern. 
   The current query performs a full join on every refresh.
   Create a materialized view that pre-joins movements and shipments,
   reducing CU by approximately 75% for this query pattern."
```

### Copilot for Pipeline Optimization

```
Prompt: "Analyze our Fabric pipeline run history and suggest 
optimization opportunities for reducing total CU consumption"

Copilot Analysis Areas:
  1. Activity sequencing — identify parallelizable activities
  2. Data volume profiling — suggest partition pruning strategies
  3. Notebook cell optimization — identify redundant computations
  4. Caching opportunities — suggest intermediate result caching
```

### Copilot for Capacity Planning

```
Prompt: "Based on our F16 capacity metrics showing 4.17% avg 
utilization with 7148% peak bursts, suggest a capacity plan 
for scaling to 200 stores"

Expected Copilot Insights:
  - Current headroom analysis
  - Projected CU consumption at 200 stores
  - SKU upgrade recommendation (F16 → F32 threshold)
  - Workload scheduling optimization for burst reduction
  - Cost comparison: F16 with burst vs. F32 steady-state
```

### Copilot Optimization Prompts Library

```markdown
# monitoring/copilot-optimization-prompts.md

## Query Optimization
- "Rewrite this KQL query to use materialized views: {query}"
- "Suggest indexing strategy for this Eventhouse table based on query patterns"
- "Identify expensive operations in this Spark notebook and suggest alternatives"

## Pipeline Optimization
- "Analyze pipeline {name} execution history and identify bottleneck activities"
- "Suggest optimal parallelism settings for ForEach activity processing 100 stores"
- "Compare CU cost of current micro-batch vs. alternative batch sizes"

## Capacity Management
- "Predict CU consumption for next month based on current growth trends"
- "Identify top 5 workloads that could be rescheduled to reduce peak CU"
- "Calculate cost savings of upgrading from F16 to F32 vs. optimizing current workloads"

## Data Engineering
- "Suggest optimal partition strategy for {table} with {N} million daily inserts"
- "Recommend VACUUM and OPTIMIZE schedule based on table write patterns"
- "Analyze small file problem on {lakehouse} and suggest compaction strategy"
```

---

## Cost Projections & SKU Planning

### F16 Cost Model

| Scenario | Monthly CU Hours | Est. Monthly Cost (USD) |
|----------|-----------------|------------------------|
| Current (100 stores, optimized) | ~4,800 CUh | Baseline |
| Growth to 150 stores | ~6,500 CUh | +35% |
| Growth to 200 stores | ~8,200 CUh | +70% |
| F16 maximum efficient capacity | ~10,000 CUh | +108% |
| **Upgrade trigger to F32** | >10,000 CUh sustained | When avg >60% |

### SKU Upgrade Decision Matrix

| F16 Avg Utilization | F16 Peak Burst | Recommendation |
|---------------------|----------------|----------------|
| < 20% | < 5000% | Stay F16 — optimize workloads |
| 20-40% | < 7000% | Stay F16 — monitor growth |
| 40-60% | < 8000% | **Plan F32 upgrade** (3-month horizon) |
| > 60% | > 8000% | **Upgrade F32 immediately** |
| > 60% | Sustained throttling | **Upgrade F64** or implement workload isolation |

---

## Performance Testing

### Benchmark Queries

```python
# scripts/monitoring/capacity-health-check.py
import time

benchmarks = {
    "bronze_scan_1day": """
        SELECT COUNT(*), SUM(quantity) 
        FROM wms_bronze_lakehouse.bronze_movements 
        WHERE _bronze_ingested_at >= current_date() - INTERVAL 1 DAY
    """,
    "silver_store_lookup": """
        SELECT * FROM wms_silver_lakehouse.silver_movements 
        WHERE store_id = '042' AND movement_date = current_date()
    """,
    "gold_aggregation": """
        SELECT store_id, movement_date, SUM(net_quantity_impact) 
        FROM wms_gold_lakehouse.fact_movements 
        WHERE movement_date >= current_date() - INTERVAL 30 DAYS
        GROUP BY store_id, movement_date
    """,
    "cross_layer_join": """
        SELECT g.store_id, g.region, SUM(f.net_quantity_impact)
        FROM wms_gold_lakehouse.fact_movements f
        JOIN wms_gold_lakehouse.dim_stores g ON f.store_id = g.store_id
        WHERE f.movement_date >= current_date() - INTERVAL 7 DAYS
        GROUP BY g.store_id, g.region
    """
}

for name, query in benchmarks.items():
    start = time.time()
    spark.sql(query).collect()
    duration = time.time() - start
    print(f"  {name}: {duration:.2f}s")
```

### Performance Targets

| Query Type | Target Duration | CU Budget |
|------------|----------------|-----------|
| Bronze scan (1 day) | < 5 seconds | Low |
| Silver point lookup (1 store, 1 day) | < 1 second | Minimal |
| Gold aggregation (30 days) | < 10 seconds | Medium |
| Cross-layer join | < 15 seconds | Medium |
| KQL real-time query | < 2 seconds | Low |
| Power BI dashboard refresh | < 30 seconds | Medium |

---

## Optimization Checklist

Use this checklist when reviewing pipeline performance:

```
□ EventStream flush conditions tuned (5000 rows / 300s for Lakehouse)
□ Notebooks use incremental reads (not full table scans)
□ Delta tables have autoOptimize enabled
□ Z-Order applied on frequently filtered columns
□ Materialized views created for repeated KQL patterns
□ Heavy workloads scheduled off-peak (00:00-06:00 WIB)
□ Power BI dataset refresh staggered (not all at same time)
□ Activator rules consolidated and evaluation frequency reduced
□ VACUUM scheduled weekly on all Delta tables
□ Pipeline concurrency controlled (no burst stacking)
□ Copilot review conducted monthly on top CU consumers
□ F16 capacity trending reviewed weekly
```

---

> **Next**: [07 — Operational Excellence](07-operational-excellence.md)
