# 07 — Operational Excellence

> Monitoring, alerting, incident response, and capacity planning for enterprise-scale CDC operations across 100 retail stores.

---

## Monitoring Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Monitoring Stack                             │
│                                                                     │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────────────────┐ │
│  │ Azure Monitor │  │ Fabric       │  │ Custom Monitoring          │ │
│  │              │  │ Capacity     │  │                            │ │
│  │ • ADF metrics│  │ Metrics App  │  │ • CDC lag monitor (Python) │ │
│  │ • PostgreSQL │  │              │  │ • DQ score tracker         │ │
│  │   metrics    │  │ • CU usage   │  │ • Store health dashboard   │ │
│  │ • Network    │  │ • Throttling │  │ • Reconciliation reporter  │ │
│  │   latency    │  │ • Overages   │  │                            │ │
│  └──────┬───────┘  └──────┬───────┘  └──────────┬─────────────────┘ │
│         │                 │                      │                   │
│         └─────────────────┼──────────────────────┘                   │
│                           ▼                                          │
│                ┌────────────────────┐                                 │
│                │ Alert Routing      │                                 │
│                │                    │                                 │
│                │ Critical → PagerDuty + Teams                        │
│                │ Warning  → Teams #wms-cdc-alerts                    │
│                │ Info     → Log Analytics                            │
│                └────────────────────┘                                 │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Alert Definitions

### Tier 1: Critical (PagerDuty + Teams)

| Alert | Condition | Escalation |
|-------|-----------|------------|
| **CDC Pipeline Failure** | ADF pipeline fails 3 consecutive runs | On-call data engineer → Team lead (15 min) |
| **End-to-End Lag > 30 min** | Any store's data >30 min stale in Silver | On-call → Platform team (15 min) |
| **Fabric Throttling** | CU throttling sustained >10 minutes | On-call → Fabric admin (10 min) |
| **Consolidation DB Down** | Connection failure from ADF | On-call → DBA + Platform team (immediate) |
| **DQ Gate Failure** | Bronze or Silver DQ score <90% | On-call data engineer |
| **Mirroring Stopped** | Fabric mirroring status = Stopped | On-call → Fabric admin (10 min) |

### Tier 2: Warning (Teams Channel)

| Alert | Condition | Response Time |
|-------|-----------|---------------|
| CDC Lag > 15 min (any store) | Approaching SLA breach | Investigate within 30 min |
| CU Utilization > 50% (avg, 1hr) | Capacity concern | Review within 2 hours |
| Store extraction zero rows (3 cycles) | Possible store offline | Check within 1 hour |
| DQ Score < 98% (any layer) | Quality degradation | Investigate within 2 hours |
| Watermark gap detected | Possible data loss | Investigate within 1 hour |
| Delta small files > 1000 | Performance degradation | Schedule maintenance |

### Tier 3: Informational (Log Analytics)

| Metric | Logging |
|--------|---------|
| Per-store extraction metrics | Every pipeline run |
| CU consumption by workload | Hourly |
| DQ validation results | Every DQ gate execution |
| Reconciliation results | Daily |
| Delta table maintenance | After each maintenance run |

---

## Alert Configuration

### Azure Monitor Alerts (ADF + PostgreSQL)

```json
// config/alerting-rules.yaml
alerts:
  - name: "CDC Pipeline Consecutive Failures"
    resource: "adf-wms-consolidation"
    metric: "PipelineFailedRuns"
    condition:
      operator: "GreaterThan"
      threshold: 2
      timeAggregation: "Count"
      windowSize: "PT30M"
    severity: 0  # Critical
    actions:
      - actionGroupId: "/subscriptions/.../pagerduty-critical"
      - actionGroupId: "/subscriptions/.../teams-wms-cdc-alerts"

  - name: "Consolidation DB High CPU"
    resource: "psql-wms-consolidation"
    metric: "cpu_percent"
    condition:
      operator: "GreaterThan"
      threshold: 80
      timeAggregation: "Average"
      windowSize: "PT15M"
    severity: 1  # Warning
    actions:
      - actionGroupId: "/subscriptions/.../teams-wms-cdc-alerts"

  - name: "Consolidation DB Connection Limit"
    resource: "psql-wms-consolidation"
    metric: "active_connections"
    condition:
      operator: "GreaterThan"
      threshold: 80  # percent of max
      timeAggregation: "Maximum"
      windowSize: "PT5M"
    severity: 1
    actions:
      - actionGroupId: "/subscriptions/.../teams-wms-cdc-alerts"
```

### Fabric Activator Rules

```json
{
    "activator_rules": [
        {
            "name": "FabricCUThrottling",
            "trigger": {
                "source": "FabricCapacityMetrics",
                "condition": "ThrottlingPercentage > 0 AND duration > 600"
            },
            "action": {
                "type": "TeamsMessage",
                "channel": "wms-cdc-alerts",
                "message": "⚠️ Fabric CU throttling detected for >10 minutes. Current utilization: {utilization}%. Review workload scheduling."
            }
        },
        {
            "name": "CDCLagBreach",
            "trigger": {
                "source": "EventhouseKQL",
                "query": "movements_realtime | summarize max_lag=max(datetime_diff('minute', now(), updated_at)) | where max_lag > 30",
                "evaluation_interval": "PT5M"
            },
            "action": {
                "type": "PagerDutyIncident",
                "severity": "critical",
                "title": "CDC Lag SLA Breach: {max_lag} minutes"
            }
        }
    ]
}
```

---

## Incident Response Runbooks

### Runbook 1: CDC Pipeline Failure

```
TRIGGER: ADF pipeline "WMS_CDC_100Store_Incremental" fails 3+ consecutive runs

STEP 1: Identify failure scope (2 min)
  □ Check ADF Monitor → Which stores failed?
  □ Is it all stores or specific stores?
  □ What is the error message?

STEP 2: Categorize failure (3 min)
  □ Source connectivity → Go to STEP 3a
  □ Consolidation DB issue → Go to STEP 3b
  □ ADF infrastructure issue → Go to STEP 3c
  □ Data/schema issue → Go to STEP 3d

STEP 3a: Source connectivity failure
  □ Check Azure Portal → PostgreSQL server status for affected stores
  □ Check Private Endpoint connectivity
  □ If single store: mark store INACTIVE in watermarks, notify store ops
  □ If multiple stores: check network (NSG, DNS, firewall rules)
  □ Resolution: fix connectivity → pipeline auto-retries on next cycle

STEP 3b: Consolidation DB issue
  □ Check consolidation PostgreSQL metrics (CPU, connections, storage)
  □ If high CPU: check for long-running queries → terminate if safe
  □ If connection limit: check for leaked connections → restart ADF IR
  □ If storage full: extend storage → run VACUUM FULL off-peak
  □ If server down: initiate failover to geo-replica

STEP 3c: ADF infrastructure issue
  □ Check ADF Managed IR status
  □ If IR unavailable: restart IR → wait 5 min → retry pipeline
  □ If persistent: escalate to Azure Support (Sev B)

STEP 3d: Data/schema issue
  □ Check ADF Copy Activity error details
  □ If schema mismatch: compare source schema with expected
  □ If data type error: identify offending records → quarantine
  □ If row size limit: check for unexpected large JSON in shipment line items

STEP 4: Verify recovery (5 min)
  □ Trigger manual pipeline run
  □ Verify successful completion for all stores
  □ Check watermark progression (no gaps)
  □ Verify Fabric mirroring resumed

STEP 5: Post-incident
  □ Update incident log
  □ If novel failure: update this runbook
  □ If recurring: create preventive automation
```

### Runbook 2: Fabric CU Exhaustion

```
TRIGGER: CU utilization >80% sustained for 15+ minutes OR throttling detected

STEP 1: Identify top consumers (2 min)
  □ Open Fabric Capacity Metrics App
  □ Check "Items" table → sort by CU (s) descending
  □ Identify workloads consuming most CU

STEP 2: Immediate mitigation (5 min)
  □ Cancel non-critical running workloads:
    - Power BI dataset refreshes (can be deferred)
    - Delta maintenance / OPTIMIZE jobs
    - Ad-hoc notebook executions
  □ Reduce EventStream flush frequency if needed
  □ Pause non-essential Activator rules

STEP 3: Protect CDC pipeline (2 min)
  □ Verify CDC Bronze ingestion is still running
  □ Verify Fabric Mirroring is not paused
  □ If CDC is affected: manually trigger with reduced batch size

STEP 4: Root cause analysis (15 min)
  □ Was this caused by scheduled workload overlap?
    → Adjust scheduling to prevent concurrent heavy jobs
  □ Was this caused by a data volume spike (month-end)?
    → Plan capacity for peak periods
  □ Was this caused by an inefficient query/notebook?
    → Optimize with Copilot assistance
  □ Was this caused by a runaway process?
    → Implement timeout guards on all notebooks

STEP 5: Capacity adjustment (if needed)
  □ If recurring: evaluate F32 upgrade
  □ If seasonal: implement autoscale burst policy
  □ If one-time: document and add to monitoring
```

### Runbook 3: Data Discrepancy Detected

```
TRIGGER: Reconciliation shows >1% row count mismatch for any store

STEP 1: Scope the discrepancy (5 min)
  □ Which store(s) are affected?
  □ Which table(s)?
  □ What time range?
  □ How many rows differ?

STEP 2: Determine direction (5 min)
  □ More rows in source than consolidated? → Missing data (CRITICAL)
  □ More rows in consolidated than source? → Duplicates (HIGH)
  □ Equal count but different data? → Update missed (HIGH)

STEP 3: Root cause investigation (15 min)
  □ Check watermark progression for gaps
  □ Check _cdc_ingestion_log for failed runs during the period
  □ Check if store had maintenance/downtime during the period
  □ Check for clock skew between source and consolidation
  □ Verify trigger is active on source database

STEP 4: Resolution
  □ For missing data: reset watermark → re-extract affected window
  □ For duplicates: identify root cause → deduplicate consolidated
  □ For missed updates: run full reconciliation for affected store

STEP 5: Verification
  □ Re-run reconciliation check
  □ Verify Silver/Gold layers updated correctly
  □ Confirm no downstream impact (Power BI dashboards)
```

---

## Operational Dashboards

### Dashboard 1: CDC Operations Overview

| Panel | Visualization | Data Source |
|-------|---------------|-------------|
| Store Health Grid | 10×10 heatmap (green/yellow/red) | `_cdc_ingestion_log` |
| End-to-End Lag | Line chart, last 24h | Eventhouse KQL |
| Pipeline Success Rate | Gauge (target: 99.5%) | ADF metrics |
| Daily Throughput | Stacked bar (movements + shipments) | Silver layer |
| Active Alerts | Table | Activator / Azure Monitor |

### Dashboard 2: Fabric Capacity

| Panel | Visualization | Data Source |
|-------|---------------|-------------|
| CU Utilization Timeline | Area chart, last 14 days | FUAM Capacity Metrics |
| Throttling Events | Event markers on timeline | Capacity Metrics |
| Top CU Consumers | Ranked bar chart | Capacity Metrics |
| CU by Workload Type | Pie chart | Capacity Metrics |
| Capacity Forecast | Trend line + projection | Custom (Prophet/Copilot) |

### Dashboard 3: Data Quality

| Panel | Visualization | Data Source |
|-------|---------------|-------------|
| DQ Score Trend (Bronze) | Line chart | `_dq_validation_log` |
| DQ Score Trend (Silver) | Line chart | `_dq_validation_log` |
| Quarantine Queue | Number + trend | `_dq_quarantine` |
| Reconciliation Status | Store heatmap | `_dq_reconciliation_log` |
| Anomaly Detections (7d) | Table | Activator |

---

## Maintenance Windows

### Weekly Maintenance (Sunday 02:00-06:00 WIB)

```
□ Delta table OPTIMIZE + VACUUM on all lakehouse tables
□ PostgreSQL ANALYZE on consolidation tables
□ Index health check on source databases (sample 10 stores)
□ Review and rotate expired ingestion logs (>90 days)
□ Fabric workspace cleanup (orphaned items)
```

### Monthly Maintenance (First Sunday 02:00-08:00 WIB)

```
□ Full reconciliation across all 100 stores
□ Source database index rebuild (REINDEX CONCURRENTLY)
□ Consolidation table partition assessment
□ Fabric Capacity Metrics deep review (Copilot-assisted)
□ Review and update alert thresholds based on trends
□ Watermark integrity check (no gaps in 30-day window)
□ DR failover test (quarterly, rotated monthly)
```

### Quarterly Review

```
□ Capacity planning review (growth projections)
□ SKU upgrade assessment (F16 → F32 threshold check)
□ Architecture review (new Fabric features applicable?)
□ Cost optimization review (Copilot suggestions)
□ DR full failover drill
□ Security audit (access reviews, certificate rotation)
```

---

## On-Call Rotation

### Structure

| Role | Responsibility | Escalation Time |
|------|---------------|-----------------|
| On-Call Data Engineer (L1) | First responder, runbook execution | 15 min response |
| Platform Engineer (L2) | Infrastructure, Fabric, networking | 30 min response |
| Data Architect (L3) | Architecture decisions, major incidents | 1 hr response |
| Vendor Support (L4) | Microsoft Premier Support | Per SLA (Sev A/B/C) |

### Handoff Checklist

```
End of shift handoff:
□ Summary of active incidents
□ Pipeline health status (all green / degraded / failed)
□ Any stores in maintenance or INACTIVE status
□ Pending manual interventions
□ Upcoming scheduled maintenance
□ Known issues to watch for
```

---

## Continuous Improvement

### Monthly Optimization Cycle

```
Week 1: Measure
  → Export Fabric Capacity Metrics for last 30 days
  → Run Copilot analysis on top CU consumers
  → Collect DQ scores and lag trends

Week 2: Analyze
  → Identify optimization opportunities (Copilot-assisted)
  → Quantify potential CU savings per optimization
  → Prioritize by impact/effort ratio

Week 3: Implement
  → Apply top 2-3 optimizations
  → A/B test new configurations where possible
  → Update documentation

Week 4: Validate
  → Compare CU consumption before/after
  → Verify no SLA degradation
  → Update baselines and targets
  → Report findings to stakeholders
```

### Key Performance Indicators

| KPI | Target | Current | Trend |
|-----|--------|---------|-------|
| End-to-end CDC latency (p95) | < 15 min | TBD | — |
| Pipeline success rate | > 99.5% | TBD | — |
| DQ Score (Silver) | > 98% | TBD | — |
| Fabric CU avg utilization | < 40% | 4.17% | ✅ |
| Store availability (100/100) | > 98% | TBD | — |
| Mean time to detect (MTTD) | < 5 min | TBD | — |
| Mean time to recover (MTTR) | < 30 min | TBD | — |
| Cost per store per month | Decreasing | TBD | — |

---

> **Back to**: [README](../README.md) | [Architecture](01-architecture.md) | [CDC Implementation](02-cdc-implementation.md)
