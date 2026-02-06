# 🏭 Enterprise WMS CDC Pipeline — 100-Store PostgreSQL to Microsoft Fabric

> **Production-ready, end-to-end Change Data Capture (CDC) implementation for Warehouse Management Systems across 100+ retail stores, consolidating PostgreSQL Flexible Server data into Microsoft Fabric with real-time mirroring, medallion architecture, and operational excellence.**

[![Azure](https://img.shields.io/badge/Azure-PostgreSQL_Flex-0078D4?logo=microsoftazure)](https://learn.microsoft.com/en-us/azure/postgresql/flexible-server/)
[![Fabric](https://img.shields.io/badge/Microsoft-Fabric-742774?logo=microsoftazure)](https://learn.microsoft.com/en-us/fabric/)
[![CDC](https://img.shields.io/badge/Pattern-CDC_Mirroring-green)](https://learn.microsoft.com/en-us/fabric/database/mirrored-database/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

---

## Architecture Overview

![Architecture Overview](docs/images/architecture-overview.png)

*End-to-end flow: 100 Azure PostgreSQL Flex Servers → ADF Consolidation → Fabric EventStream CDC Mirroring → Medallion Lakehouse with DR backup*

### Data Flow Summary

```
┌─────────────────────┐     ┌──────────────────┐     ┌───────────────────────────────────────┐
│  100 Store DBs      │     │  Consolidation   │     │  Microsoft Fabric                     │
│  (PostgreSQL Flex)  │────▶│  Layer (ADF)     │────▶│                                       │
│                     │     │                  │     │  EventStream ──▶ Mirroring/CDC         │
│  • Store_001        │     │  • Timestamp     │     │       │              │                 │
│  • Store_002        │     │    Incremental   │     │       ▼              ▼                 │
│  • ...              │     │  • Dedup & Merge │     │  Eventhouse    PostgreSQL Flex (ATL)   │
│  • Store_100        │     │  • Schema Valid  │     │       │                                │
│                     │     │                  │     │       ▼                                │
│  CDC: movement &    │     │  Consolidation   │     │  Lakehouse (Bronze→Silver→Gold)        │
│  shipment fields    │     │  PostgreSQL      │     │       │                                │
└─────────────────────┘     └──────────────────┘     │       ▼                                │
                                                     │  Power BI / Activator / KQL            │
                                                     │                                        │
                                                     │  Backup: Blob / PostgreSQL Flex (DR)   │
                                                     └───────────────────────────────────────┘
```

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Key Design Decisions](#key-design-decisions)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Documentation Index](#documentation-index)
- [Performance & Cost Optimization](#performance--cost-optimization)
- [Monitoring & Operational Excellence](#monitoring--operational-excellence)
- [Contributing](#contributing)

---

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Timestamp-based incremental capture** | Avoids WAL-based CDC overhead on 100 source databases; uses `updated_at` column indexing for reliable, low-impact extraction |
| **ADF Consolidation Layer** | Central merge point prevents 100 individual Fabric connections; reduces CU consumption by 60-70% vs. direct mirroring |
| **Fabric Mirroring with CDC** | Near real-time replication to Lakehouse with automatic schema evolution; tracks `movement` and `shipment` field changes |
| **Medallion Architecture** | Bronze (raw) → Silver (validated) → Gold (enriched) ensures data quality at each layer with DQ gates |
| **EventStream for real-time** | Decouples ingestion from processing; enables parallel consumption by Eventhouse, Lakehouse, and alerts |
| **F16 SKU with burst management** | Optimal cost/performance balance for 100-store workload; avg utilization 4.17% with peak burst handling |

---

## Repository Structure

```
wms-cdc-repo/
├── README.md                              # This file
├── LICENSE
├── .github/
│   └── workflows/
│       └── ci-validation.yml              # CI pipeline for config validation
│
├── docs/
│   ├── 01-architecture.md                 # Detailed architecture deep-dive
│   ├── 02-cdc-implementation.md           # CDC setup and configuration
│   ├── 03-fabric-mirroring.md             # Fabric EventStream & Mirroring
│   ├── 04-medallion-pipeline.md           # Bronze → Silver → Gold pipeline
│   ├── 05-data-quality.md                 # DQ framework & discrepancy handling
│   ├── 06-performance-optimization.md     # CU optimization & cost management
│   ├── 07-operational-excellence.md       # Monitoring, alerting, runbooks
│   └── images/
│       ├── architecture-overview.png
│       ├── fabric-rti-architecture.png
│       ├── fabric-capacity-metrics.png
│       ├── fabric-capacity-metrics-detail.png
│       └── medallion-pipeline.png
│
├── sql/
│   ├── source/
│   │   ├── 00-enable-cdc-tracking.sql     # Enable timestamp columns on source
│   │   ├── 01-create-cdc-indexes.sql      # Optimized indexes for incremental pull
│   │   └── 02-movement-shipment-triggers.sql
│   ├── consolidation/
│   │   ├── 00-create-consolidation-schema.sql
│   │   ├── 01-merge-upsert-procedure.sql
│   │   └── 02-dedup-reconciliation.sql
│   └── fabric/
│       ├── 00-kql-realtime-queries.kql
│       └── 01-lakehouse-views.sql
│
├── pipelines/
│   ├── adf/
│   │   ├── store-incremental-extract.json
│   │   ├── consolidation-merge.json
│   │   └── parameterized-100-store.json
│   └── fabric/
│       ├── bronze-ingestion.json
│       ├── silver-transform.json
│       └── gold-enrichment.json
│
├── config/
│   ├── store-registry.yaml                # 100 store connection configs
│   ├── cdc-field-mapping.yaml             # movement & shipment field definitions
│   ├── fabric-capacity-config.yaml        # F16 SKU capacity thresholds
│   └── alerting-rules.yaml                # Monitoring thresholds
│
├── scripts/
│   ├── deploy/
│   │   ├── provision-infrastructure.sh
│   │   └── configure-fabric-mirroring.ps1
│   ├── monitoring/
│   │   ├── capacity-health-check.py
│   │   └── cdc-lag-monitor.py
│   └── maintenance/
│       ├── reindex-source-tables.sql
│       └── purge-bronze-expired.py
│
└── monitoring/
    ├── fabric-capacity-dashboard.json      # FUAM dashboard config
    ├── cdc-lag-alerts.json
    └── copilot-optimization-prompts.md     # Copilot-assisted query tuning
```

---

## Prerequisites

| Component | Version | Purpose |
|-----------|---------|---------|
| Azure PostgreSQL Flexible Server | 16.x | 100 source store databases |
| Azure Data Factory | v2 | Orchestration & consolidation |
| Microsoft Fabric | F16+ SKU | Lakehouse, EventStream, Mirroring |
| Azure Key Vault | — | Connection string & secret management |
| Terraform / Bicep | 1.5+ | Infrastructure as Code |
| Python | 3.11+ | Monitoring scripts |

### Source Database Requirements

Each of the 100 store PostgreSQL databases must have:

```sql
-- Required columns on all WMS tables subject to CDC
ALTER TABLE wms.inventory_movements
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW(),
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW(),
    ADD COLUMN IF NOT EXISTS _cdc_operation VARCHAR(1) DEFAULT 'I';

-- Trigger for automatic timestamp updates
CREATE OR REPLACE FUNCTION update_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    NEW._cdc_operation = 'U';
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
```

---

## Quick Start

### 1. Clone & Configure

```bash
git clone https://github.com/your-org/wms-cdc-fabric.git
cd wms-cdc-fabric

# Configure store registry (update connection details for all 100 stores)
cp config/store-registry.yaml.example config/store-registry.yaml
```

### 2. Provision Infrastructure

```bash
# Deploy Azure resources (PostgreSQL Flex, ADF, Fabric Workspace)
./scripts/deploy/provision-infrastructure.sh \
    --subscription-id <SUB_ID> \
    --resource-group rg-wms-cdc-prod \
    --region southeastasia \
    --fabric-sku F16
```

### 3. Enable CDC on Source Databases

```bash
# Run across all 100 stores (parallelized)
for store_id in $(seq -w 1 100); do
    psql -h store-${store_id}.postgres.database.azure.com \
         -f sql/source/00-enable-cdc-tracking.sql &
done
wait
```

### 4. Deploy ADF Pipelines

```bash
az datafactory pipeline create \
    --factory-name adf-wms-consolidation \
    --name StoreIncrementalExtract \
    --pipeline @pipelines/adf/parameterized-100-store.json
```

### 5. Configure Fabric Mirroring

```powershell
# Set up EventStream → Mirroring → Lakehouse
./scripts/deploy/configure-fabric-mirroring.ps1 `
    -WorkspaceId <WORKSPACE_ID> `
    -ConsolidationServer <CONSOL_SERVER> `
    -MirrorTargets @("Lakehouse", "Eventhouse")
```

---

## Documentation Index

| Document | Description | Audience |
|----------|-------------|----------|
| [01 — Architecture](docs/01-architecture.md) | End-to-end architecture, component interaction, DR strategy | Architects, Tech Leads |
| [02 — CDC Implementation](docs/02-cdc-implementation.md) | Timestamp-based CDC setup, 100-store extraction, field mapping | Data Engineers |
| [03 — Fabric Mirroring](docs/03-fabric-mirroring.md) | EventStream, Mirroring, Real-Time Intelligence configuration | Fabric Admins, Data Engineers |
| [04 — Medallion Pipeline](docs/04-medallion-pipeline.md) | Bronze → Silver → Gold transformation with DQ gates | Data Engineers, Analysts |
| [05 — Data Quality](docs/05-data-quality.md) | Discrepancy detection, reconciliation, lineage tracking | Data Quality Engineers |
| [06 — Performance Optimization](docs/06-performance-optimization.md) | CU management, F16 tuning, Copilot-assisted optimization | Platform Engineers |
| [07 — Operational Excellence](docs/07-operational-excellence.md) | Monitoring, alerting, incident response, capacity planning | SRE, DevOps |

---

## Performance & Cost Optimization

![Fabric Capacity Metrics](docs/images/fabric-capacity-metrics.png)

*Fabric Capacity Metrics dashboard — F16 SKU operating at 4.17% avg utilization with peak burst at 7148.63%*

### CU Optimization Strategy (F16 SKU)

| Strategy | Impact | Implementation |
|----------|--------|----------------|
| **Batch consolidation before Fabric** | -60% CU | ADF merges 100 stores → 1 stream |
| **Micro-batch EventStream (5-min windows)** | -30% CU | Reduces EventStream trigger frequency |
| **KQL query optimization** | -25% CU | Materialized views, query folding |
| **Off-peak scheduling** | -40% CU | Bulk loads between 00:00-06:00 WIB |
| **Copilot-assisted tuning** | -15% CU | AI-driven query and pipeline suggestions |

> **Target**: Maintain average utilization below 10% on F16, with burst headroom for month-end peaks.

See [Performance Optimization Guide](docs/06-performance-optimization.md) for detailed implementation.

---

## Monitoring & Operational Excellence

### Health Dashboard Metrics

| Metric | Threshold (Warning) | Threshold (Critical) | Action |
|--------|---------------------|----------------------|--------|
| CDC Lag (source → consolidation) | > 15 min | > 30 min | Scale ADF IRs |
| CDC Lag (consolidation → Fabric) | > 10 min | > 20 min | Check EventStream health |
| Fabric CU Utilization (avg) | > 50% | > 80% | Review workload scheduling |
| Fabric CU Utilization (peak) | > 5000% | > 8000% | Enable autoscale / upgrade SKU |
| Data Quality Score (Silver) | < 98% | < 95% | Trigger DQ investigation |
| Store Connectivity | < 98 stores | < 95 stores | Network / firewall check |

### Copilot Integration Points

Microsoft Copilot in Fabric is leveraged at three optimization layers:

1. **Query Optimization** — Copilot suggests KQL and SQL query rewrites to reduce CU consumption
2. **Pipeline Tuning** — Identifies bottleneck activities in ADF and Fabric pipelines
3. **Capacity Forecasting** — Predicts CU demand based on historical patterns for proactive scaling

---

## Key CDC Fields Tracked

The pipeline specifically captures changes in **movement** and **shipment** fields critical to WMS operations:

```yaml
cdc_tracked_fields:
  movements:
    - movement_id          # PK
    - movement_type        # INBOUND | OUTBOUND | TRANSFER | ADJUSTMENT
    - sku_code
    - quantity
    - from_location
    - to_location
    - movement_timestamp
    - operator_id
    - movement_status      # PENDING | IN_TRANSIT | COMPLETED | CANCELLED
    
  shipments:
    - shipment_id          # PK
    - shipment_type        # DISPATCH | RECEIVING | RETURN
    - carrier_code
    - tracking_number
    - shipment_status      # CREATED | PICKED | PACKED | SHIPPED | DELIVERED
    - expected_delivery
    - actual_delivery
    - line_items           # JSON array of SKU + qty
    - store_id             # Source store identifier (001-100)
```

---

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/add-store-group-partitioning`)
3. Commit changes with conventional commits (`feat:`, `fix:`, `docs:`)
4. Open a Pull Request against `main`
5. Ensure CI validation passes (schema checks, config validation)

### Branching Strategy

| Branch | Purpose |
|--------|---------|
| `main` | Production-ready configurations |
| `develop` | Integration branch for next release |
| `feature/*` | New capabilities |
| `hotfix/*` | Critical production fixes |

---

## License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.

---

> **Maintained by**: Enterprise Data Engineering Team  
> **Last Updated**: February 2026  
> **Fabric SKU**: F16 | **Stores**: 100 | **CDC Latency SLA**: < 15 minutes
