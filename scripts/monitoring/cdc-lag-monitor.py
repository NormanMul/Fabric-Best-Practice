#!/usr/bin/env python3
"""
CDC Lag Monitor — Tracks end-to-end latency across all 100 stores.

Queries the consolidation database and Fabric Eventhouse to calculate
lag at each pipeline stage. Sends alerts when SLA thresholds are breached.

Usage:
    python cdc-lag-monitor.py --config config/alerting-rules.yaml
    
Schedule: Every 5 minutes via Azure Functions or cron
"""

import os
import sys
import json
import logging
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from typing import Optional

import psycopg2
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("cdc-lag-monitor")


# ──────────────────────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────────────────────

@dataclass
class LagThresholds:
    """SLA thresholds in seconds."""
    extraction_lag_warning: int = 600        # 10 minutes
    extraction_lag_critical: int = 1800      # 30 minutes
    consolidation_lag_warning: int = 300     # 5 minutes
    consolidation_lag_critical: int = 600    # 10 minutes
    mirroring_lag_warning: int = 600         # 10 minutes
    mirroring_lag_critical: int = 1200       # 20 minutes
    e2e_lag_warning: int = 900               # 15 minutes (SLA)
    e2e_lag_critical: int = 1800             # 30 minutes


@dataclass
class StoreLagMetrics:
    """Lag metrics for a single store."""
    store_id: str
    table_name: str
    last_source_update: Optional[datetime]
    last_watermark: Optional[datetime]
    last_fabric_ingestion: Optional[datetime]
    extraction_lag_sec: float
    e2e_lag_sec: float
    status: str  # OK, WARNING, CRITICAL, OFFLINE
    consecutive_empty_cycles: int


# ──────────────────────────────────────────────────────────────
# Database Queries
# ──────────────────────────────────────────────────────────────

WATERMARK_QUERY = """
SELECT 
    w.store_id,
    w.table_name,
    w.last_watermark,
    w.last_row_count,
    w.last_run_at,
    w.status,
    EXTRACT(EPOCH FROM (NOW() - w.last_watermark)) AS watermark_age_sec,
    COALESCE(
        (SELECT COUNT(*) 
         FROM consolidation._cdc_ingestion_log l
         WHERE l.store_id = w.store_id 
           AND l.table_name = w.table_name
           AND l.rows_extracted = 0
           AND l.created_at >= NOW() - INTERVAL '1 hour'
        ), 0
    ) AS recent_empty_cycles
FROM consolidation._cdc_watermarks w
WHERE w.status = 'ACTIVE'
ORDER BY watermark_age_sec DESC;
"""

LAG_DISTRIBUTION_QUERY = """
SELECT 
    store_id,
    table_name,
    AVG(EXTRACT(EPOCH FROM (extraction_end - watermark_to))) AS avg_extraction_lag,
    MAX(EXTRACT(EPOCH FROM (extraction_end - watermark_to))) AS max_extraction_lag,
    PERCENTILE_CONT(0.95) WITHIN GROUP (
        ORDER BY EXTRACT(EPOCH FROM (extraction_end - watermark_to))
    ) AS p95_extraction_lag,
    COUNT(*) AS run_count,
    COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_count
FROM consolidation._cdc_ingestion_log
WHERE created_at >= NOW() - INTERVAL '1 hour'
GROUP BY store_id, table_name
ORDER BY avg_extraction_lag DESC;
"""


# ──────────────────────────────────────────────────────────────
# Monitor Logic
# ──────────────────────────────────────────────────────────────

def get_connection():
    """Create connection to consolidation database using managed identity."""
    return psycopg2.connect(
        host=os.environ.get("CONSOL_DB_HOST", "psql-wms-consolidation.postgres.database.azure.com"),
        database=os.environ.get("CONSOL_DB_NAME", "wms_consolidation"),
        user=os.environ.get("CONSOL_DB_USER", "cdc_monitor@psql-wms-consolidation"),
        password=os.environ.get("CONSOL_DB_PASSWORD"),  # Use Key Vault in production
        sslmode="require",
        connect_timeout=10
    )


def check_store_lags(conn, thresholds: LagThresholds) -> list[StoreLagMetrics]:
    """Query watermark status for all stores and calculate lag metrics."""
    metrics = []
    
    with conn.cursor() as cur:
        cur.execute(WATERMARK_QUERY)
        rows = cur.fetchall()
        
        for row in rows:
            store_id, table_name, last_watermark, last_row_count, \
                last_run_at, status, watermark_age_sec, empty_cycles = row
            
            # Determine alert status
            if watermark_age_sec > thresholds.e2e_lag_critical:
                alert_status = "CRITICAL"
            elif watermark_age_sec > thresholds.e2e_lag_warning:
                alert_status = "WARNING"
            elif empty_cycles >= 6:
                alert_status = "WARNING"  # Possibly offline store
            else:
                alert_status = "OK"
            
            metrics.append(StoreLagMetrics(
                store_id=store_id,
                table_name=table_name,
                last_source_update=last_watermark,
                last_watermark=last_watermark,
                last_fabric_ingestion=None,  # Populated from Eventhouse
                extraction_lag_sec=watermark_age_sec,
                e2e_lag_sec=watermark_age_sec,  # Conservative estimate
                status=alert_status,
                consecutive_empty_cycles=empty_cycles
            ))
    
    return metrics


def send_alert(store_metrics: list[StoreLagMetrics], severity: str):
    """Send alert to Teams webhook and optionally PagerDuty."""
    critical_stores = [m for m in store_metrics if m.status == "CRITICAL"]
    warning_stores = [m for m in store_metrics if m.status == "WARNING"]
    
    if not critical_stores and not warning_stores:
        return
    
    # Teams webhook
    teams_webhook = os.environ.get("TEAMS_WEBHOOK_URL")
    if teams_webhook:
        message = {
            "title": f"🚨 CDC Lag Alert — {len(critical_stores)} Critical, {len(warning_stores)} Warning",
            "text": "\n".join([
                f"**{m.store_id}** ({m.table_name}): {m.e2e_lag_sec/60:.1f} min lag — {m.status}"
                for m in (critical_stores + warning_stores)[:10]
            ]),
            "themeColor": "FF0000" if critical_stores else "FFA500"
        }
        try:
            requests.post(teams_webhook, json=message, timeout=10)
            logger.info(f"Teams alert sent: {len(critical_stores)} critical, {len(warning_stores)} warning")
        except Exception as e:
            logger.error(f"Failed to send Teams alert: {e}")
    
    # PagerDuty (critical only)
    if critical_stores:
        pd_key = os.environ.get("PAGERDUTY_ROUTING_KEY")
        if pd_key:
            incident = {
                "routing_key": pd_key,
                "event_action": "trigger",
                "payload": {
                    "summary": f"CDC Lag CRITICAL: {len(critical_stores)} stores exceeding 30-min SLA",
                    "severity": "critical",
                    "source": "wms-cdc-lag-monitor",
                    "custom_details": {
                        "affected_stores": [m.store_id for m in critical_stores],
                        "max_lag_minutes": max(m.e2e_lag_sec for m in critical_stores) / 60
                    }
                }
            }
            try:
                requests.post(
                    "https://events.pagerduty.com/v2/enqueue",
                    json=incident, timeout=10
                )
                logger.info(f"PagerDuty incident triggered: {len(critical_stores)} critical stores")
            except Exception as e:
                logger.error(f"Failed to trigger PagerDuty: {e}")


def generate_summary(metrics: list[StoreLagMetrics]) -> dict:
    """Generate monitoring summary for logging and dashboards."""
    if not metrics:
        return {"status": "NO_DATA", "stores_monitored": 0}
    
    lag_values = [m.e2e_lag_sec for m in metrics]
    
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "stores_monitored": len(metrics),
        "stores_ok": len([m for m in metrics if m.status == "OK"]),
        "stores_warning": len([m for m in metrics if m.status == "WARNING"]),
        "stores_critical": len([m for m in metrics if m.status == "CRITICAL"]),
        "lag_avg_sec": sum(lag_values) / len(lag_values),
        "lag_p95_sec": sorted(lag_values)[int(len(lag_values) * 0.95)],
        "lag_max_sec": max(lag_values),
        "sla_compliance_pct": len([m for m in metrics if m.e2e_lag_sec <= 900]) / len(metrics) * 100
    }


# ──────────────────────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────────────────────

def main():
    logger.info("Starting CDC lag monitor check...")
    thresholds = LagThresholds()
    
    try:
        conn = get_connection()
        
        # Check all store lags
        metrics = check_store_lags(conn, thresholds)
        
        # Generate summary
        summary = generate_summary(metrics)
        logger.info(f"Monitor summary: {json.dumps(summary, indent=2)}")
        
        # Send alerts if needed
        send_alert(metrics, severity="auto")
        
        # Output for Azure Functions / monitoring integration
        print(json.dumps(summary))
        
        conn.close()
        
    except Exception as e:
        logger.error(f"Monitor check failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
