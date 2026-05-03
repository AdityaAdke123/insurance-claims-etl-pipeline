"""
audit_logger.py
---------------
Tracks SLA compliance and pipeline run statistics for every layer.
Mirrors the Control-M audit job that runs at the end of the job chain —
inserts a completion row into the audit log after each layer finishes.

In production this would write to Snowflake AUDIT_LOG table.
For demo, writes to logs/audit_log.csv.
"""

import os
import csv
import uuid
from datetime import datetime
from config.pipeline_config import LOGS_DIR, SLA_BRONZE_SECONDS, SLA_SILVER_SECONDS, SLA_GOLD_SECONDS, SLA_AUDIT_SECONDS


# ─── SLA Thresholds Per Layer ─────────────────────────────────────────────────
SLA_MAP = {
    "BRONZE":    SLA_BRONZE_SECONDS,
    "SILVER":    SLA_SILVER_SECONDS,
    "GOLD":      SLA_GOLD_SECONDS,
    "AUDIT":     SLA_AUDIT_SECONDS,
}

AUDIT_LOG_FILE   = os.path.join(LOGS_DIR, "audit_log.csv")
AUDIT_LOG_FIELDS = [
    "RUN_ID",
    "BATCH_ID",
    "LAYER",
    "START_TIME",
    "END_TIME",
    "DURATION_SECONDS",
    "RECORDS_IN",
    "RECORDS_OUT",
    "RECORDS_QUARANTINED",
    "SLA_THRESHOLD_SECONDS",
    "SLA_MET",
    "STATUS",
    "NOTES",
]


class AuditLogger:
    """
    Logs pipeline layer execution metadata to the audit log.
    Calculates SLA compliance per layer and overall pipeline compliance rate.
    """

    def __init__(self, batch_id: str):
        self.batch_id   = batch_id
        self.run_id     = str(uuid.uuid4())[:8].upper()
        self.entries    = []
        os.makedirs(LOGS_DIR, exist_ok=True)
        self._init_log_file()

    def _init_log_file(self):
        """Create audit log file with header if it doesn't exist."""
        if not os.path.exists(AUDIT_LOG_FILE):
            with open(AUDIT_LOG_FILE, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=AUDIT_LOG_FIELDS)
                writer.writeheader()

    def log_layer(
        self,
        layer: str,
        start_time: datetime,
        end_time: datetime,
        records_in: int,
        records_out: int,
        records_quarantined: int = 0,
        notes: str = "",
    ):
        """
        Log a completed pipeline layer with SLA compliance check.
        Writes immediately to audit_log.csv — mirrors Control-M's per-job audit trail.
        """
        duration   = (end_time - start_time).total_seconds()
        threshold  = SLA_MAP.get(layer.upper(), 99999)
        sla_met    = "YES" if duration <= threshold else "NO"
        status     = "SUCCESS" if records_out > 0 else "WARNING"

        entry = {
            "RUN_ID":                 self.run_id,
            "BATCH_ID":               self.batch_id,
            "LAYER":                  layer.upper(),
            "START_TIME":             start_time.strftime("%Y-%m-%d %H:%M:%S"),
            "END_TIME":               end_time.strftime("%Y-%m-%d %H:%M:%S"),
            "DURATION_SECONDS":       round(duration, 2),
            "RECORDS_IN":             records_in,
            "RECORDS_OUT":            records_out,
            "RECORDS_QUARANTINED":    records_quarantined,
            "SLA_THRESHOLD_SECONDS":  threshold,
            "SLA_MET":                sla_met,
            "STATUS":                 status,
            "NOTES":                  notes,
        }

        self.entries.append(entry)

        with open(AUDIT_LOG_FILE, "a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=AUDIT_LOG_FIELDS)
            writer.writerow(entry)

        return entry

    def get_sla_compliance_rate(self) -> float:
        """
        Calculate overall SLA compliance rate across all layers.
        Matches the KPI tracked in the Control-M dashboard.
        """
        if not self.entries:
            return 0.0
        met   = sum(1 for e in self.entries if e["SLA_MET"] == "YES")
        total = len(self.entries)
        return round((met / total) * 100, 1)

    def get_summary(self) -> dict:
        """Return a summary dict for the final pipeline report."""
        total_in          = sum(e["RECORDS_IN"]          for e in self.entries)
        total_out         = sum(e["RECORDS_OUT"]         for e in self.entries if e["LAYER"] == "SILVER")
        total_quarantined = sum(e["RECORDS_QUARANTINED"] for e in self.entries)
        total_duration    = sum(e["DURATION_SECONDS"]    for e in self.entries)

        return {
            "run_id":           self.run_id,
            "batch_id":         self.batch_id,
            "layers_run":       len(self.entries),
            "total_duration":   round(total_duration, 2),
            "records_ingested": total_in,
            "records_to_gold":  total_out,
            "quarantined":      total_quarantined,
            "sla_compliance":   self.get_sla_compliance_rate(),
        }
