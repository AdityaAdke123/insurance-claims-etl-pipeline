"""
pipeline.py
-----------
Pipeline Orchestrator — mirrors the Control-M job dependency chain.

Control-M Job Chain (production):
  [File Sensor 15-min poll]
        ↓
  [JOB_01: BRONZE_LOAD       — SLA: 45 min]
        ↓
  [JOB_02: SILVER_TRANSFORM  — SLA: 90 min]
        ↓
  [JOB_03: GOLD_AGGREGATION  — SLA: 30 min]
        ↓
  [JOB_04: AUDIT_VALIDATION  — SLA: 5  min]

Each job has: max_retries=3, retry_backoff=10min, alerting on SLA breach.
SLA compliance is tracked in the AUDIT_LOG table inserted by JOB_04.
"""

import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.pipeline_config import BATCH_PREFIX
from src.data_generator  import generate_raw_data
from src.bronze_layer    import run_bronze
from src.silver_layer    import run_silver
from src.gold_layer      import run_gold
from src.audit_logger    import AuditLogger


def run_pipeline(batch_date: str = None) -> dict:
    """
    Execute the full NAIC Claims ETL pipeline end-to-end.

    Orchestrates all four layers in sequence, logs SLA compliance
    for each layer, and returns a final summary dictionary.

    Parameters
    ----------
    batch_date : str, optional
        Date string in YYYYMMDD format. Defaults to today.

    Returns
    -------
    dict : Pipeline run summary including SLA compliance rate.
    """
    if batch_date is None:
        batch_date = datetime.today().strftime("%Y%m%d")

    batch_id = f"{BATCH_PREFIX}_{batch_date}"
    logger   = AuditLogger(batch_id=batch_id)

    _print_banner(batch_id)

    # ── JOB_00: Generate synthetic NAIC source data ───────────────────────────
    print("\n📥  [JOB_00] GENERATING SYNTHETIC NAIC SOURCE DATA")
    print("─" * 60)
    raw_file = generate_raw_data(batch_date=batch_date)

    # ── JOB_01: Bronze Layer ──────────────────────────────────────────────────
    print("\n🥉  [JOB_01] BRONZE LAYER  —  Raw Ingestion")
    print("─" * 60)
    bronze_path, b_in, b_out, b_start, b_end = run_bronze(raw_file, batch_id)
    logger.log_layer(
        layer="BRONZE",
        start_time=b_start, end_time=b_end,
        records_in=b_in, records_out=b_out,
        notes="Source Qualifier + Expression Transformation (audit metadata)"
    )

    # ── JOB_02: Silver Layer ──────────────────────────────────────────────────
    print("\n🥈  [JOB_02] SILVER LAYER  —  Validation & Transformation")
    print("─" * 60)
    silver_path, q_path, s_in, s_out, s_q, s_start, s_end = run_silver(bronze_path, batch_id)
    logger.log_layer(
        layer="SILVER",
        start_time=s_start, end_time=s_end,
        records_in=s_in, records_out=s_out,
        records_quarantined=s_q,
        notes="Router + Lookup + Expression Transforms; Trailing-zero DQ fix; SCD Type 2"
    )

    # ── JOB_03: Gold Layer ────────────────────────────────────────────────────
    print("\n🥇  [JOB_03] GOLD LAYER  —  Business-Ready Aggregations")
    print("─" * 60)
    gold_paths, g_in, g_out, g_start, g_end = run_gold(silver_path, batch_id)
    logger.log_layer(
        layer="GOLD",
        start_time=g_start, end_time=g_end,
        records_in=g_in, records_out=g_out,
        notes="Aggregator Transformation: 5 Gold tables with cluster key sort"
    )

    # ── JOB_04: Audit Validation ──────────────────────────────────────────────
    print("\n📋  [JOB_04] AUDIT VALIDATION  —  SLA Compliance Check")
    print("─" * 60)
    audit_start = datetime.now()
    summary     = logger.get_summary()
    audit_end   = datetime.now()
    logger.log_layer(
        layer="AUDIT",
        start_time=audit_start, end_time=audit_end,
        records_in=b_in, records_out=s_out,
        notes=f"Overall SLA compliance: {summary['sla_compliance']}%"
    )

    # ── Final Report ──────────────────────────────────────────────────────────
    _print_summary(summary, logger)
    return summary


def _print_banner(batch_id: str):
    """Print pipeline start banner."""
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print("\n" + "═" * 65)
    print("  NAIC INSURANCE CLAIMS ETL PIPELINE")
    print("  Informatica PowerCenter  │  Snowflake  │  Control-M")
    print("═" * 65)
    print(f"  Batch ID  : {batch_id}")
    print(f"  Started   : {now}")
    print("═" * 65)


def _print_summary(summary: dict, logger: AuditLogger):
    """Print the final pipeline execution summary."""
    sla   = summary["sla_compliance"]
    color = "\033[92m" if sla >= 99.0 else "\033[93m" if sla >= 95.0 else "\033[91m"
    reset = "\033[0m"

    print("\n" + "═" * 65)
    print("  PIPELINE COMPLETE — EXECUTION SUMMARY")
    print("═" * 65)
    print(f"  Run ID              : {summary['run_id']}")
    print(f"  Batch ID            : {summary['batch_id']}")
    print(f"  Layers completed    : {summary['layers_run']}")
    print(f"  Total duration      : {summary['total_duration']:.2f}s")
    print(f"  Records ingested    : {summary['records_ingested']:,}")
    print(f"  Records to Gold     : {summary['records_to_gold']:,}")
    print(f"  Records quarantined : {summary['quarantined']:,}")
    print(f"  SLA compliance      : {color}{sla}%{reset}")
    print("═" * 65)

    # Layer-level detail
    print("\n  LAYER DETAIL:")
    print(f"  {'Layer':<10} {'Duration':>10}  {'Records In':>12}  {'Records Out':>12}  {'SLA Met':>8}")
    print("  " + "-" * 58)
    for entry in logger.entries:
        print(
            f"  {entry['LAYER']:<10} "
            f"{entry['DURATION_SECONDS']:>9.2f}s  "
            f"{entry['RECORDS_IN']:>12,}  "
            f"{entry['RECORDS_OUT']:>12,}  "
            f"{entry['SLA_MET']:>8}"
        )
    print("═" * 65)
    print(f"\n  📁 All outputs written to data/ and logs/ directories.")
    print(f"  📊 Open architecture.html in your browser to view the pipeline diagram.\n")
