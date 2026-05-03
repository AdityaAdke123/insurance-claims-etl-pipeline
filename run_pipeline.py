"""
run_pipeline.py
---------------
Entry point for the NAIC Insurance Claims ETL Pipeline.

Usage (Windows):
    python run_pipeline.py

Requirements:
    pip install -r requirements.txt

What this runs:
    JOB_00 → Generate synthetic NAIC source data (50,000 records)
    JOB_01 → Bronze Layer  : raw ingestion + audit metadata
    JOB_02 → Silver Layer  : validation, DQ correction, routing
    JOB_03 → Gold Layer    : 5 business-ready aggregation tables
    JOB_04 → Audit Layer   : SLA compliance check + audit log

Outputs:
    data/raw/          — source NAIC claims CSV
    data/bronze/       — raw + audit metadata
    data/silver/       — cleaned + validated records
    data/quarantine/   — failed records with reason codes
    data/gold/         — 5 aggregated business tables
    logs/audit_log.csv — SLA compliance audit trail
"""

import sys
import os

# Ensure project root is in path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from src.pipeline import run_pipeline

if __name__ == "__main__":
    run_pipeline()
