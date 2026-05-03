"""
gold_layer.py
-------------
GOLD LAYER — Business-Ready Aggregations
Mirrors the Informatica PowerCenter Aggregator Transformation feeding
the Snowflake ANALYTICS_DB (gold layer).

Responsibilities:
  - Aggregate Silver output into business-ready summary tables
  - Apply cluster key equivalent (sort by high-frequency query columns)
  - Produce materialized view equivalents (pre-computed CSVs)
  - Five output tables that feed the downstream reporting layer:

    1. claims_by_carrier.csv    → carrier-level performance KPIs
    2. claims_by_state.csv      → state-level risk distribution
    3. claims_by_lob.csv        → line-of-business analysis
    4. monthly_summary.csv      → monthly trend data for dashboards
    5. loss_type_analysis.csv   → loss type breakdown for actuarial

In production these write to Snowflake ANALYTICS_DB with cluster keys on
CARRIER_NAIC_CODE and INCIDENT_MONTH for sub-second dashboard queries.
"""

import os
import pandas as pd
import numpy as np
from datetime import datetime

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.pipeline_config import GOLD_DIR, CARRIER_REF_FILE


def _load_carrier_names() -> dict:
    """Load carrier name lookup for enriching Gold output."""
    carriers = pd.read_csv(CARRIER_REF_FILE, dtype=str)
    return dict(zip(carriers["CARRIER_NAIC_CODE"], carriers["CARRIER_NAME"]))


def _build_claims_by_carrier(df: pd.DataFrame, carrier_names: dict) -> pd.DataFrame:
    """
    Carrier-level claims aggregation.
    Primary output used by underwriting and actuarial teams.
    Cluster key: CARRIER_NAIC_CODE (mirrors Snowflake cluster key config).
    """
    agg = df.groupby("CARRIER_NAIC_CODE").agg(
        TOTAL_CLAIMS        =("CLAIM_ID",     "count"),
        TOTAL_CLAIM_AMOUNT  =("CLAIM_AMOUNT", "sum"),
        AVG_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "mean"),
        MAX_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "max"),
        MIN_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "min"),
        OPEN_CLAIMS         =("CLAIM_STATUS", lambda x: (x == "OPEN").sum()),
        CLOSED_CLAIMS       =("CLAIM_STATUS", lambda x: (x == "CLOSED").sum()),
        STATES_COVERED      =("STATE_CODE",   "nunique"),
        LINES_OF_BUSINESS   =("LINE_OF_BUSINESS", "nunique"),
    ).reset_index()

    agg["CARRIER_NAME"]      = agg["CARRIER_NAIC_CODE"].map(carrier_names).fillna("Unknown")
    agg["AVG_CLAIM_AMOUNT"]  = agg["AVG_CLAIM_AMOUNT"].round(2)
    agg["TOTAL_CLAIM_AMOUNT"] = agg["TOTAL_CLAIM_AMOUNT"].round(2)
    agg["CLOSE_RATE_PCT"]    = (agg["CLOSED_CLAIMS"] / agg["TOTAL_CLAIMS"] * 100).round(1)

    # Cluster key equivalent: sort by carrier code for Snowflake micro-partition alignment
    return agg.sort_values("CARRIER_NAIC_CODE").reset_index(drop=True)


def _build_claims_by_state(df: pd.DataFrame) -> pd.DataFrame:
    """
    State-level risk distribution.
    Used for geographic underwriting strategy and regulatory filings.
    """
    agg = df.groupby("STATE_CODE").agg(
        TOTAL_CLAIMS        =("CLAIM_ID",     "count"),
        TOTAL_CLAIM_AMOUNT  =("CLAIM_AMOUNT", "sum"),
        AVG_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "mean"),
        UNIQUE_CARRIERS     =("CARRIER_NAIC_CODE", "nunique"),
        UNIQUE_POLICIES     =("POLICY_NUMBER", "nunique"),
        OPEN_CLAIMS         =("CLAIM_STATUS", lambda x: (x == "OPEN").sum()),
    ).reset_index()

    agg["AVG_CLAIM_AMOUNT"]   = agg["AVG_CLAIM_AMOUNT"].round(2)
    agg["TOTAL_CLAIM_AMOUNT"] = agg["TOTAL_CLAIM_AMOUNT"].round(2)
    agg["CLAIMS_PER_CARRIER"] = (agg["TOTAL_CLAIMS"] / agg["UNIQUE_CARRIERS"]).round(1)

    return agg.sort_values("TOTAL_CLAIMS", ascending=False).reset_index(drop=True)


def _build_claims_by_lob(df: pd.DataFrame) -> pd.DataFrame:
    """
    Line-of-business analysis.
    Used by product pricing and actuarial teams.
    """
    agg = df.groupby("LINE_OF_BUSINESS").agg(
        TOTAL_CLAIMS        =("CLAIM_ID",     "count"),
        TOTAL_CLAIM_AMOUNT  =("CLAIM_AMOUNT", "sum"),
        AVG_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "mean"),
        MEDIAN_CLAIM_AMOUNT =("CLAIM_AMOUNT", "median"),
        MAX_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "max"),
        OPEN_CLAIMS         =("CLAIM_STATUS", lambda x: (x == "OPEN").sum()),
        UNIQUE_STATES       =("STATE_CODE",   "nunique"),
    ).reset_index()

    agg["AVG_CLAIM_AMOUNT"]    = agg["AVG_CLAIM_AMOUNT"].round(2)
    agg["MEDIAN_CLAIM_AMOUNT"] = agg["MEDIAN_CLAIM_AMOUNT"].round(2)
    agg["TOTAL_CLAIM_AMOUNT"]  = agg["TOTAL_CLAIM_AMOUNT"].round(2)
    agg["PCT_OF_TOTAL_CLAIMS"] = (agg["TOTAL_CLAIMS"] / agg["TOTAL_CLAIMS"].sum() * 100).round(1)

    return agg.sort_values("TOTAL_CLAIM_AMOUNT", ascending=False).reset_index(drop=True)


def _build_monthly_summary(df: pd.DataFrame) -> pd.DataFrame:
    """
    Monthly trend summary for executive dashboards.
    Cluster key: INCIDENT_MONTH for time-series query performance.
    """
    df = df.copy()
    df["INCIDENT_DATE"]  = pd.to_datetime(df["INCIDENT_DATE"], errors="coerce")
    df["INCIDENT_MONTH"] = df["INCIDENT_DATE"].dt.to_period("M").astype(str)

    agg = df.groupby("INCIDENT_MONTH").agg(
        TOTAL_CLAIMS        =("CLAIM_ID",     "count"),
        TOTAL_CLAIM_AMOUNT  =("CLAIM_AMOUNT", "sum"),
        AVG_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "mean"),
        NEW_OPEN_CLAIMS     =("CLAIM_STATUS", lambda x: (x == "OPEN").sum()),
        CLOSED_CLAIMS       =("CLAIM_STATUS", lambda x: (x == "CLOSED").sum()),
        UNIQUE_CARRIERS     =("CARRIER_NAIC_CODE", "nunique"),
        UNIQUE_STATES       =("STATE_CODE",   "nunique"),
    ).reset_index()

    agg["AVG_CLAIM_AMOUNT"]   = agg["AVG_CLAIM_AMOUNT"].round(2)
    agg["TOTAL_CLAIM_AMOUNT"] = agg["TOTAL_CLAIM_AMOUNT"].round(2)

    return agg.sort_values("INCIDENT_MONTH").reset_index(drop=True)


def _build_loss_type_analysis(df: pd.DataFrame) -> pd.DataFrame:
    """
    Loss type breakdown for actuarial analysis and reinsurance pricing.
    """
    agg = df.groupby(["LOSS_TYPE", "LINE_OF_BUSINESS"]).agg(
        TOTAL_CLAIMS        =("CLAIM_ID",     "count"),
        TOTAL_CLAIM_AMOUNT  =("CLAIM_AMOUNT", "sum"),
        AVG_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "mean"),
        MAX_CLAIM_AMOUNT    =("CLAIM_AMOUNT", "max"),
    ).reset_index()

    agg["AVG_CLAIM_AMOUNT"]   = agg["AVG_CLAIM_AMOUNT"].round(2)
    agg["TOTAL_CLAIM_AMOUNT"] = agg["TOTAL_CLAIM_AMOUNT"].round(2)

    return agg.sort_values("TOTAL_CLAIM_AMOUNT", ascending=False).reset_index(drop=True)


def run_gold(silver_file_path: str, batch_id: str) -> tuple:
    """
    Execute the Gold aggregation layer.

    Reads Silver output and produces five business-ready summary tables.
    All outputs are sorted by their cluster key equivalent for optimal
    query performance when loaded into Snowflake ANALYTICS_DB.

    Returns
    -------
    tuple : (output_paths: list, records_in: int, records_out_total: int, start_time, end_time)
    """
    start_time = datetime.now()
    os.makedirs(GOLD_DIR, exist_ok=True)

    date_str      = batch_id.split("_")[-1] if "_" in batch_id else batch_id
    carrier_names = _load_carrier_names()

    # ── Read Silver ───────────────────────────────────────────────────────────
    df         = pd.read_csv(silver_file_path, dtype=str)
    records_in = len(df)
    df["CLAIM_AMOUNT"] = pd.to_numeric(df["CLAIM_AMOUNT"], errors="coerce").fillna(0.0)

    # ── Build all five Gold tables ────────────────────────────────────────────
    tables = {
        f"claims_by_carrier_{date_str}.csv":     _build_claims_by_carrier(df, carrier_names),
        f"claims_by_state_{date_str}.csv":       _build_claims_by_state(df),
        f"claims_by_lob_{date_str}.csv":         _build_claims_by_lob(df),
        f"monthly_summary_{date_str}.csv":       _build_monthly_summary(df),
        f"loss_type_analysis_{date_str}.csv":    _build_loss_type_analysis(df),
    }

    output_paths = []
    total_rows   = 0

    for filename, table_df in tables.items():
        path = os.path.join(GOLD_DIR, filename)
        table_df.to_csv(path, index=False)
        output_paths.append(path)
        total_rows += len(table_df)
        print(f"  ✓ {filename:<45} ({len(table_df):,} rows)")

    end_time = datetime.now()
    duration = (end_time - start_time).total_seconds()

    print(f"  ✓ Gold complete: {records_in:,} Silver records → {len(tables)} Gold tables ({total_rows:,} aggregate rows)")
    print(f"  ✓ Duration: {duration:.2f}s")

    return output_paths, records_in, total_rows, start_time, end_time
