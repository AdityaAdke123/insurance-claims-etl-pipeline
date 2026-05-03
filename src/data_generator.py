"""
data_generator.py
-----------------
Generates realistic synthetic NAIC property-casualty insurance claim records.
Intentionally embeds known data quality defects to demonstrate Silver layer
validation — most critically the 23% trailing-zero defect that inflates
claim amounts by 100x (e.g. $500 stored as $50,000).

In production, this data arrives via SFTP from NAIC regulatory feeds.
For demo, we generate it here to mirror that source structure exactly.
"""

import os
import uuid
import hashlib
import numpy as np
import pandas as pd
from datetime import datetime, timedelta

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.pipeline_config import (
    RAW_DIR, CARRIER_REF_FILE, STATE_REF_FILE,
    TOTAL_RECORDS, DEFECT_RATE, INVALID_CARRIER_RATE,
    MISSING_VALUE_RATE, RANDOM_SEED, LINES_OF_BUSINESS, LOSS_TYPES,
    VALID_STATUSES, BATCH_PREFIX
)


def _load_reference_data():
    """Load carrier and state reference tables."""
    carriers = pd.read_csv(CARRIER_REF_FILE)
    states   = pd.read_csv(STATE_REF_FILE)
    return carriers["CARRIER_NAIC_CODE"].astype(str).tolist(), states["STATE_CODE"].tolist()


def _generate_claim_id(index: int, batch_date: str) -> str:
    """Generate NAIC-format claim ID: NAIC-YYYY-XXXXXXXX"""
    return f"NAIC-{batch_date[:4]}-{str(index).zfill(8)}"


def _generate_dates(rng, n: int):
    """Generate realistic incident, report, and close date sequences."""
    base_date     = datetime(2024, 1, 1)
    incident_days = rng.integers(0, 365, size=n)
    report_lag    = rng.integers(1, 30,  size=n)   # 1–30 days to report
    close_lag     = rng.integers(30, 365, size=n)  # 30–365 days to close

    incident_dates = [base_date + timedelta(days=int(d)) for d in incident_days]
    report_dates   = [inc + timedelta(days=int(r)) for inc, r in zip(incident_dates, report_lag)]
    close_dates    = [rep + timedelta(days=int(c)) for rep, c in zip(report_dates, close_lag)]

    return incident_dates, report_dates, close_dates


def _inject_trailing_zero_defect(amounts: np.ndarray, rng, defect_rate: float) -> np.ndarray:
    """
    Inject the 23% trailing-zero defect.
    Multiplies selected claim amounts by 100 to simulate the data entry
    error where $500.00 gets stored as $50,000 in the source system.
    This is the critical DQ issue caught in the Silver validation layer.
    """
    defect_mask = rng.random(len(amounts)) < defect_rate
    corrupted   = amounts.copy().astype(float)
    corrupted[defect_mask] = (corrupted[defect_mask] * 100).round(2)
    return corrupted, defect_mask


def generate_raw_data(batch_date: str = None) -> str:
    """
    Generate synthetic NAIC property-casualty claim records and save to
    data/raw/ directory. Returns the path of the generated file.

    Parameters
    ----------
    batch_date : str
        Date string in YYYYMMDD format. Defaults to today.

    Returns
    -------
    str : Path to the generated raw file.
    """
    if batch_date is None:
        batch_date = datetime.today().strftime("%Y%m%d")

    rng = np.random.default_rng(RANDOM_SEED)
    n   = TOTAL_RECORDS

    valid_carrier_codes, valid_state_codes = _load_reference_data()

    # ── Carrier codes (with injected invalid codes) ───────────────────────────
    carrier_pool       = valid_carrier_codes + ["99999", "00000", "11111", "88888"]
    carrier_weights    = [1.0] * len(valid_carrier_codes) + [INVALID_CARRIER_RATE / 4] * 4
    carrier_weights    = np.array(carrier_weights)
    carrier_weights   /= carrier_weights.sum()
    carrier_codes      = rng.choice(carrier_pool, size=n, p=carrier_weights)

    # ── State codes ───────────────────────────────────────────────────────────
    state_codes  = rng.choice(valid_state_codes, size=n)

    # ── Lines of business & loss types ───────────────────────────────────────
    lobs         = rng.choice(LINES_OF_BUSINESS, size=n)
    loss_types   = rng.choice(LOSS_TYPES, size=n)

    # ── Claim amounts (log-normal, representing realistic insurance amounts) ──
    raw_amounts  = np.round(np.exp(rng.normal(7.0, 1.5, size=n)), 2)
    raw_amounts  = np.clip(raw_amounts, 50.0, 500_000.0)

    # ── Inject trailing-zero defect ───────────────────────────────────────────
    claim_amounts, defect_flags = _inject_trailing_zero_defect(raw_amounts, rng, DEFECT_RATE)

    # ── Dates ─────────────────────────────────────────────────────────────────
    incident_dates, report_dates, close_dates = _generate_dates(rng, n)

    # ── Claim status ──────────────────────────────────────────────────────────
    status_weights = [0.25, 0.55, 0.15, 0.05]
    statuses       = rng.choice(VALID_STATUSES, size=n, p=status_weights)

    # ── Open claims don't have close dates ───────────────────────────────────
    close_dates_final = [
        c.strftime("%Y-%m-%d") if s in ["CLOSED", "REOPENED"] else ""
        for c, s in zip(close_dates, statuses)
    ]

    # ── Policy numbers ────────────────────────────────────────────────────────
    policy_numbers = [f"POL-{rng.integers(100000, 999999)}" for _ in range(n)]

    # ── Insured ZIP codes ─────────────────────────────────────────────────────
    zip_codes      = [f"{rng.integers(10000, 99999):05d}" for _ in range(n)]

    # ── Adjuster IDs ──────────────────────────────────────────────────────────
    adjuster_ids   = [f"ADJ-{rng.integers(1000, 9999)}" for _ in range(n)]

    # ── Claim IDs ─────────────────────────────────────────────────────────────
    claim_ids      = [_generate_claim_id(i + 1, batch_date) for i in range(n)]

    # ── Assemble DataFrame ────────────────────────────────────────────────────
    df = pd.DataFrame({
        "CLAIM_ID":           claim_ids,
        "CARRIER_NAIC_CODE":  carrier_codes,
        "STATE_CODE":         state_codes,
        "LINE_OF_BUSINESS":   lobs,
        "INCIDENT_DATE":      [d.strftime("%Y-%m-%d") for d in incident_dates],
        "REPORT_DATE":        [d.strftime("%Y-%m-%d") for d in report_dates],
        "CLOSE_DATE":         close_dates_final,
        "CLAIM_STATUS":       statuses,
        "CLAIM_AMOUNT":       claim_amounts,
        "LOSS_TYPE":          loss_types,
        "POLICY_NUMBER":      policy_numbers,
        "INSURED_ZIP":        zip_codes,
        "ADJUSTER_ID":        adjuster_ids,
    })

    # ── Inject missing values ─────────────────────────────────────────────────
    missing_mask = rng.random(n) < MISSING_VALUE_RATE
    df.loc[missing_mask, "ADJUSTER_ID"] = ""

    # ── Save to raw ───────────────────────────────────────────────────────────
    os.makedirs(RAW_DIR, exist_ok=True)
    output_path = os.path.join(RAW_DIR, f"naic_claims_{batch_date}.csv")
    df.to_csv(output_path, index=False)

    defect_count = int(defect_flags.sum())
    print(f"  ✓ Generated {n:,} records → {output_path}")
    print(f"  ⚠ Injected {defect_count:,} trailing-zero defects ({defect_count/n*100:.1f}%) for Silver validation demo")

    return output_path
