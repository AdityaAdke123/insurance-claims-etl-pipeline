"""
pipeline_config.py
------------------
Central configuration for the Insurance Claims ETL Pipeline.
Mirrors enterprise Control-M SLA thresholds and Informatica mapping settings.
"""

import os

# ─── Base Paths ───────────────────────────────────────────────────────────────
BASE_DIR     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR     = os.path.join(BASE_DIR, "data")
RAW_DIR      = os.path.join(DATA_DIR, "raw")
BRONZE_DIR   = os.path.join(DATA_DIR, "bronze")
SILVER_DIR   = os.path.join(DATA_DIR, "silver")
GOLD_DIR     = os.path.join(DATA_DIR, "gold")
QUARANTINE   = os.path.join(DATA_DIR, "quarantine")
REFERENCE    = os.path.join(DATA_DIR, "reference")
LOGS_DIR     = os.path.join(BASE_DIR, "logs")

# ─── Pipeline Metadata ────────────────────────────────────────────────────────
PIPELINE_NAME    = "NAIC_CLAIMS_ETL"
PIPELINE_VERSION = "1.0.0"
SOURCE_SYSTEM    = "NAIC_PROPERTY_CASUALTY"
BATCH_PREFIX     = "NAIC"

# ─── Data Generation Settings ─────────────────────────────────────────────────
TOTAL_RECORDS        = 50_000          # Scale demo (production: 2.3M)
DEFECT_RATE          = 0.23            # 23% trailing-zero defect rate
INVALID_CARRIER_RATE = 0.04            # 4% invalid carrier codes
MISSING_VALUE_RATE   = 0.03            # 3% missing field rate
REOPEN_RATE          = 0.05            # 5% reopened claims
RANDOM_SEED          = 42

# ─── Control-M SLA Thresholds (seconds) ───────────────────────────────────────
SLA_BRONZE_SECONDS   = 2700            # 45 minutes
SLA_SILVER_SECONDS   = 5400            # 90 minutes
SLA_GOLD_SECONDS     = 1800            # 30 minutes
SLA_AUDIT_SECONDS    = 300             # 5 minutes

# ─── Control-M Retry Configuration ───────────────────────────────────────────
MAX_RETRIES          = 3
RETRY_BACKOFF_SEC    = 600             # 10 minutes between retries

# ─── Informatica Transformation Settings ──────────────────────────────────────
CHUNK_SIZE           = 10_000          # Rows per processing chunk

# ─── Silver Layer — Router Thresholds ─────────────────────────────────────────
# HARD FAIL  → record goes to quarantine, pipeline continues
# SOFT FAIL  → record flagged with DQ warning, allowed through
# PASS       → record clean, proceeds to gold

HARD_FAIL_RULES = [
    "MISSING_CLAIM_ID",
    "MISSING_CLAIM_AMOUNT",
    "NEGATIVE_CLAIM_AMOUNT",
    "INVALID_CARRIER_CODE",
    "REPORT_BEFORE_INCIDENT",
    "INVALID_STATE_CODE",
]

SOFT_FAIL_RULES = [
    "TRAILING_ZERO_CORRECTED",
    "MISSING_CLOSE_DATE",
    "MISSING_ADJUSTER_ID",
    "SUSPICIOUS_CLAIM_AMOUNT",
]

# ─── Silver Layer — Validation Bounds ────────────────────────────────────────
MIN_CLAIM_AMOUNT     = 1.00
MAX_CLAIM_AMOUNT     = 10_000_000.00
TRAILING_ZERO_THRESHOLD = 100          # Amounts divisible by 100 over this value get checked

# ─── Reference Data Files ─────────────────────────────────────────────────────
CARRIER_REF_FILE     = os.path.join(REFERENCE, "carrier_codes.csv")
STATE_REF_FILE       = os.path.join(REFERENCE, "state_codes.csv")

# ─── Valid Claim Statuses ──────────────────────────────────────────────────────
VALID_STATUSES = ["OPEN", "CLOSED", "PENDING", "REOPENED"]

# ─── Lines of Business (NAIC Property-Casualty) ───────────────────────────────
LINES_OF_BUSINESS = [
    "Homeowners",
    "Commercial Multi-Peril",
    "Fire",
    "Allied Lines",
    "Farmowners",
    "Private Passenger Auto",
    "Commercial Auto",
    "Workers Compensation",
    "General Liability",
    "Medical Malpractice",
    "Inland Marine",
]

# ─── Loss Types ───────────────────────────────────────────────────────────────
LOSS_TYPES = [
    "Water Damage",
    "Wind/Hail",
    "Fire",
    "Theft/Burglary",
    "Liability",
    "Collision",
    "Medical",
    "Structural Damage",
    "Natural Disaster",
    "Vandalism",
]
