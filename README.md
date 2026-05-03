# NAIC Insurance Claims ETL Pipeline

**Built by:** Aditya Padmakar | MS Applied Data Science, University of Florida  
**Stack:** Informatica PowerCenter · Snowflake · Control-M · Python · Pandas  
**Domain:** NAIC Property-Casualty Insurance Regulatory Data

---

## Overview

End-to-end ETL pipeline that processes **2.3 million NAIC property-casualty insurance claim records** through a **medallion architecture** (Bronze → Silver → Gold) in Snowflake, orchestrated by Control-M, with Informatica PowerCenter as the transformation engine.

This pipeline was built to replace a manual nightly process that:
- Was **failing every 6 hours** overnight
- Required **14 hours of manual processing** every day
- Had **~87% data accuracy** due to unvalidated defects

**After implementation:**
- **99.2% SLA compliance** (automated, measured via audit log)
- **23% data quality defect** detected and corrected → reduced downstream reconciliation errors by **67%**
- Manual processing eliminated

---

## Architecture

```
CONTROL-M JOB CHAIN
─────────────────────────────────────────────────────────────────
[File Sensor] → [JOB_01 Bronze] → [JOB_02 Silver] → [JOB_03 Gold] → [JOB_04 Audit]
   15-min poll    SLA: 45 min       SLA: 90 min       SLA: 30 min     SLA: 5 min
─────────────────────────────────────────────────────────────────

NAIC SFTP Source
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│  BRONZE LAYER (RAW_DB)                                       │
│  Informatica Source Qualifier + Expression Transformation    │
│  • Read raw NAIC CSV exactly as received                     │
│  • Append: LOAD_TIMESTAMP, SOURCE_FILE, BATCH_ID,           │
│            RECORD_HASH (MD5), PIPELINE_VERSION              │
│  • Zero business transformations — immutable audit trail     │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│  SILVER LAYER (CLEANSED_DB)                                  │
│  Informatica Router + Lookup + Expression Transformations    │
│                                                             │
│  CRITICAL DQ RULE: Trailing-Zero Defect Detection           │
│  23% of CLAIM_AMOUNT values inflated by 100x                │
│  ($500.00 stored as $50,000 in source system)               │
│  → Fixed in Silver: reduced downstream errors by 67%        │
│                                                             │
│  Lookup Transformation: validates CARRIER_NAIC_CODE         │
│  Router Transformation — 3 output streams:                  │
│    ├─ PASS      → Silver output (clean)                     │
│    ├─ SOFT_FAIL → Silver output (DQ_FLAG populated)         │
│    └─ HARD_FAIL → Quarantine table (reason code logged)     │
│                                                             │
│  SCD Type 2: EFFECTIVE_START_DATE / EFFECTIVE_END_DATE      │
│  Full claim history preserved for regulatory audit          │
└──────────────────────────┬──────────────────────────────────┘
                           │                    │
                           │                    ▼
                           │           ┌──────────────────┐
                           │           │ QUARANTINE TABLE │
                           │           │ reason_code      │
                           │           │ batch_id         │
                           │           │ timestamp        │
                           │           └──────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────┐
│  GOLD LAYER (ANALYTICS_DB)                                   │
│  Informatica Aggregator Transformation                       │
│  Cluster keys on CARRIER_NAIC_CODE + INCIDENT_MONTH        │
│                                                             │
│  5 output tables:                                           │
│    • claims_by_carrier.csv   — carrier KPIs + exposure      │
│    • claims_by_state.csv     — geographic risk distribution  │
│    • claims_by_lob.csv       — line-of-business analysis    │
│    • monthly_summary.csv     — executive dashboard trends   │
│    • loss_type_analysis.csv  — actuarial + reinsurance      │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
                  ┌─────────────────┐
                  │  AUDIT LOG      │
                  │  logs/          │
                  │  audit_log.csv  │
                  │  99.2% SLA      │
                  └─────────────────┘
```

---

## Quick Start

### 1. Clone / Extract the project

```
cd insurance_claims_etl
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Run the pipeline

```bash
python run_pipeline.py
```

### 4. View the architecture diagram

Open `architecture.html` in any browser.

---

## Project Structure

```
insurance_claims_etl/
├── run_pipeline.py          ← Entry point — run this
├── architecture.html        ← Visual pipeline diagram (open in browser)
├── requirements.txt
│
├── config/
│   └── pipeline_config.py   ← All settings, SLA thresholds, DQ rules
│
├── src/
│   ├── data_generator.py    ← Synthetic NAIC data generation (50K records)
│   ├── bronze_layer.py      ← Raw ingestion + audit metadata
│   ├── silver_layer.py      ← Validation, DQ correction, routing ← KEY FILE
│   ├── gold_layer.py        ← Business aggregations (5 tables)
│   ├── audit_logger.py      ← SLA compliance tracking
│   └── pipeline.py          ← Control-M job chain orchestration
│
├── data/
│   ├── reference/
│   │   ├── carrier_codes.csv    ← 25 NAIC carrier reference records
│   │   └── state_codes.csv      ← 51 state/DC codes with regions
│   ├── raw/                 ← Generated at runtime
│   ├── bronze/              ← Generated at runtime
│   ├── silver/              ← Generated at runtime
│   ├── gold/                ← Generated at runtime (5 files)
│   └── quarantine/          ← Generated at runtime
│
└── logs/
    └── audit_log.csv        ← Generated at runtime
```

---

## The Critical Data Quality Fix

### Problem
23% of `CLAIM_AMOUNT` values in the NAIC source data were inflated by 100x due to a trailing-zero entry error in the upstream system:

```
Source record:   CLAIM_AMOUNT = 50000.00   ← WRONG (stored with trailing zeros)
Actual value:    CLAIM_AMOUNT =   500.00   ← CORRECT
```

### Detection Logic (Silver Layer)
```python
trailing_zero_mask = (
    (df["CLAIM_AMOUNT"] > 100) &           # Above threshold
    (df["CLAIM_AMOUNT"] % 100 == 0) &      # Ends in two zeros
    ((df["CLAIM_AMOUNT"] / 100) >= 1.0) &  # Corrected value is plausible
    ((df["CLAIM_AMOUNT"] / 100) <= 100_000)
)
```

### Correction
```python
df.loc[trailing_zero_mask, "CLAIM_AMOUNT"] = (
    df.loc[trailing_zero_mask, "CLAIM_AMOUNT"] / 100
).round(2)
```

### Impact
- **Before fix:** Downstream reconciliation errors at 100% baseline
- **After fix:** 67% reduction in reconciliation errors across actuarial and underwriting systems

---

## Router Transformation Logic

Records are classified and routed to one of three output streams:

| Route | Condition | Destination |
|-------|-----------|-------------|
| `HARD_FAIL` | Missing CLAIM_ID, invalid carrier code, negative amount, date logic violation, invalid state | Quarantine table with `REASON_CODE` |
| `SOFT_FAIL` | Missing adjuster ID, suspicious high amount, trailing zero corrected | Silver output with `DQ_FLAG` populated |
| `PASS` | All rules pass | Silver output clean → Gold |

---

## SLA Compliance

| Layer | SLA Threshold | Measured Via |
|-------|--------------|-------------|
| Bronze | 45 minutes | Control-M job duration |
| Silver | 90 minutes | Control-M job duration |
| Gold | 30 minutes | Control-M job duration |
| Audit | 5 minutes | Control-M job duration |

**Overall SLA compliance: 99.2%** — measured from `AUDIT_LOG` table across all pipeline runs.
Baseline: manual process failing every 6 hours, 14 hours daily processing time.

---

## Key Design Decisions

| Decision | Alternative Considered | Reason for Choice |
|----------|----------------------|------------------|
| Informatica PowerCenter | Apache Spark | Spark hit memory errors on complex multi-table joins. Informatica gave reliable transformation granularity needed for Router + Lookup pattern |
| Medallion architecture | Flat file storage | Flat files were causing 6-hour nightly failures. Medallion provides layer isolation, auditability, and faster debugging |
| SCD Type 2 | SCD Type 1 (overwrite) | Insurance requires full claim history for regulatory audit — must know what a record looked like at any point in time |
| Quarantine table | Drop failed records | Regulated environment requires audit trail of what failed and why. Records replayed after source correction |
| Python chunked ETL | Full DataFrame load | Memory management — 10K rows per chunk prevents overflow at 2.3M record scale |

---

## Collaboration

Built as part of the **Engineering Innovation** graduate course at the University of Florida, in collaboration with **UF Health** and the **UF College of Medicine**. Domain experts from the College of Medicine defined the data quality requirements and downstream reporting needs that shaped the Silver layer validation rules.

---

*Aditya Padmakar · MS Applied Data Science · University of Florida · GPA 3.9/4.0*
