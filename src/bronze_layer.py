"""
bronze_layer.py
---------------
BRONZE LAYER — Raw Ingestion
Mirrors the Informatica PowerCenter Source Qualifier + Expression Transformation.

Responsibilities:
  - Read raw NAIC source file exactly as received (no business transformations)
  - Append audit metadata to every record (load timestamp, source file, batch ID,
    record hash, pipeline version)
  - Write to bronze/ directory as the immutable raw audit trail
  - Log rejected records (e.g. completely unparseable rows) to bronze rejects

In production this connects to Snowflake RAW_DB via Informatica ODBC connector.
For demo, reads CSV and writes to bronze/ folder using the same schema.
"""

import os
import hashlib
import pandas as pd
from datetime import datetime

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.pipeline_config import (
    BRONZE_DIR, PIPELINE_VERSION, CHUNK_SIZE
)


def _compute_record_hash(row: pd.Series) -> str:
    """
    MD5 hash of core identifying fields.
    Used for deduplication in the Silver layer — mirrors Informatica's
    hash function on the source qualifier output.
    """
    key_fields = "|".join([
        str(row.get("CLAIM_ID", "")),
        str(row.get("CARRIER_NAIC_CODE", "")),
        str(row.get("POLICY_NUMBER", "")),
        str(row.get("CLAIM_AMOUNT", "")),
        str(row.get("INCIDENT_DATE", "")),
    ])
    return hashlib.md5(key_fields.encode()).hexdigest().upper()


def run_bronze(raw_file_path: str, batch_id: str) -> tuple:
    """
    Execute the Bronze ingestion layer.

    Reads the raw NAIC source file, appends audit metadata to every record,
    and writes to the bronze/ directory. No data transformations are applied —
    the Bronze layer must preserve source data exactly as received.

    Parameters
    ----------
    raw_file_path : str
        Full path to the raw NAIC claims CSV file.
    batch_id : str
        Unique batch identifier for this pipeline run.

    Returns
    -------
    tuple : (bronze_file_path: str, records_in: int, records_out: int)
    """
    start_time     = datetime.now()
    load_timestamp = start_time.strftime("%Y-%m-%d %H:%M:%S")
    source_file    = os.path.basename(raw_file_path)
    os.makedirs(BRONZE_DIR, exist_ok=True)

    # ── Derive output path ────────────────────────────────────────────────────
    date_str          = batch_id.split("_")[-1] if "_" in batch_id else batch_id
    bronze_file_path  = os.path.join(BRONZE_DIR, f"bronze_claims_{date_str}.csv")

    records_in  = 0
    records_out = 0
    all_chunks  = []

    # ── Process in chunks — mirrors Informatica's row-by-row pipeline ────────
    for chunk_num, chunk in enumerate(pd.read_csv(raw_file_path, chunksize=CHUNK_SIZE, dtype=str)):

        records_in += len(chunk)

        # ── Informatica Expression Transformation: append audit metadata ──────
        chunk["LOAD_TIMESTAMP"]   = load_timestamp
        chunk["SOURCE_FILE"]      = source_file
        chunk["BATCH_ID"]         = batch_id
        chunk["PIPELINE_VERSION"] = PIPELINE_VERSION
        chunk["LAYER"]            = "BRONZE"
        chunk["RECORD_HASH"]      = chunk.apply(_compute_record_hash, axis=1)
        chunk["SEQ_NUM"]          = range(records_in - len(chunk) + 1, records_in + 1)

        records_out += len(chunk)
        all_chunks.append(chunk)

    # ── Write Bronze output ───────────────────────────────────────────────────
    bronze_df = pd.concat(all_chunks, ignore_index=True)
    bronze_df.to_csv(bronze_file_path, index=False)

    end_time = datetime.now()
    duration = (end_time - start_time).total_seconds()

    print(f"  ✓ Bronze complete: {records_in:,} records in → {records_out:,} records written")
    print(f"  ✓ Output: {bronze_file_path}")
    print(f"  ✓ Duration: {duration:.2f}s")

    return bronze_file_path, records_in, records_out, start_time, end_time
