"""Property-based tests for valid-record preservation into the curated schema.

# Feature: aws-glue-incremental-etl-bookmarks, Property 1

Property 1: Valid records are preserved into the curated schema.

Validates: Requirements 2.1, 2.3, 2.5, 2.7, 11.5

For any fully valid Order_Record, ``transform_valid`` must:
- pass ``order_id`` / ``customer_id`` / ``status`` / ``region`` through unchanged,
- parse ``order_ts`` into the datetime instant produced by ``_parse_ts``,
- cast ``amount`` to a double via ``float(...)``,
- derive ``partition_region`` (the region itself, or the default partition for a
  present-but-empty region),
- stamp ``ingest_run_id`` with the run identifier,
- and alter no other field, producing exactly the eight curated keys.
"""

import os
import sys

from hypothesis import given, settings

# Ensure the tests directory is importable so ``strategies`` resolves whether
# or not tests are collected as a package.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from glue_incremental_job import (
    DEFAULT_PARTITION,
    RUN_ID,
    _parse_ts,
    transform_valid,
)
from strategies import valid_orders

# Use the mandated >= 100 example profile registered in conftest.py.
settings.load_profile("default")

# The complete set of curated keys the transform must emit (Req 2.1, 2.7).
CURATED_KEYS = {
    "order_id",
    "customer_id",
    "order_ts",
    "amount",
    "status",
    "region",
    "partition_region",
    "ingest_run_id",
}


# ---------------------------------------------------------------------------
# Property 1
# ---------------------------------------------------------------------------

@given(valid_orders())
def test_valid_records_preserved_into_curated_schema(record):
    """Valid records map to the curated schema with only the two defined casts."""
    out = transform_valid(record)

    # Curated dict has exactly the eight expected keys, nothing more or less.
    assert set(out.keys()) == CURATED_KEYS

    # Pass-through fields are unchanged (Req 2.1, 2.7).
    assert out["order_id"] == record["order_id"]
    assert out["customer_id"] == record["customer_id"]
    assert out["status"] == record["status"]
    assert out["region"] == record["region"]

    # order_ts is the parsed instant (Req 2.3); a real datetime, not the raw str.
    assert out["order_ts"] == _parse_ts(record["order_ts"])
    assert out["order_ts"] is not None

    # amount is the double cast of the input (Req 2.5).
    assert out["amount"] == float(record["amount"])

    # partition_region derives from region: region itself unless empty (Req 3.4).
    expected_partition = (
        record["region"] if record["region"] != "" else DEFAULT_PARTITION
    )
    assert out["partition_region"] == expected_partition

    # ingest_run_id is stamped with the run identifier (Req 12.2).
    assert out["ingest_run_id"] == RUN_ID
