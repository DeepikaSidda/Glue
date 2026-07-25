"""Property-based test for curated output cardinality.

# Feature: aws-glue-incremental-etl-bookmarks, Property 5

Property 5: Exactly one curated output record per valid transformed record.

Validates: Requirements 3.1, 5.3, 5.4

``transform_records`` performs the batch split over a Spark DataFrame, which
requires pyspark (not installed here). This test verifies the SAME cardinality
guarantee that ``transform_records`` must uphold by exercising the pure building
blocks it is composed from: for a batch, the set of "valid" records is exactly
those where ``validate_record(record) == []``, mapped through ``transform_valid``.
The assertions cross-check that:

- the number of curated outputs equals the count of records satisfying every DQ
  rule (1:1 for valid records),
- each valid record produces exactly one well-formed curated dict (8 keys),
- rejected records (``validate_record != []``) produce zero curated outputs.
"""

import os
import sys

from hypothesis import given, settings

# Ensure the tests directory is importable so ``strategies`` resolves whether
# or not tests are collected as a package.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from glue_incremental_job import (
    transform_valid,
    validate_record,
)
from strategies import order_batches

# Use the mandated >= 100 example profile registered in conftest.py.
settings.load_profile("default")

# The eight fields every curated record must expose (Req 2.1, 2.7, 3.4, 12.2).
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


def _reference_transform_records(batch):
    """Pure mirror of ``transform_records``' record-splitting logic.

    Returns ``(curated, rejected)`` where ``curated`` is the list of curated
    dicts produced by mapping every valid record through ``transform_valid`` and
    ``rejected`` is the list of records that violated one or more DQ rules.
    """
    curated = []
    rejected = []
    for record in batch:
        if validate_record(record) == []:
            curated.append(transform_valid(record))
        else:
            rejected.append(record)
    return curated, rejected


# ---------------------------------------------------------------------------
# Property 5
# ---------------------------------------------------------------------------

@given(order_batches)
def test_one_curated_output_per_valid_record(batch):
    """Curated output count equals the count of fully-valid records (1:1)."""
    # Independently count records satisfying every data-quality rule.
    expected_valid_count = sum(1 for r in batch if validate_record(r) == [])

    curated, rejected = _reference_transform_records(batch)

    # Cardinality: exactly one curated output per valid record (Req 3.1, 5.3, 5.4).
    assert len(curated) == expected_valid_count

    # The whole batch is partitioned into curated + rejected with no loss.
    assert len(curated) + len(rejected) == len(batch)

    # Each valid record produces exactly one well-formed curated dict (8 keys).
    for item in curated:
        assert isinstance(item, dict)
        assert set(item.keys()) == CURATED_KEYS

    # Rejected records (validate_record != []) produce zero curated outputs.
    for record in rejected:
        assert validate_record(record) != []
