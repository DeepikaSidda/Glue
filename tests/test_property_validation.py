"""Property-based tests for reject-based data-quality validation.

# Feature: aws-glue-incremental-etl-bookmarks, Property 2

Property 2: Records violating any data-quality rule are rejected and reported
while valid records are retained.

Validates: Requirements 2.2, 2.4, 2.6, 5.7, 11.1, 11.2, 11.3, 11.4

The oracle here is computed INDEPENDENTLY from the raw record fields (it does
not call ``validate_record`` to derive the expected result). It re-implements
each data-quality rule directly from the requirements so the test cross-checks
the production implementation against a separate reference.
"""

import os
import sys
from datetime import datetime

from hypothesis import given, settings

# Ensure the tests directory is importable so ``strategies`` resolves whether
# or not tests are collected as a package.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from glue_incremental_job import (
    ALL_FIELDS,
    AMOUNT_MAX,
    AMOUNT_MIN,
    KEY_FIELDS,
    VALID_STATUS,
    validate_record,
)
from strategies import order_batches

# Use the mandated >= 100 example profile registered in conftest.py.
settings.load_profile("default")


# ---------------------------------------------------------------------------
# Independent oracle (re-derived from the raw fields, NOT from validate_record)
# ---------------------------------------------------------------------------

def _oracle_is_valid_ts(value):
    """Independently decide whether ``value`` is a valid ISO 8601 UTC instant.

    Valid iff it is a string of the exact form ``YYYY-MM-DDThh:mm:ssZ`` that
    parses to a real datetime (Req 2.4, 11.3).
    """
    if not isinstance(value, str):
        return False
    stripped = value.strip()
    if stripped == "":
        return False
    try:
        datetime.strptime(stripped, "%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError):
        return False
    return True


def _oracle_amount_ok(value):
    """Independently decide whether ``value`` is a valid in-range amount.

    Booleans and non-castable values are invalid; a castable numeric value is
    valid iff it lies within the inclusive bounds (Req 2.6).
    """
    if value is None or isinstance(value, bool):
        return False
    try:
        as_float = float(value)
    except (ValueError, TypeError):
        return False
    return AMOUNT_MIN <= as_float <= AMOUNT_MAX


def expected_violations(record):
    """Compute the expected set of violated rule ids directly from the record.

    Mirrors the requirement rules independently of ``validate_record``:
    - ``missing_field:<f>`` for each of the six fields absent or None (Req 2.2)
    - ``blank_key:<f>`` for a present key field blank after trim (Req 11.1)
    - ``bad_timestamp`` when order_ts is not valid ISO 8601 UTC (Req 2.4, 11.3)
    - ``bad_amount`` when amount is non-castable / bool / out of range (Req 2.6)
    - ``bad_status`` when status is not exactly in the enum (Req 11.2)
    """
    rules = set()

    for field in ALL_FIELDS:
        if field not in record or record[field] is None:
            rules.add("missing_field:{}".format(field))

    for field in KEY_FIELDS:
        value = record.get(field)
        if value is not None and str(value).strip() == "":
            rules.add("blank_key:{}".format(field))

    if not _oracle_is_valid_ts(record.get("order_ts")):
        rules.add("bad_timestamp")

    if not _oracle_amount_ok(record.get("amount")):
        rules.add("bad_amount")

    if record.get("status") not in VALID_STATUS:
        rules.add("bad_status")

    return rules


# ---------------------------------------------------------------------------
# Property 2
# ---------------------------------------------------------------------------

@given(order_batches)
def test_reject_based_validation_matches_independent_oracle(batch):
    """Every violated rule is reported, valid records return [], nothing raises."""
    for record in batch:
        expected = expected_violations(record)

        # validate_record must never raise, even on malformed input (Req 5.7).
        try:
            actual = validate_record(record)
        except Exception as exc:  # pragma: no cover - failure surfaces the input
            raise AssertionError(
                "validate_record raised {!r} on record {!r}".format(exc, record)
            )

        actual_set = set(actual)

        # De-dupe applies, so compare as sets: exactly the violated rule ids.
        assert actual_set == expected, (
            "rule mismatch for {!r}: expected {} got {}".format(
                record, sorted(expected), sorted(actual_set))
        )

        # Every rule the record violates is present (subset check reinforces
        # the equality above and documents the "all rules reported" guarantee).
        assert expected <= actual_set

        # A record satisfying every rule yields the empty list (Req 11.5).
        if not expected:
            assert actual == []
