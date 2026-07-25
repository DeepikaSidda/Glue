"""Property-based test for reconciliation (latest-state) selection.

# Feature: aws-glue-incremental-etl-bookmarks, Property 6

Property 6: Reconciliation selects one deterministic current record per order_id.

Validates: Requirements 8.2, 8.3, 8.4

``dedup_view`` collapses a multiset of records to exactly one survivor per
distinct ``order_id`` using the documented rules:

1. maximum ``order_ts`` for that ``order_id`` wins (Req 8.2),
2. ties on identical ``order_ts`` are broken by the highest
   lexicographically-sorted ``status`` (Req 8.3),
3. a full duplicate (``order_id`` + ``order_ts`` + ``status`` identical) keeps
   exactly one record (Req 8.3),

so the result contains exactly one record per ``order_id`` (Req 8.4) and is
stable across repeated evaluation.

This test builds an INDEPENDENT oracle that groups by ``order_id`` and selects
the record whose ``(parsed_order_ts, status)`` key is maximal, then compares the
oracle's expected survivor to ``dedup_view``'s output on the identifying fields
(``order_id``, ``order_ts``, ``status``). ``strategies.duplicate_order_batches``
produces valid ISO 8601 string ``order_ts`` values, so the oracle parses them
with the module's own ``_parse_ts`` to mirror the module's comparison.
"""

import os
import sys

from hypothesis import given, settings

# Ensure the tests directory is importable so ``strategies`` resolves whether
# or not tests are collected as a package.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from glue_incremental_job import (
    _parse_ts,
    dedup_view,
)
from strategies import duplicate_order_batches

# Use the mandated >= 100 example profile registered in conftest.py.
settings.load_profile("default")


def _identity(record):
    """The identifying triple used to compare survivors to the oracle."""
    return (record["order_id"], record["order_ts"], record["status"])


def _oracle_survivors(batch):
    """Independently compute the expected survivor per ``order_id``.

    Groups records by ``order_id`` and picks the record with the maximum
    ``(parsed_order_ts, status)`` key, mirroring the module's comparison:
    latest ``order_ts`` wins, ties broken by highest lexicographic ``status``.
    Returns a dict ``{order_id: identity_triple}``.
    """
    best = {}
    best_key = {}
    for record in batch:
        oid = record["order_id"]
        key = (_parse_ts(record["order_ts"]), record["status"])
        if oid not in best_key or key > best_key[oid]:
            best_key[oid] = key
            best[oid] = _identity(record)
    return best


# ---------------------------------------------------------------------------
# Property 6
# ---------------------------------------------------------------------------

@given(duplicate_order_batches())
def test_reconciliation_selects_one_deterministic_current_record(batch):
    """dedup_view yields one deterministic survivor per order_id (Req 8.2-8.4)."""
    result = dedup_view(batch)

    distinct_order_ids = {r["order_id"] for r in batch}

    # Exactly one survivor per distinct order_id (Req 8.4): the survivor count
    # equals the number of distinct order_ids, and each order_id appears once.
    result_order_ids = [r["order_id"] for r in result]
    assert len(result) == len(distinct_order_ids)
    assert set(result_order_ids) == distinct_order_ids
    assert len(result_order_ids) == len(set(result_order_ids))

    # Each survivor matches the independently-computed oracle on the identifying
    # fields: max order_ts wins (Req 8.2), ties broken by highest lexicographic
    # status (Req 8.3), and a full duplicate collapses to one record (Req 8.3).
    expected = _oracle_survivors(batch)
    for record in result:
        assert _identity(record) == expected[record["order_id"]]

    # Determinism (Req 8.4): re-evaluating on the same input yields an identical
    # result, both in order and content.
    result_again = dedup_view(batch)
    assert [_identity(r) for r in result_again] == [_identity(r) for r in result]
