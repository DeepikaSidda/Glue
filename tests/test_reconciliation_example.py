"""Reconciliation example test for ``dedup_view`` (Task 6.3).

Concrete, non-property example demonstrating the latest-state reconciliation
rule (Req 8.5): when the same ``order_id`` appears more than once, the record
with the later ``order_ts`` is the surviving current state. Here O-1002 is first
``PLACED`` at an earlier instant and later ``SHIPPED``; the reconciled view must
retain exactly one survivor for O-1002 whose ``status == "SHIPPED"``.

The project root / ``starter`` directory is placed on ``sys.path`` by
``tests/conftest.py`` so ``glue_incremental_job`` imports without a Spark env.
"""

from glue_incremental_job import dedup_view


def test_later_order_ts_reconciles_to_shipped():
    """O-1002 PLACED (earlier) then SHIPPED (later) reconciles to SHIPPED (Req 8.5)."""
    records = [
        {
            "order_id": "O-1002",
            "customer_id": "C1",
            "order_ts": "2026-01-10T10:35:00Z",
            "amount": 100.0,
            "status": "PLACED",
            "region": "south",
        },
        {
            "order_id": "O-1002",
            "customer_id": "C1",
            "order_ts": "2026-01-10T12:50:00Z",
            "amount": 100.0,
            "status": "SHIPPED",
            "region": "south",
        },
    ]

    result = dedup_view(records)

    survivors = [r for r in result if r["order_id"] == "O-1002"]
    assert len(survivors) == 1, "expected exactly one survivor for O-1002"
    assert survivors[0]["status"] == "SHIPPED", "later order_ts (SHIPPED) must win"
    # The surviving record is the later one verbatim.
    assert survivors[0]["order_ts"] == "2026-01-10T12:50:00Z"


def test_one_record_per_order_id_across_multiple_orders():
    """With several order_ids intermixed, each collapses to a single survivor (Req 8.5)."""
    records = [
        {
            "order_id": "O-1002",
            "customer_id": "C1",
            "order_ts": "2026-01-10T10:35:00Z",
            "amount": 100.0,
            "status": "PLACED",
            "region": "south",
        },
        {
            "order_id": "O-2001",
            "customer_id": "C2",
            "order_ts": "2026-01-11T09:00:00Z",
            "amount": 50.0,
            "status": "PLACED",
            "region": "north",
        },
        {
            "order_id": "O-1002",
            "customer_id": "C1",
            "order_ts": "2026-01-10T12:50:00Z",
            "amount": 100.0,
            "status": "SHIPPED",
            "region": "south",
        },
        {
            "order_id": "O-2001",
            "customer_id": "C2",
            "order_ts": "2026-01-11T15:30:00Z",
            "amount": 50.0,
            "status": "CANCELLED",
            "region": "north",
        },
    ]

    result = dedup_view(records)

    # Exactly one survivor per distinct order_id.
    order_ids = [r["order_id"] for r in result]
    assert sorted(order_ids) == ["O-1002", "O-2001"]
    assert len(order_ids) == len(set(order_ids))

    by_id = {r["order_id"]: r for r in result}
    # Latest order_ts wins for each.
    assert by_id["O-1002"]["status"] == "SHIPPED"
    assert by_id["O-1002"]["order_ts"] == "2026-01-10T12:50:00Z"
    assert by_id["O-2001"]["status"] == "CANCELLED"
    assert by_id["O-2001"]["order_ts"] == "2026-01-11T15:30:00Z"
