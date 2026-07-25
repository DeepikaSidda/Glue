"""End-to-end test of the local bookmark-simulation harness.

Runs the real three-run incremental sequence (baseline -> zero-record re-run ->
incremental) via ``scripts/local_incremental_run.py`` against the fixture
batches, using a temporary work directory, and asserts the captured
processed-record counts (3, 0, 3) and the latest-state reconciliation
(O-1002 -> SHIPPED). This keeps the validation evidence in
``docs/validation.md`` backed by an executable regression test.

Requires pandas + pyarrow (already used by the harness to write Parquet).
"""

import importlib.util
import os
import sys

import pytest

pytest.importorskip("pandas")
pytest.importorskip("pyarrow")

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_HARNESS_PATH = os.path.join(_PROJECT_ROOT, "scripts", "local_incremental_run.py")


def _load_harness(work_dir):
    """Import the harness module fresh and point its work dir at a temp path."""
    spec = importlib.util.spec_from_file_location("local_incremental_run", _HARNESS_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    # Redirect all artifacts into the pytest tmp dir so nothing leaks.
    mod.WORK_DIR = str(work_dir)
    mod.CURATED_DIR = os.path.join(str(work_dir), "curated", "orders")
    mod.BOOKMARK_FILE = os.path.join(str(work_dir), "bookmark_state.json")
    os.makedirs(mod.CURATED_DIR, exist_ok=True)
    return mod


def test_three_run_incremental_sequence(tmp_path):
    h = _load_harness(tmp_path)

    r1 = h.run_job("orders_incremental", ["orders_batch_1.json"], "Run 1")
    r2 = h.run_job("orders_incremental", ["orders_batch_1.json"], "Run 2")
    r3 = h.run_job(
        "orders_incremental",
        ["orders_batch_1.json", "orders_batch_2.json"],
        "Run 3",
    )

    # Captured processed-record counts (Req 5, 6, 7 / validation deliverable).
    assert r1["processed"] == 3          # baseline reads all of batch 1
    assert r2["processed"] == 0          # nothing new -> zero, no reprocessing
    assert r3["processed"] == 3          # only batch 2 read (incremental)

    # No rejects for the DQ-valid fixtures.
    assert r1["rejects"]["total"] == 0
    assert r3["rejects"]["total"] == 0

    # Read-time reconciliation: 6 curated rows collapse to 5 current orders,
    # and O-1002 resolves to the later SHIPPED record (Req 8).
    curated = h._read_all_curated()
    assert len(curated) == 6
    latest = {r["order_id"]: r for r in h.dedup_view(curated.to_dict("records"))}
    assert len(latest) == 5
    assert latest["O-1002"]["status"] == "SHIPPED"


def test_zero_record_run_leaves_curated_unchanged(tmp_path):
    h = _load_harness(tmp_path)

    h.run_job("orders_incremental", ["orders_batch_1.json"], "Run 1")
    before = len(h._read_all_curated())

    # Re-run with no new files: must add nothing.
    r2 = h.run_job("orders_incremental", ["orders_batch_1.json"], "Run 2")
    after = len(h._read_all_curated())

    assert r2["processed"] == 0
    assert before == after == 3
