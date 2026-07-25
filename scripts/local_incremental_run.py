"""Local integration harness that simulates AWS Glue job-bookmark incrementality.

This driver exercises the REAL pure logic layer from
``starter/glue_incremental_job.py`` (``validate_record``, ``transform_valid``,
``dedup_view``) against the real fixture batches under ``starter/data/`` and
writes partitioned Parquet curated output locally with pandas/pyarrow.

It is NOT AWS Glue. It stands in for the Glue runtime so the three-run
incremental validation (baseline -> zero-record re-run -> incremental) can be
executed end-to-end and real processed-record counts captured, without an AWS
account or a Spark cluster. The one Glue behaviour it emulates is the
**file-level job bookmark**: a small JSON state file records which source files
have been consumed by a prior successful run, and it is advanced only after a
successful curated write (commit-only-on-success). Everything else — the
validation rules, the curated schema/type conversions, the partition
derivation, and the latest-state reconciliation — is the production code.

Usage:
    python scripts/local_incremental_run.py            # run the full 3-run demo
    python scripts/local_incremental_run.py --clean     # reset work dir first

The demo prints a per-run summary and the reconciled latest-state view, and
leaves its artifacts under ``.local_run/`` (curated Parquet + bookmark state).
"""

import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timezone

import pandas as pd

# Make the production module importable (it lives in starter/).
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_STARTER_DIR = os.path.join(_PROJECT_ROOT, "starter")
for _p in (_PROJECT_ROOT, _STARTER_DIR):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from glue_incremental_job import (  # noqa: E402  (import after sys.path setup)
    CURATED_FIELD_ORDER,
    PARTITION_KEY,
    dedup_view,
    emit_run_metrics,
    transform_valid,
    validate_record,
)

DATA_DIR = os.path.join(_STARTER_DIR, "data")
WORK_DIR = os.path.join(_PROJECT_ROOT, ".local_run")
CURATED_DIR = os.path.join(WORK_DIR, "curated", "orders")
BOOKMARK_FILE = os.path.join(WORK_DIR, "bookmark_state.json")


# ---------------------------------------------------------------------------
# Bookmark state (emulates the Glue file-level job bookmark)
# ---------------------------------------------------------------------------

def _load_bookmark():
    """Return the set of source file names consumed by prior successful runs."""
    if not os.path.exists(BOOKMARK_FILE):
        return set()
    with open(BOOKMARK_FILE, "r", encoding="utf-8") as fh:
        return set(json.load(fh).get("consumed_files", []))


def _save_bookmark(consumed):
    """Persist the advanced bookmark state (called only on a successful run)."""
    os.makedirs(WORK_DIR, exist_ok=True)
    with open(BOOKMARK_FILE, "w", encoding="utf-8") as fh:
        json.dump({"consumed_files": sorted(consumed)}, fh, indent=2)


# ---------------------------------------------------------------------------
# Read / transform / write
# ---------------------------------------------------------------------------

def _read_incremental(available_files, consumed):
    """Return (new_file_names, records) for files not yet in the bookmark.

    Mirrors ``read_incremental``: only newly-arrived JSON-lines files are read.
    """
    new_files = [f for f in sorted(available_files) if f not in consumed]
    records = []
    for name in new_files:
        path = os.path.join(DATA_DIR, name)
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    return new_files, records


def _transform_records(records):
    """Split records into curated rows + a rejects summary (mirrors production).

    Uses the real ``validate_record`` / ``transform_valid`` so the behaviour is
    identical to the Glue job's RDD map path.
    """
    curated, by_rule, total_rejected = [], {}, 0
    for rec in records:
        violations = validate_record(rec)
        if not violations:
            curated.append(transform_valid(rec))
        else:
            total_rejected += 1
            for rule in violations:
                by_rule[rule] = by_rule.get(rule, 0) + 1
    return curated, {"total": total_rejected, "by_rule": by_rule}


def _write_curated(curated_rows):
    """Append curated rows as Parquet partitioned by partition_region.

    Returns the number of records written. A no-op returning 0 on empty input
    (mirrors ``write_curated`` / Property 8).
    """
    if not curated_rows:
        return 0
    df = pd.DataFrame(curated_rows, columns=list(CURATED_FIELD_ORDER))
    # order_ts is a datetime; pandas/pyarrow persist it as a Parquet timestamp.
    df.to_parquet(
        CURATED_DIR,
        engine="pyarrow",
        partition_cols=[PARTITION_KEY],
        index=False,
        existing_data_behavior="delete_matching" if False else "overwrite_or_ignore",
    )
    return len(curated_rows)


def _read_all_curated():
    """Read the full curated dataset back (all runs) for reconciliation."""
    if not os.path.isdir(CURATED_DIR):
        return pd.DataFrame(columns=list(CURATED_FIELD_ORDER))
    return pd.read_parquet(CURATED_DIR, engine="pyarrow")


# ---------------------------------------------------------------------------
# One simulated job run (commit-only-on-success)
# ---------------------------------------------------------------------------

def run_job(job_name, available_files, label):
    """Execute one bookmark-tracked run; return a result dict with the count."""
    consumed = _load_bookmark()
    run_id = "{}:{}".format(
        job_name, datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ"))
    try:
        new_files, records = _read_incremental(available_files, consumed)
        curated, rejects = _transform_records(records)
        written = _write_curated(curated)
        # Commit: advance the bookmark only after a successful write.
        consumed.update(new_files)
        _save_bookmark(consumed)
        metric = emit_run_metrics(processed=written, rejects=rejects,
                                  outcome="SUCCESS", run_id=run_id)
    except Exception as exc:  # pragma: no cover - defensive; no commit on failure
        emit_run_metrics(processed=0, rejects={}, outcome="FAILURE",
                         run_id=run_id, error=str(exc))
        raise

    return {
        "label": label,
        "new_files": new_files,
        "processed": written,
        "rejects": rejects,
        "completion_ts": metric["completion_ts"],
    }


def _print_run(result):
    print("\n=== {} ===".format(result["label"]))
    print("  new files read : {}".format(result["new_files"] or "(none)"))
    print("  records processed: {}".format(result["processed"]))
    print("  rejects          : {}".format(result["rejects"]))
    print("  completion_ts    : {}".format(result["completion_ts"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clean", action="store_true",
                        help="reset the local work dir before running")
    args = parser.parse_args()

    if args.clean and os.path.isdir(WORK_DIR):
        shutil.rmtree(WORK_DIR)
    os.makedirs(CURATED_DIR, exist_ok=True)

    job_name = "orders_incremental"

    print("Local Glue-bookmark simulation — three-run incremental validation")
    print("Fixtures: {}".format(DATA_DIR))
    print("Curated : {}".format(CURATED_DIR))

    # Run 1 (baseline): only batch_1 present, no prior bookmark.
    r1 = run_job(job_name, ["orders_batch_1.json"], "Run 1 - Baseline")
    _print_run(r1)

    # Run 2 (zero-record re-run): no new files since Run 1.
    r2 = run_job(job_name, ["orders_batch_1.json"], "Run 2 - Zero-record re-run")
    _print_run(r2)

    # Run 3 (incremental): batch_2 arrives (incl. updated O-1002 -> SHIPPED).
    r3 = run_job(job_name, ["orders_batch_1.json", "orders_batch_2.json"],
                 "Run 3 - Incremental")
    _print_run(r3)

    # Read-time reconciliation: one current record per order_id.
    curated = _read_all_curated()
    latest = dedup_view(curated.to_dict("records"))
    latest_sorted = sorted(latest, key=lambda r: r["order_id"])

    print("\n=== Latest-state view (dedup_view) ===")
    print("  curated rows (all runs): {}".format(len(curated)))
    print("  distinct current orders : {}".format(len(latest_sorted)))
    for rec in latest_sorted:
        print("    {} -> {} @ {}".format(
            rec["order_id"], rec["status"], rec["order_ts"]))

    o1002 = next((r for r in latest_sorted if r["order_id"] == "O-1002"), None)
    print("\nAssertions:")
    print("  Run1 processed == 3 : {}".format(r1["processed"] == 3))
    print("  Run2 processed == 0 : {}".format(r2["processed"] == 0))
    print("  Run3 processed == 3 : {}".format(r3["processed"] == 3))
    print("  O-1002 current == SHIPPED : {}".format(
        o1002 is not None and o1002["status"] == "SHIPPED"))

    ok = (r1["processed"] == 3 and r2["processed"] == 0 and r3["processed"] == 3
          and o1002 is not None and o1002["status"] == "SHIPPED")
    print("\nRESULT: {}".format("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
