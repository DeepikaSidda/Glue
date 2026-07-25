"""Unit tests for ``emit_run_metrics`` (Req 12.1, 12.2, 12.3).

These exercise the pure, side-effect-light monitoring emitter without requiring
awsglue/pyspark/boto3. They confirm the returned structured metric dict for both
the success and failure paths, the zero-processed success case, and that the
emitter never raises.
"""

import re

import glue_incremental_job as job

_ISO8601_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def test_success_records_processed_count_and_completion_ts():
    """Success records processed count + run id + completion timestamp (Req 12.1, 12.2)."""
    rejects = {"total": 2, "by_rule": {"bad_amount": 2}}
    metric = job.emit_run_metrics(
        processed=5, rejects=rejects, outcome="SUCCESS", run_id="run-123")

    assert metric["run_id"] == "run-123"
    assert metric["outcome"] == "SUCCESS"
    assert metric["processed"] == 5
    assert metric["rejects"] == rejects
    assert _ISO8601_UTC.match(metric["completion_ts"])
    # No error key on the success path.
    assert "error" not in metric


def test_success_with_zero_processed_is_recorded():
    """A zero-record successful run still records processed == 0 (Req 12.1)."""
    metric = job.emit_run_metrics(
        processed=0, rejects={"total": 0, "by_rule": {}},
        outcome="SUCCESS", run_id="run-zero")

    assert metric["outcome"] == "SUCCESS"
    assert metric["processed"] == 0
    assert metric["run_id"] == "run-zero"
    assert _ISO8601_UTC.match(metric["completion_ts"])


def test_failure_emits_run_id_and_cause():
    """Failure emits the run id and the failure cause (Req 12.3)."""
    metric = job.emit_run_metrics(
        processed=0, rejects={}, outcome="FAILURE",
        run_id="run-fail", error="write failed: boom")

    assert metric["run_id"] == "run-fail"
    assert metric["outcome"] == "FAILURE"
    assert metric["error"] == "write failed: boom"
    assert _ISO8601_UTC.match(metric["completion_ts"])


def test_returns_dict_and_never_raises_on_bad_input():
    """The emitter must never raise, even with awkward inputs (Req 12.3)."""
    # Unusual/edge inputs should not blow up monitoring.
    metric = job.emit_run_metrics(
        processed=None, rejects=None, outcome="FAILURE", run_id=None, error=None)
    assert isinstance(metric, dict)
    assert metric["outcome"] == "FAILURE"
    assert "error" in metric


def test_success_logs_at_info(caplog):
    """Success path logs the structured metric at INFO."""
    with caplog.at_level("INFO", logger=job.logger.name):
        job.emit_run_metrics(
            processed=3, rejects={"total": 0, "by_rule": {}},
            outcome="SUCCESS", run_id="run-log")
    assert any("run_metrics" in rec.message for rec in caplog.records)


def test_failure_logs_at_error(caplog):
    """Failure path logs the structured metric at ERROR."""
    with caplog.at_level("ERROR", logger=job.logger.name):
        job.emit_run_metrics(
            processed=0, rejects={}, outcome="FAILURE",
            run_id="run-log-fail", error="kaboom")
    assert any(rec.levelname == "ERROR" for rec in caplog.records)
