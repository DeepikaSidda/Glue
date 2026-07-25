"""Unit tests for the orchestrator's commit-only-on-success control flow.

Task 8.2 — Validates: Requirements 4.1, 4.2, 6.4, 6.5, 7.4

``main()`` performs its heavy ``awsglue``/``pyspark`` imports lazily so that the
module stays importable without a Spark environment. To drive ``main()``
deterministically here we:

* Inject lightweight FAKE modules into ``sys.modules`` for ``awsglue``,
  ``awsglue.context``, ``awsglue.job``, ``pyspark`` and ``pyspark.context`` so
  the lazy ``from awsglue.context import GlueContext`` (etc.) inside ``main()``
  resolve to fakes instead of the (absent) real Spark libraries.
* ``monkeypatch`` the module-level functions ``main()`` calls by name
  (``resolve_and_validate_args``, ``read_incremental``, ``transform_records``,
  ``write_curated``, ``emit_run_metrics`` and ``_empty_raw_df``) so we control
  every branch of the orchestration and observe exactly how commit is reached.

A shared ``Recorder`` captures ``Job.init``/``Job.commit`` invocations and every
``emit_run_metrics`` call, letting the tests assert:

1. Success path (n>0): ``job.commit`` called exactly once; SUCCESS metrics with
   ``processed=n`` (Req 4.1, 7.1/7.2).
2. Zero-record success path: ``job.commit`` STILL called exactly once; SUCCESS
   metrics with ``processed=0`` (Req 6.4).
3. Write failure: ``job.commit`` NOT called; FAILURE metrics carrying the error;
   ``main`` re-raises (Req 4.2, 6.5, 7.4).
4. Transform failure: ``job.commit`` NOT called; FAILURE metrics; re-raised
   (Req 4.2, 6.5, 7.4).

The fake ``sys.modules`` entries are removed after every test (fixture
teardown) so they never leak into the pure-logic property tests.
"""

import os
import sys
import types

import pytest

# Ensure the module under test is importable without a Spark environment.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import glue_incremental_job as gij


# ---------------------------------------------------------------------------
# Shared recorder + fake Spark/Glue runtime objects
# ---------------------------------------------------------------------------

class Recorder:
    """Collects side effects performed by the fake runtime and monkeypatches."""

    def __init__(self):
        self.init_calls = []      # list of (job_name, args)
        self.commit_count = 0     # number of job.commit() invocations
        self.metrics = []         # list of emit_run_metrics kwargs dicts


class FakeSparkContext:
    """Fake ``pyspark.context.SparkContext`` — a no-op constructor."""

    def __init__(self, *args, **kwargs):
        pass


class FakeSparkSession:
    """Fake Spark session exposed as ``GlueContext.spark_session``.

    Only needs to exist for the wiring; the zero-record path is driven by
    monkeypatching ``_empty_raw_df`` so ``createDataFrame`` is never required.
    """


class FakeGlueContext:
    """Fake ``awsglue.context.GlueContext`` with a ``spark_session`` attribute."""

    def __init__(self, sc):
        self.spark_context = sc
        self.spark_session = FakeSparkSession()


def _make_fake_job_cls(recorder):
    """Build a fake ``awsglue.job.Job`` bound to ``recorder``."""

    class FakeJob:
        def __init__(self, glue_context):
            self.glue_context = glue_context

        def init(self, job_name, args):
            recorder.init_calls.append((job_name, args))

        def commit(self):
            recorder.commit_count += 1

    return FakeJob


class FakeRaw:
    """Fake bookmark-tracked read result with ``count()`` and ``toDF()``."""

    def __init__(self, count):
        self._count = count
        self.to_df_called = False

    def count(self):
        return self._count

    def toDF(self):
        self.to_df_called = True
        return "FAKE_RAW_DF"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def recorder():
    return Recorder()


@pytest.fixture
def fake_spark_modules(recorder):
    """Inject fake awsglue/pyspark modules into ``sys.modules``; tear down after.

    Records which module keys we created so teardown only removes what we added,
    never clobbering anything a real environment might legitimately provide.
    """
    created = []

    def _ensure(name):
        module = types.ModuleType(name)
        sys.modules[name] = module
        created.append(name)
        return module

    # pyspark / pyspark.context (SparkContext)
    _ensure("pyspark")
    pyspark_context = _ensure("pyspark.context")
    pyspark_context.SparkContext = FakeSparkContext

    # awsglue / awsglue.context (GlueContext) / awsglue.job (Job)
    _ensure("awsglue")
    awsglue_context = _ensure("awsglue.context")
    awsglue_context.GlueContext = FakeGlueContext
    awsglue_job = _ensure("awsglue.job")
    awsglue_job.Job = _make_fake_job_cls(recorder)

    yield

    # Teardown: remove only the modules we injected so nothing leaks into other
    # tests (the pure-logic property tests must import cleanly).
    for name in created:
        sys.modules.pop(name, None)


@pytest.fixture
def base_args():
    return {
        "JOB_NAME": "orders_incremental",
        "SOURCE_PATH": "s3://bucket/raw/",
        "TARGET_PATH": "s3://bucket/curated/",
    }


def _patch_common(monkeypatch, recorder, args):
    """Monkeypatch the module-level functions shared across all scenarios."""
    monkeypatch.setattr(gij, "resolve_and_validate_args", lambda argv: args)

    def _fake_emit(processed, rejects, outcome, run_id, error=None):
        recorder.metrics.append({
            "processed": processed,
            "rejects": rejects,
            "outcome": outcome,
            "run_id": run_id,
            "error": error,
        })
        return {"outcome": outcome}

    monkeypatch.setattr(gij, "emit_run_metrics", _fake_emit)


# ---------------------------------------------------------------------------
# 1. Success path (n > 0): commit once, SUCCESS metrics with processed=n
# ---------------------------------------------------------------------------

def test_success_path_commits_once(monkeypatch, recorder, fake_spark_modules, base_args):
    n = 7
    _patch_common(monkeypatch, recorder, base_args)
    monkeypatch.setattr(gij, "read_incremental", lambda gc, path: FakeRaw(count=3))
    monkeypatch.setattr(
        gij, "transform_records",
        lambda df: ("FAKE_CURATED_DF", {"total": 0, "by_rule": {}}),
    )
    monkeypatch.setattr(gij, "write_curated", lambda gc, df, target: n)

    gij.main()

    # job.init ran exactly once with the resolved job name (Req 10.1 wiring).
    assert len(recorder.init_calls) == 1
    assert recorder.init_calls[0][0] == base_args["JOB_NAME"]

    # Commit happens exactly once, only after a successful write (Req 4.1/7.1).
    assert recorder.commit_count == 1

    # Exactly one SUCCESS metric emitted with processed == n (Req 12.1/12.2).
    assert len(recorder.metrics) == 1
    metric = recorder.metrics[0]
    assert metric["outcome"] == "SUCCESS"
    assert metric["processed"] == n
    assert metric["error"] is None


# ---------------------------------------------------------------------------
# 2. Zero-record success path: commit STILL once, SUCCESS with processed=0
# ---------------------------------------------------------------------------

def test_zero_record_path_still_commits_once(
    monkeypatch, recorder, fake_spark_modules, base_args
):
    _patch_common(monkeypatch, recorder, base_args)

    # No new files: read returns a raw whose count() == 0, so main builds the
    # empty raw df via _empty_raw_df (monkeypatched to avoid needing Spark).
    raw = FakeRaw(count=0)
    monkeypatch.setattr(gij, "read_incremental", lambda gc, path: raw)

    empty_marker = object()
    empty_df_calls = []

    def _fake_empty_raw_df(spark):
        empty_df_calls.append(spark)
        return empty_marker

    monkeypatch.setattr(gij, "_empty_raw_df", _fake_empty_raw_df)
    monkeypatch.setattr(
        gij, "transform_records",
        lambda df: ("FAKE_EMPTY_CURATED_DF", {"total": 0, "by_rule": {}}),
    )
    # Empty curated write is a no-op returning 0.
    monkeypatch.setattr(gij, "write_curated", lambda gc, df, target: 0)

    gij.main()

    # The zero-record branch was taken: _empty_raw_df used, toDF() never called.
    assert len(empty_df_calls) == 1
    assert raw.to_df_called is False

    # Commit STILL happens exactly once on the zero-record path (Req 6.4).
    assert recorder.commit_count == 1

    # SUCCESS metric with processed == 0 (Req 6.4 / 12.1).
    assert len(recorder.metrics) == 1
    metric = recorder.metrics[0]
    assert metric["outcome"] == "SUCCESS"
    assert metric["processed"] == 0
    assert metric["error"] is None


# ---------------------------------------------------------------------------
# 3. Write failure: commit NOT called, FAILURE emitted, main re-raises
# ---------------------------------------------------------------------------

def test_write_failure_skips_commit_and_reraises(
    monkeypatch, recorder, fake_spark_modules, base_args
):
    _patch_common(monkeypatch, recorder, base_args)
    monkeypatch.setattr(gij, "read_incremental", lambda gc, path: FakeRaw(count=5))
    monkeypatch.setattr(
        gij, "transform_records",
        lambda df: ("FAKE_CURATED_DF", {"total": 0, "by_rule": {}}),
    )

    def _boom(gc, df, target):
        raise RuntimeError("s3 write blew up")

    monkeypatch.setattr(gij, "write_curated", _boom)

    with pytest.raises(RuntimeError, match="s3 write blew up"):
        gij.main()

    # Bookmark must NOT advance: commit is unreachable (Req 4.2/6.5/7.4).
    assert recorder.commit_count == 0

    # A single FAILURE metric carrying the error cause was emitted (Req 12.3).
    assert len(recorder.metrics) == 1
    metric = recorder.metrics[0]
    assert metric["outcome"] == "FAILURE"
    assert metric["processed"] == 0
    assert "s3 write blew up" in str(metric["error"])


# ---------------------------------------------------------------------------
# 4. Transform failure: commit NOT called, FAILURE emitted, main re-raises
# ---------------------------------------------------------------------------

def test_transform_failure_skips_commit_and_reraises(
    monkeypatch, recorder, fake_spark_modules, base_args
):
    _patch_common(monkeypatch, recorder, base_args)
    monkeypatch.setattr(gij, "read_incremental", lambda gc, path: FakeRaw(count=5))

    def _boom(df):
        raise ValueError("transform exploded")

    monkeypatch.setattr(gij, "transform_records", _boom)

    # write_curated should never be reached; make it fail loudly if it is.
    def _should_not_run(gc, df, target):
        raise AssertionError("write_curated must not run when transform fails")

    monkeypatch.setattr(gij, "write_curated", _should_not_run)

    with pytest.raises(ValueError, match="transform exploded"):
        gij.main()

    # Commit is unreachable so the bookmark is not advanced (Req 4.2/6.5/7.4).
    assert recorder.commit_count == 0

    # FAILURE metric emitted with the transform error cause (Req 12.3).
    assert len(recorder.metrics) == 1
    metric = recorder.metrics[0]
    assert metric["outcome"] == "FAILURE"
    assert "transform exploded" in str(metric["error"])


if __name__ == "__main__":
    pytest.main([__file__, "-q"])
