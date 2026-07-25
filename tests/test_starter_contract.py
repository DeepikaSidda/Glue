"""Starter-contract unit tests for the orchestrator wiring.

Task 8.3 — Validates: Requirements 10.1, 10.4, 1.2

The starter contract requires the three job parameters to be resolved and
validated BEFORE ``job.init`` and before any read, that ``job.init`` and
``job.commit`` are invoked in order (commit exactly once on success), and that
the bookmark-tracked read uses a stable, constant ``transformation_ctx`` so the
bookmark key never changes between runs.

To exercise ``main()`` without a Spark environment we reuse the pattern from
``test_main_commit_control.py``:

* Inject lightweight FAKE modules into ``sys.modules`` for ``awsglue``,
  ``awsglue.context``, ``awsglue.job``, ``pyspark`` and ``pyspark.context`` so
  the lazy imports inside ``main()`` resolve to fakes.
* ``monkeypatch`` the module-level functions ``main()`` calls by name and use a
  shared ordered event log to record the exact call order across
  ``resolve_and_validate_args``, ``read_incremental``, ``job.init`` and
  ``job.commit``.

All fake ``sys.modules`` entries are torn down after each test so the pure-logic
property tests import cleanly.
"""

import inspect
import os
import sys
import types

import pytest

# Ensure the module under test is importable without a Spark environment.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import glue_incremental_job as gij


# ---------------------------------------------------------------------------
# Shared ordered event log + fake Spark/Glue runtime objects
# ---------------------------------------------------------------------------

class EventLog:
    """Records an ordered log of significant orchestration events."""

    def __init__(self):
        self.events = []

    def record(self, name):
        self.events.append(name)

    def index(self, name):
        """Return the position of the first occurrence of ``name``."""
        return self.events.index(name)


class FakeSparkContext:
    """Fake ``pyspark.context.SparkContext`` — a no-op constructor."""

    def __init__(self, *args, **kwargs):
        pass


class FakeSparkSession:
    """Fake Spark session exposed as ``GlueContext.spark_session``."""


class FakeGlueContext:
    """Fake ``awsglue.context.GlueContext`` with a ``spark_session`` attribute."""

    def __init__(self, sc):
        self.spark_context = sc
        self.spark_session = FakeSparkSession()


def _make_fake_job_cls(log):
    """Build a fake ``awsglue.job.Job`` that records init/commit into ``log``."""

    class FakeJob:
        def __init__(self, glue_context):
            self.glue_context = glue_context

        def init(self, job_name, args):
            log.record("job.init")

        def commit(self):
            log.record("job.commit")

    return FakeJob


class FakeRaw:
    """Fake bookmark-tracked read result with ``count()`` and ``toDF()``."""

    def __init__(self, count):
        self._count = count

    def count(self):
        return self._count

    def toDF(self):
        return "FAKE_RAW_DF"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def log():
    return EventLog()


@pytest.fixture
def fake_spark_modules(log):
    """Inject fake awsglue/pyspark modules into ``sys.modules``; tear down after.

    Only removes the module keys it created so nothing leaks into the pure-logic
    property tests (which must import ``glue_incremental_job`` cleanly).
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
    awsglue_job.Job = _make_fake_job_cls(log)

    yield

    for name in created:
        sys.modules.pop(name, None)


@pytest.fixture
def base_args():
    return {
        "JOB_NAME": "orders_incremental",
        "SOURCE_PATH": "s3://bucket/raw/",
        "TARGET_PATH": "s3://bucket/curated/",
    }


# ---------------------------------------------------------------------------
# 1 + 2. Call ordering: resolve -> job.init -> read -> job.commit (once)
# ---------------------------------------------------------------------------

def test_params_resolved_and_init_before_read_before_commit(
    monkeypatch, log, fake_spark_modules, base_args
):
    """resolve_and_validate_args -> job.init -> read_incremental -> job.commit.

    Asserts (Req 10.1, 10.4):
      * params are resolved BEFORE any read,
      * job.init precedes the read (params/init precede read),
      * the read precedes job.commit,
      * job.init precedes job.commit and commit happens exactly once on success.
    """

    def _fake_resolve(argv):
        log.record("resolve")
        return base_args

    def _fake_read(gc, path):
        log.record("read")
        return FakeRaw(count=3)

    monkeypatch.setattr(gij, "resolve_and_validate_args", _fake_resolve)
    monkeypatch.setattr(gij, "read_incremental", _fake_read)
    monkeypatch.setattr(
        gij, "transform_records",
        lambda df: ("FAKE_CURATED_DF", {"total": 0, "by_rule": {}}),
    )
    monkeypatch.setattr(gij, "write_curated", lambda gc, df, target: 5)
    monkeypatch.setattr(
        gij, "emit_run_metrics",
        lambda processed, rejects, outcome, run_id, error=None: {"outcome": outcome},
    )

    gij.main()

    # All expected events happened.
    for name in ("resolve", "job.init", "read", "job.commit"):
        assert name in log.events, f"missing event {name!r} in {log.events}"

    # Params resolved before any read (Req 10.1).
    assert log.index("resolve") < log.index("read")

    # job.init precedes the read: params/init precede read (Req 10.1).
    assert log.index("job.init") < log.index("read")

    # The read precedes job.commit (Req 10.4 / commit-only-on-success).
    assert log.index("read") < log.index("job.commit")

    # job.init precedes job.commit and commit fires exactly once (Req 10.4).
    assert log.index("job.init") < log.index("job.commit")
    assert log.events.count("job.commit") == 1


# ---------------------------------------------------------------------------
# 3a. read_incremental's default ctx equals the module constant RAW_READ_CTX
# ---------------------------------------------------------------------------

def test_read_incremental_default_ctx_is_raw_read_ctx():
    """The read's default ``ctx`` parameter is the stable bookmark key (Req 1.2)."""
    assert gij.RAW_READ_CTX == "orders_raw_read"

    sig = inspect.signature(gij.read_incremental)
    default_ctx = sig.parameters["ctx"].default
    assert default_ctx == gij.RAW_READ_CTX
    assert default_ctx == "orders_raw_read"


# ---------------------------------------------------------------------------
# 3b. read_incremental passes transformation_ctx=RAW_READ_CTX to from_options
# ---------------------------------------------------------------------------

def test_read_incremental_passes_stable_transformation_ctx():
    """The read wires ``transformation_ctx=RAW_READ_CTX`` to create_dynamic_frame.

    Drives ``read_incremental`` directly with a fake glue_context that records
    the kwargs passed to ``create_dynamic_frame.from_options``, then asserts the
    ``transformation_ctx`` equals the stable constant so the bookmark key never
    changes between runs (Req 1.2).
    """
    recorded = {}

    class FakeFromOptions:
        def from_options(self, **kwargs):
            recorded.update(kwargs)
            return "FAKE_DYNAMIC_FRAME"

    class FakeGlueCtx:
        def __init__(self):
            self.create_dynamic_frame = FakeFromOptions()

    result = gij.read_incremental(FakeGlueCtx(), "s3://bucket/raw/")

    assert result == "FAKE_DYNAMIC_FRAME"
    assert recorded["transformation_ctx"] == "orders_raw_read"
    assert recorded["transformation_ctx"] == gij.RAW_READ_CTX
    # Sanity: the read is a bookmark-tracked S3 JSON read of the source path.
    assert recorded["connection_type"] == "s3"
    assert recorded["format"] == "json"
    assert recorded["connection_options"]["paths"] == ["s3://bucket/raw/"]


if __name__ == "__main__":
    pytest.main([__file__, "-q"])
