"""Property test for empty-input no-write behavior of ``write_curated``.

# Feature: aws-glue-incremental-etl-bookmarks, Property 8

Property 8: Empty input produces empty output with no curated write.

When the curated DataFrame is empty (``count() == 0``), ``write_curated`` is a
no-op: it returns ``0`` and performs NO write against the curated target,
regardless of the ``target_path`` or ``partition_key`` supplied. This leaves the
curated dataset unchanged and (in the orchestrator) still permits the
zero-record commit path.

Because pyspark/awsglue are not installed in the test environment, the curated
DataFrame is a lightweight STUB: a Python object exposing ``count()`` and a
``write`` property. Accessing ``write`` or invoking any part of the
``.write.mode(...).partitionBy(...).parquet(...)`` chain records that a write
was attempted, so the test can assert the write path was never touched on empty
input.

Validates: Requirements 6.2, 6.3, 7.3
"""

import os
import sys

import pytest
from hypothesis import given
from hypothesis import strategies as st

# Ensure the module under test is importable without a Spark environment.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from glue_incremental_job import PARTITION_KEY, write_curated


# ---------------------------------------------------------------------------
# Recording stub DataFrame / writer (no pyspark required)
# ---------------------------------------------------------------------------

class _RecordingWriter:
    """Records the ``.mode(...).partitionBy(...).parquet(...)`` write chain.

    Every chained call is captured; ``parquet`` marks the write as performed and
    stashes the target path and partition key so a positive-contrast test can
    assert the write chain was invoked correctly.
    """

    def __init__(self, recorder):
        self._rec = recorder

    def mode(self, mode):
        self._rec["mode"] = mode
        return self

    def partitionBy(self, partition_key):
        self._rec["partition_key"] = partition_key
        return self

    def parquet(self, target_path):
        self._rec["target_path"] = target_path
        self._rec["write_performed"] = True
        return None


class StubDataFrame:
    """Minimal stand-in for a Spark DataFrame.

    ``count()`` returns the configured record count. Accessing the ``write``
    property flags that the write path was touched (``write_accessed``) and
    returns a recording writer that captures the full write chain.
    """

    def __init__(self, count):
        self._count = count
        self.write_accessed = False
        self.write_chain = {"write_performed": False}

    def count(self):
        return self._count

    @property
    def write(self):
        # Merely reaching the writer means a write was attempted.
        self.write_accessed = True
        return _RecordingWriter(self.write_chain)


# ---------------------------------------------------------------------------
# Hypothesis strategies for arbitrary target paths and partition keys
# ---------------------------------------------------------------------------

# Arbitrary target-path strings, including realistic s3:// URIs and free text,
# to exercise the invariant across the whole argument domain.
target_paths = st.one_of(
    st.text(max_size=60),
    st.builds(
        lambda b, k: "s3://{}/{}".format(b, k),
        st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789-.", min_size=3, max_size=20),
        st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789-/_", min_size=1, max_size=30),
    ),
)

# Arbitrary partition keys, including the real curated partition column.
partition_keys = st.one_of(
    st.just(PARTITION_KEY),
    st.text(min_size=1, max_size=30),
)


# ---------------------------------------------------------------------------
# Explicit example assertions
# ---------------------------------------------------------------------------

def test_empty_input_no_write_example():
    """Empty curated input returns 0 and never touches the write path."""
    stub = StubDataFrame(count=0)
    result = write_curated(
        glue_context=None,
        curated_df=stub,
        target_path="s3://bucket/curated/",
        partition_key="partition_region",
    )
    assert result == 0
    assert stub.write_accessed is False
    assert stub.write_chain["write_performed"] is False


def test_non_empty_input_writes_example():
    """Positive contrast: non-empty input returns n and invokes the write chain."""
    stub = StubDataFrame(count=5)
    result = write_curated(
        glue_context=None,
        curated_df=stub,
        target_path="s3://bucket/curated/",
        partition_key="partition_region",
    )
    assert result == 5
    assert stub.write_accessed is True
    assert stub.write_chain["write_performed"] is True
    assert stub.write_chain["mode"] == "append"
    assert stub.write_chain["partition_key"] == "partition_region"
    assert stub.write_chain["target_path"] == "s3://bucket/curated/"


# ---------------------------------------------------------------------------
# Property 8 — empty input produces no curated write, for ANY path/partition key
# ---------------------------------------------------------------------------

@given(target_path=target_paths, partition_key=partition_keys)
def test_property8_empty_input_never_writes(target_path, partition_key):
    """For any target path / partition key, empty input is a no-op no-write."""
    stub = StubDataFrame(count=0)
    result = write_curated(
        glue_context=None,
        curated_df=stub,
        target_path=target_path,
        partition_key=partition_key,
    )
    # Empty input yields zero curated records ...
    assert result == 0
    # ... and no write is ever attempted against the curated target.
    assert stub.write_accessed is False
    assert stub.write_chain["write_performed"] is False


@given(
    n=st.integers(min_value=1, max_value=10_000),
    target_path=target_paths,
    partition_key=partition_keys,
)
def test_property8_non_empty_input_always_writes(n, target_path, partition_key):
    """Contrast: any positive count returns n and drives exactly one write."""
    stub = StubDataFrame(count=n)
    result = write_curated(
        glue_context=None,
        curated_df=stub,
        target_path=target_path,
        partition_key=partition_key,
    )
    assert result == n
    assert stub.write_accessed is True
    assert stub.write_chain["write_performed"] is True
    assert stub.write_chain["mode"] == "append"
    assert stub.write_chain["partition_key"] == partition_key
    assert stub.write_chain["target_path"] == target_path


if __name__ == "__main__":
    pytest.main([__file__, "-q"])
