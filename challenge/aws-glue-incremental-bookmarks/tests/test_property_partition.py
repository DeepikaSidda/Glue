"""Property test for partition value derivation.

# Feature: aws-glue-incremental-etl-bookmarks, Property 4

Property 4: Partition value derivation.

For any record, the derived partition value equals the record's ``region`` when
``region`` is a non-empty string, and equals the single default value
``__unknown__`` (``DEFAULT_PARTITION``) when ``region`` is an empty string.

Validates: Requirements 3.4
"""

import os
import sys

from hypothesis import given
from hypothesis import strategies as st

# Ensure the tests directory is importable so ``strategies`` resolves whether
# or not tests are collected as a package.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from glue_incremental_job import (
    DEFAULT_PARTITION,
    partition_value,
)
from strategies import (
    empty_regions,
    non_empty_regions,
    regions,
)

# A broad region strategy (arbitrary text, including empty) unioned with the
# shared curated-region samples and the explicit empty case. The wide text
# domain lets hypothesis exercise the mandated >= 100 distinct examples rather
# than short-circuiting on the small finite ``regions`` sample set, while still
# covering both empty and non-empty region values.
any_region = st.one_of(
    non_empty_regions,
    empty_regions,
    regions,
    st.text(max_size=30),
)


# ---------------------------------------------------------------------------
# Explicit example assertions
# ---------------------------------------------------------------------------

def test_non_empty_region_passthrough_example():
    """A non-empty region is used verbatim as the partition value."""
    assert partition_value("south") == "south"


def test_empty_region_routes_to_default_example():
    """An empty region is routed to the single default partition."""
    assert partition_value("") == "__unknown__"
    assert partition_value("") == DEFAULT_PARTITION


# ---------------------------------------------------------------------------
# Property 4 — partition value derivation across generated regions
# ---------------------------------------------------------------------------

@given(region=non_empty_regions)
def test_property4_non_empty_region_is_passthrough(region):
    """For a non-empty region, the derived value equals region unchanged."""
    assert region != ""
    assert partition_value(region) == region


@given(region=empty_regions)
def test_property4_empty_region_is_default(region):
    """For an empty region, the derived value equals DEFAULT_PARTITION."""
    assert region == ""
    assert partition_value(region) == DEFAULT_PARTITION


@given(region=any_region)
def test_property4_partition_value_matches_reference(region):
    """partition_value(region) == region iff non-empty, else DEFAULT_PARTITION."""
    expected = region if region != "" else DEFAULT_PARTITION
    assert partition_value(region) == expected
