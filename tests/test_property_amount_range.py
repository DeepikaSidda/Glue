"""Property test for amount range validation (inclusive bounds).

# Feature: aws-glue-incremental-etl-bookmarks, Property 3

Property 3: Amount range validation honors the inclusive bounds.

For any numeric ``amount`` value, ``_amount_in_range`` accepts the value if and
only if it is greater than or equal to ``AMOUNT_MIN`` (0.00) and less than or
equal to ``AMOUNT_MAX`` (999,999,999.99); the exact boundary values are
accepted, and any value just below the minimum or just above the maximum is
rejected. Booleans are excluded from acceptance even though ``bool`` is a
subclass of ``int``.

Validates: Requirements 2.5, 2.6
"""

from hypothesis import given
from hypothesis import strategies as st

from glue_incremental_job import (
    AMOUNT_MAX,
    AMOUNT_MIN,
    _amount_in_range,
)


# ---------------------------------------------------------------------------
# Explicit boundary / near-boundary example assertions
# ---------------------------------------------------------------------------

def test_lower_boundary_accepted():
    """The exact lower bound AMOUNT_MIN is accepted (inclusive)."""
    assert _amount_in_range(AMOUNT_MIN) is True


def test_upper_boundary_accepted():
    """The exact upper bound AMOUNT_MAX is accepted (inclusive)."""
    assert _amount_in_range(AMOUNT_MAX) is True


def test_just_below_min_rejected():
    """A value just below AMOUNT_MIN (-0.01) is rejected."""
    assert _amount_in_range(AMOUNT_MIN - 0.01) is False


def test_just_above_max_rejected():
    """A value just above AMOUNT_MAX (+0.01) is rejected."""
    assert _amount_in_range(AMOUNT_MAX + 0.01) is False


def test_in_range_value_accepted():
    """A value comfortably within the range is accepted."""
    assert _amount_in_range((AMOUNT_MIN + AMOUNT_MAX) / 2.0) is True


def test_integer_in_range_accepted():
    """An integer within the range is accepted (int is a real numeric type)."""
    assert _amount_in_range(100) is True


def test_booleans_excluded():
    """Booleans are excluded even though they satisfy 0 <= b <= max numerically."""
    assert _amount_in_range(True) is False
    assert _amount_in_range(False) is False


# ---------------------------------------------------------------------------
# Property 3 — _amount_in_range matches the reference predicate for all numerics
# ---------------------------------------------------------------------------

# Numeric amounts spanning: well within range, just below AMOUNT_MIN, just above
# AMOUNT_MAX, the exact boundaries, and a wide spread of ints/floats. Booleans
# are covered by explicit example assertions above (hypothesis' booleans are a
# separate concern from the numeric IFF property).
_numeric_amounts = st.one_of(
    # Well within range.
    st.floats(min_value=AMOUNT_MIN, max_value=AMOUNT_MAX,
              allow_nan=False, allow_infinity=False),
    # Just below the minimum / just above the maximum.
    st.sampled_from([
        AMOUNT_MIN - 0.01, AMOUNT_MIN - 1.0, AMOUNT_MIN - 1e6,
        AMOUNT_MAX + 0.01, AMOUNT_MAX + 1.0, AMOUNT_MAX + 1e6,
    ]),
    # Exact boundaries.
    st.sampled_from([AMOUNT_MIN, AMOUNT_MAX]),
    # Wide float spread (finite, non-NaN) crossing both bounds.
    st.floats(min_value=-1e12, max_value=1e12,
              allow_nan=False, allow_infinity=False),
    # Integers crossing both bounds.
    st.integers(min_value=-10, max_value=1_000_000_000),
)


@given(x=_numeric_amounts)
def test_property3_amount_in_range_matches_reference(x):
    """_amount_in_range(x) is True IFF AMOUNT_MIN <= x <= AMOUNT_MAX for real x."""
    expected = AMOUNT_MIN <= x <= AMOUNT_MAX
    assert _amount_in_range(x) == expected, (
        "amount {!r}: expected {}, got {}".format(x, expected, _amount_in_range(x)))
