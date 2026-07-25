"""Shared hypothesis strategies for Order_Record generation.

These strategies feed the property-based tests for the pure logic layer. They
deliberately cover both the "happy path" (fully valid records) and every class
of malformed input the data-quality rules must reject, plus multisets that
exercise the reconciliation (latest-state) logic.

Categories provided:
- fully valid Order_Records                          -> ``valid_orders``
- records missing / nulling each of the six fields   -> ``missing_field_orders``
- blank / whitespace key fields                       -> ``blank_key_orders``
- unparseable order_ts strings                        -> ``bad_timestamp_orders``
- non-numeric / boundary / out-of-range amount        -> ``amounts`` family
- case-variant and out-of-enum status                 -> ``statuses`` family
- empty vs non-empty region                           -> ``regions`` family
- multisets with duplicate order_id (ties + full dups) -> ``duplicate_order_batches``
"""

from datetime import datetime, timezone

from hypothesis import strategies as st

from glue_incremental_job import (
    ALL_FIELDS,
    AMOUNT_MAX,
    AMOUNT_MIN,
    VALID_STATUS,
)

# ---------------------------------------------------------------------------
# Field-level strategies
# ---------------------------------------------------------------------------

# Non-blank identifier text: at least one non-whitespace character after trim.
non_blank_text = st.text(min_size=1, max_size=20).filter(lambda s: s.strip() != "")

# order_id / customer_id share the same shape (non-blank strings).
order_ids = non_blank_text
customer_ids = non_blank_text


def _iso_utc(dt: datetime) -> str:
    """Render a datetime as an ISO 8601 UTC string: YYYY-MM-DDThh:mm:ssZ."""
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# Valid ISO 8601 UTC timestamps in the mandated ``YYYY-MM-DDThh:mm:ssZ`` form.
valid_timestamps = st.datetimes(
    min_value=datetime(2000, 1, 1),
    max_value=datetime(2099, 12, 31, 23, 59, 59),
).map(lambda dt: _iso_utc(dt.replace(tzinfo=None)))

# Unparseable / non-ISO8601 timestamp strings.
bad_timestamp_strings = st.one_of(
    st.text(max_size=15).filter(lambda s: "T" not in s and "Z" not in s),
    st.just("2026-13-45T99:99:99Z"),   # out-of-range components
    st.just("not-a-timestamp"),
    st.just("2026/01/10 10:15:00"),    # wrong separators
    st.just("2026-01-10"),             # date only
    st.just("10:15:00Z"),              # time only
    st.just("2026-01-10T10:15:00"),    # missing Z (no explicit UTC marker)
    st.just(""),
)

# Statuses that are exactly one of the accepted enum values (case-sensitive).
valid_statuses = st.sampled_from(sorted(VALID_STATUS))

# Case-variant statuses (wrong case of an otherwise-valid value).
case_variant_statuses = st.sampled_from(
    ["placed", "Placed", "cancelled", "Cancelled", "shipped", "Shipped", "SHIPPED "]
)

# Statuses entirely outside the enum.
out_of_enum_statuses = st.sampled_from(
    ["PENDING", "REFUNDED", "", "UNKNOWN", "DELIVERED"]
)

# Any invalid status (case-variant or out-of-enum).
invalid_statuses = st.one_of(case_variant_statuses, out_of_enum_statuses)

# Amounts within the inclusive valid range (Req 2.5).
in_range_amounts = st.floats(
    min_value=AMOUNT_MIN,
    max_value=AMOUNT_MAX,
    allow_nan=False,
    allow_infinity=False,
)

# The exact inclusive boundary values.
boundary_amounts = st.sampled_from([AMOUNT_MIN, AMOUNT_MAX])

# Numeric amounts outside the valid range (below min or above max).
out_of_range_amounts = st.one_of(
    st.floats(max_value=-0.01, allow_nan=False, allow_infinity=False),
    st.floats(min_value=AMOUNT_MAX + 0.01, max_value=1e18,
              allow_nan=False, allow_infinity=False),
)

# Non-numeric amount values.
non_numeric_amounts = st.one_of(
    st.text(max_size=8).filter(lambda s: not s.strip().lstrip("-").replace(".", "", 1).isdigit()),
    st.none(),
    st.booleans(),
)

# Any invalid amount (non-numeric or numeric-but-out-of-range).
invalid_amounts = st.one_of(non_numeric_amounts, out_of_range_amounts)

# Non-empty region strings.
non_empty_regions = st.sampled_from(["south", "west", "north", "east", "central"])

# Empty region (present but empty -> routed to default partition, still valid).
empty_regions = st.just("")

# Empty or non-empty region.
regions = st.one_of(non_empty_regions, empty_regions)

# Whitespace-only text (blank after trim).
whitespace_text = st.sampled_from([" ", "   ", "\t", "\n", " \t\n "])


# ---------------------------------------------------------------------------
# Record-level strategies
# ---------------------------------------------------------------------------

@st.composite
def valid_orders(draw):
    """A fully valid Order_Record satisfying every data-quality rule."""
    return {
        "order_id": draw(order_ids),
        "customer_id": draw(customer_ids),
        "order_ts": draw(valid_timestamps),
        "amount": draw(in_range_amounts),
        "status": draw(valid_statuses),
        "region": draw(regions),
    }


@st.composite
def missing_field_orders(draw):
    """A record with exactly one of the six fields absent or null."""
    record = draw(valid_orders())
    field = draw(st.sampled_from(list(ALL_FIELDS)))
    if draw(st.booleans()):
        del record[field]           # absent
    else:
        record[field] = None        # null
    return record


@st.composite
def blank_key_orders(draw):
    """A record where one key field is blank/whitespace after trimming."""
    record = draw(valid_orders())
    field = draw(st.sampled_from(["order_id", "customer_id", "order_ts"]))
    record[field] = draw(whitespace_text)
    return record


@st.composite
def bad_timestamp_orders(draw):
    """An otherwise-valid record with an unparseable order_ts."""
    record = draw(valid_orders())
    record["order_ts"] = draw(bad_timestamp_strings)
    return record


@st.composite
def bad_amount_orders(draw):
    """An otherwise-valid record with a non-numeric or out-of-range amount."""
    record = draw(valid_orders())
    record["amount"] = draw(invalid_amounts)
    return record


@st.composite
def bad_status_orders(draw):
    """An otherwise-valid record with a case-variant or out-of-enum status."""
    record = draw(valid_orders())
    record["status"] = draw(invalid_statuses)
    return record


# Any single malformed record (union of all rejection classes).
invalid_orders = st.one_of(
    missing_field_orders(),
    blank_key_orders(),
    bad_timestamp_orders(),
    bad_amount_orders(),
    bad_status_orders(),
)

# Mixed record (valid or invalid) for batch-level properties.
any_orders = st.one_of(valid_orders(), invalid_orders)

# Batches of mixed records.
order_batches = st.lists(any_orders, max_size=25)


@st.composite
def duplicate_order_batches(draw):
    """A multiset of records containing duplicate order_id groups.

    Each group shares one order_id and mixes: distinct order_ts (latest wins),
    identical order_ts ties (highest lexicographic status wins), and full
    duplicates (order_id + order_ts + status identical).
    """
    n_groups = draw(st.integers(min_value=1, max_value=4))
    records = []
    for _ in range(n_groups):
        oid = draw(order_ids)
        n_versions = draw(st.integers(min_value=1, max_value=5))
        # A shared timestamp used to force ties/full-duplicates within the group.
        tie_ts = draw(valid_timestamps)
        for _ in range(n_versions):
            kind = draw(st.sampled_from(["distinct_ts", "tie_ts", "full_dup"]))
            if kind == "distinct_ts":
                ts = draw(valid_timestamps)
                status = draw(valid_statuses)
            elif kind == "tie_ts":
                ts = tie_ts
                status = draw(valid_statuses)
            else:  # full_dup
                ts = tie_ts
                status = sorted(VALID_STATUS)[0]
            records.append({
                "order_id": oid,
                "customer_id": draw(customer_ids),
                "order_ts": ts,
                "amount": draw(in_range_amounts),
                "status": status,
                "region": draw(regions),
            })
    # Shuffle so ordering is not relied upon by the reconciliation logic.
    draw(st.randoms()).shuffle(records)
    return records
