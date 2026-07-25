"""
AWS Glue incremental ETL with job bookmarks.

This module hosts both the Glue runtime orchestrator (``main``) and a pure,
Spark-independent logic layer (parameter/path validation, data-quality
validation, transformation, partition derivation, reconciliation).

The heavy ``awsglue``/``pyspark`` imports are performed lazily inside ``main``
(the runtime path) so that the module — and all of its pure helpers and module
constants — can be imported and property-tested in an environment where
awsglue/pyspark are not installed.
"""

import logging
import re
from datetime import datetime, timezone

# Module logger used by the monitoring emitter. ``logging`` is stdlib and safe
# to import at module level (no awsglue/pyspark dependency), so the module stays
# importable in a plain Python environment.
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Module constants (shared across the pure logic layer and the orchestrator)
# ---------------------------------------------------------------------------

# Job parameters that must be resolved before any data processing (Req 10.1).
REQUIRED_PARAMS = ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"]

# Parameters that must be well-formed s3://bucket/key references (Req 10.3).
PATH_PARAMS = ["SOURCE_PATH", "TARGET_PATH"]

# Well-formed S3 URI: s3://<bucket 3-63 chars>/<non-empty key> (Req 10.3).
S3_URI = re.compile(r"^s3://[a-z0-9.\-]{3,63}/.+$")

# Stable transformation_ctx that ties the bookmark state to the raw read; its
# value is identical on every run so the bookmark key never changes (Req 1.2).
RAW_READ_CTX = "orders_raw_read"

# Case-sensitive set of accepted order statuses (Req 11.2).
VALID_STATUS = {"PLACED", "CANCELLED", "SHIPPED"}

# Single designated default partition for present-but-empty region (Req 3.4).
DEFAULT_PARTITION = "__unknown__"

# Inclusive amount bounds for a valid order (Req 2.5, 2.6).
AMOUNT_MIN = 0.00
AMOUNT_MAX = 999_999_999.99

# Fields that must additionally be non-blank after trimming (Req 11.1).
KEY_FIELDS = ("order_id", "customer_id", "order_ts")

# All six required Order_Record fields (Req 2.1, 2.2).
ALL_FIELDS = ("order_id", "customer_id", "order_ts", "amount", "status", "region")

# Curated partition column derived from region (Req 3.3, 3.4).
PARTITION_KEY = "partition_region"

# Identifier stamped on curated rows and used to label run metrics (Req 12.2).
# A run timestamp is stable for the lifetime of a single job run.
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


# ---------------------------------------------------------------------------
# 1. Parameter resolution (Req 10.1, 10.2, 10.3, 10.4, 1.2)
# ---------------------------------------------------------------------------

def _is_valid_s3_uri(value: str) -> bool:
    """Return True when ``value`` is a well-formed ``s3://bucket/key`` reference.

    The value is stripped of surrounding whitespace before matching against the
    module-level ``S3_URI`` pattern (Req 10.3).
    """
    return bool(S3_URI.match(str(value).strip()))


def resolve_and_validate_args(argv) -> dict:
    """Resolve and validate job parameters BEFORE ``job.init`` or any read.

    Resolves ``JOB_NAME``, ``SOURCE_PATH``, ``TARGET_PATH`` from ``argv`` via
    ``getResolvedOptions`` (imported lazily so importing this module for pure
    tests does not require awsglue). Fails closed, naming every offending
    parameter (Req 10.1, 10.2, 10.3, 10.4):

    * Raises ``ValueError`` listing every required parameter that is missing,
      None, or blank-after-trim.
    * Raises ``ValueError`` listing every path parameter that is not a
      well-formed ``s3://bucket/key`` reference, including the expected format.

    Returns the resolved args dict verbatim on success.
    """
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(argv, REQUIRED_PARAMS)

    # Check missing / empty / blank-after-trim first (Req 10.2).
    missing = [
        p for p in REQUIRED_PARAMS
        if args.get(p) is None or str(args[p]).strip() == ""
    ]
    if missing:
        raise ValueError(
            f"Missing or empty required parameter(s): {', '.join(missing)}")

    # Then check path well-formedness (Req 10.3).
    bad_paths = [p for p in PATH_PARAMS if not _is_valid_s3_uri(args[p])]
    if bad_paths:
        raise ValueError(
            f"Invalid path parameter(s) {', '.join(bad_paths)}; "
            f"expected s3://bucket/key")

    return args


# ---------------------------------------------------------------------------
# 3. Data-quality validation (Req 2.2, 2.4, 2.6, 11.1-11.5, 5.7)
# ---------------------------------------------------------------------------

def _parse_ts(raw):
    """Return a UTC ``datetime`` for a valid ISO 8601 UTC string, else ``None``.

    A valid value is a string matching ``YYYY-MM-DDThh:mm:ssZ`` (the trailing
    ``Z`` UTC designator is required). Returns ``None`` for ``None``, non-string
    inputs, blank/whitespace-only strings, or any value that cannot be parsed
    (Req 2.3, 2.4, 11.3). Never raises.
    """
    if not isinstance(raw, str):
        return None
    value = raw.strip()
    if value == "":
        return None
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError):
        return None
    return parsed.replace(tzinfo=timezone.utc)


def _try_float(x):
    """Return ``float(x)`` when ``x`` is castable to a float, else ``None``.

    Booleans are rejected (``True``/``False`` are not valid amounts) and so is
    ``None``. Non-numeric strings return ``None``. Never raises (Req 2.6).
    """
    if x is None or isinstance(x, bool):
        return None
    try:
        return float(x)
    except (ValueError, TypeError):
        return None


def _amount_in_range(x) -> bool:
    """Return True iff ``x`` is a real number within the inclusive amount bounds.

    Booleans are excluded even though ``bool`` is a subclass of ``int``
    (Req 2.5, 2.6; Property 3).
    """
    return (
        isinstance(x, (int, float))
        and not isinstance(x, bool)
        and AMOUNT_MIN <= float(x) <= AMOUNT_MAX
    )


def _dedupe_preserving_order(items):
    """Return ``items`` with duplicates removed, preserving first-seen order."""
    seen = set()
    result = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


def validate_record(row) -> list:
    """Return the ordered list of violated rule ids ([] means valid).

    Reject-based data-quality validation (Req 2.2, 2.4, 2.6, 11.1-11.5, 5.7).
    Rule ids are appended in a fixed order and de-duplicated while preserving
    first-seen order:

    1. ``missing_field:<f>`` for each of the six fields absent or None (Req 2.2)
    2. ``blank_key:<f>`` for a present key field that is blank after trim (Req 11.1)
    3. ``bad_timestamp`` when ``order_ts`` is not a valid ISO 8601 UTC instant (Req 2.4, 11.3)
    4. ``bad_amount`` when ``amount`` is not castable or out of range (Req 2.6)
    5. ``bad_status`` when ``status`` is not in the case-sensitive enum (Req 11.2)

    Never raises.
    """
    violations = []

    for f in ALL_FIELDS:                                    # Req 2.2
        if f not in row or row[f] is None:
            violations.append("missing_field:{}".format(f))

    for f in KEY_FIELDS:                                    # Req 11.1
        v = row.get(f)
        if v is not None and str(v).strip() == "":
            violations.append("blank_key:{}".format(f))

    if _parse_ts(row.get("order_ts")) is None:              # Req 2.4, 11.3
        violations.append("bad_timestamp")

    amt = _try_float(row.get("amount"))                     # Req 2.6
    if amt is None or not _amount_in_range(amt):
        violations.append("bad_amount")

    if row.get("status") not in VALID_STATUS:               # Req 11.2
        violations.append("bad_status")

    return _dedupe_preserving_order(violations)


# ---------------------------------------------------------------------------
# 4. Transformation & partition derivation (Req 2.1, 2.3, 2.5, 2.7, 3.4)
# ---------------------------------------------------------------------------

def partition_value(region) -> str:
    """Derive the curated partition value from ``region`` (Req 3.4; Property 4).

    Returns ``region`` when it is a non-empty string, otherwise the single
    designated default partition ``DEFAULT_PARTITION`` (``"__unknown__"``). A
    present-but-empty ``region`` is routed to the default partition; a
    null/absent ``region`` is rejected earlier by validation (Req 2.2) and never
    reaches this function on the valid path.
    """
    return region if (region is not None and str(region) != "") else DEFAULT_PARTITION


def transform_valid(row) -> dict:
    """Map a VALID Order_Record to the curated schema (Req 2.1, 2.3, 2.5, 2.7).

    Applies only the two defined type conversions and passes every other field
    through unchanged:

    * ``order_ts`` is parsed to a UTC ``datetime`` via ``_parse_ts`` (Req 2.3).
    * ``amount`` is cast to a bounded double via ``float(...)`` (Req 2.5).

    ``partition_region`` is derived from ``region`` via ``partition_value``
    (Req 3.4) and ``ingest_run_id`` is stamped with the run identifier
    (Req 12.2). The input is assumed already validated, so no re-validation is
    performed.
    """
    return {
        "order_id": row["order_id"],
        "customer_id": row["customer_id"],
        "order_ts": _parse_ts(row["order_ts"]),             # Req 2.3
        "amount": float(row["amount"]),                     # Req 2.5
        "status": row["status"],
        "region": row["region"],
        "partition_region": partition_value(row["region"]),  # Req 3.4
        "ingest_run_id": RUN_ID,
    }


# ---------------------------------------------------------------------------
# 5. Batch transform & curated write (Req 3.1-3.5, 4.1, 5.3, 5.4, 5.7, 6.2, 11.4)
# ---------------------------------------------------------------------------

# Curated column order used when materializing valid rows into a Spark
# DataFrame. Kept module-level (pure, no pyspark) so the projection order stays
# aligned with the curated schema in ``_curated_schema`` (Req 2.1, 2.7, 3.4).
CURATED_FIELD_ORDER = (
    "order_id",
    "customer_id",
    "order_ts",
    "amount",
    "status",
    "region",
    "partition_region",
    "ingest_run_id",
)


def _curated_schema():
    """Return the explicit curated ``StructType`` (pyspark imported lazily).

    An explicit schema lets us build the curated DataFrame even when the set of
    valid rows is empty (Property 8 / Req 6.2), where schema inference would
    otherwise fail. The field order matches ``CURATED_FIELD_ORDER``.
    """
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("region", StringType(), True),
        StructField("partition_region", StringType(), True),
        StructField("ingest_run_id", StringType(), True),
    ])


def _spark_session_of(df):
    """Return the ``SparkSession`` associated with ``df`` (version-tolerant)."""
    session = getattr(df, "sparkSession", None)
    if session is not None:
        return session
    # Fallback for older Spark where DataFrame exposes ``sql_ctx``.
    return df.sql_ctx.sparkSession


def transform_records(df):
    """Split a raw Spark DataFrame into curated valid rows and a rejects summary.

    Never raises on bad records (Req 5.7, 11.4). Each source row is tagged with
    its violated rule ids via ``validate_record``; rows with no violations are
    mapped through ``transform_valid`` into the curated schema, and rows with one
    or more violations are counted per rule.

    Returns ``(curated_df, rejects)`` where:

    * ``curated_df`` is a Spark DataFrame with the curated schema containing
      exactly one row per valid input record (Property 5 / Req 3.1, 5.3, 5.4).
      When there are no valid records the DataFrame is empty but well-typed
      (Property 8 / Req 6.2).
    * ``rejects`` is ``{"total": <int>, "by_rule": {<rule_id>: <count>}}``
      summarizing every rejected record (Req 5.7, 11.4).
    """
    from operator import add

    # Tag every row once with (violations, raw_dict); reused for valid + reject
    # computation, so cache to avoid recomputing validate_record.
    tagged = df.rdd.map(lambda r: (validate_record(r.asDict()), r.asDict())).cache()

    valid_rows = (
        tagged.filter(lambda t: len(t[0]) == 0)
              .map(lambda t: transform_valid(t[1]))
    )
    rejects_rdd = tagged.filter(lambda t: len(t[0]) > 0)  # retained intact (Req 11.4)

    reject_total = rejects_rdd.count()
    reject_counts = (
        rejects_rdd.flatMap(lambda t: t[0])
                   .map(lambda rule: (rule, 1))
                   .reduceByKey(add)
                   .collectAsMap()
    )

    # Project each curated dict to a tuple in schema order so an explicit schema
    # can be applied (works even when valid_rows is empty).
    projected = valid_rows.map(
        lambda d: tuple(d[f] for f in CURATED_FIELD_ORDER)
    )
    spark = _spark_session_of(df)
    curated_df = spark.createDataFrame(projected, schema=_curated_schema())

    return curated_df, {"total": reject_total, "by_rule": dict(reject_counts)}


def write_curated(glue_context, curated_df, target_path, partition_key=PARTITION_KEY) -> int:
    """Append the curated DataFrame to ``target_path`` as partitioned Parquet.

    Behavior (Req 3.1-3.5, 6.2):

    * Returns ``0`` as a no-op when ``curated_df`` is empty, performing no write
      so the curated dataset is left unchanged (Property 8 / Req 6.2, 6.3, 7.3).
    * Otherwise appends Parquet partitioned by ``partition_key``
      (``partition_region``), preserving all prior run output (Req 3.2, 3.3),
      and returns the number of records written (Req 3.1, 5.3, 5.4).
    * A write failure propagates (raises) so the caller skips ``job.commit`` and
      the bookmark is not advanced (Req 3.5).
    """
    n = curated_df.count()
    if n == 0:
        return 0                                        # Property 8 / Req 6.2

    (curated_df.write
               .mode("append")                          # Req 3.2 preserve prior output
               .partitionBy(partition_key)              # Req 3.3 partition by region
               .parquet(target_path))                   # Parquet curated format
    return n


# ---------------------------------------------------------------------------
# 6. Reconciliation / latest-state view (Req 8.2, 8.3, 8.4)
# ---------------------------------------------------------------------------

def _order_ts_comparable(order_ts):
    """Return a comparable ``datetime`` for an ``order_ts`` value.

    Accepts either a ``datetime`` (as produced by ``transform_valid``) or an
    ISO 8601 UTC string (as landed in the raw source). Strings are parsed via
    ``_parse_ts``. Any value that cannot be interpreted as a timestamp sorts
    lowest so it can never spuriously win a reconciliation contest. The result
    is always a timezone-aware UTC ``datetime`` so comparisons are total and
    never mix naive/aware or datetime/str operands (Req 8.2).
    """
    if isinstance(order_ts, datetime):
        # Normalize to an aware UTC datetime for a total ordering.
        if order_ts.tzinfo is None:
            return order_ts.replace(tzinfo=timezone.utc)
        return order_ts.astimezone(timezone.utc)
    parsed = _parse_ts(order_ts)
    if parsed is not None:
        return parsed
    # Unparseable / missing timestamp sorts lowest (loses every contest).
    return datetime.min.replace(tzinfo=timezone.utc)


def _reconcile_key(record):
    """Selection key for reconciliation: ``(order_ts_comparable, status)``.

    Primary component is the comparable ``order_ts`` (max wins, Req 8.2); the
    tie-break is the lexicographically-sorted ``status`` (highest wins, so
    ``SHIPPED`` > ``PLACED`` > ``CANCELLED``, Req 8.3). ``status`` is coerced to
    a string so a ``None``/absent status never raises during comparison.
    """
    status = record.get("status")
    status_key = status if isinstance(status, str) else ""
    return (_order_ts_comparable(record.get("order_ts")), status_key)


def dedup_view(records):
    """Collapse ``records`` to exactly one surviving record per ``order_id``.

    Reconciliation / latest-state model (Req 8.2, 8.3, 8.4):

    1. **Primary (Req 8.2):** the record with the maximum ``order_ts`` for an
       ``order_id`` wins. ``order_ts`` may be a ``datetime`` (from
       ``transform_valid``) or an ISO 8601 UTC string (raw); both are compared
       via a normalized UTC ``datetime`` (see ``_order_ts_comparable``).
    2. **Tie-break (Req 8.3):** when ``order_ts`` values are identical, the
       record with the highest lexicographically-sorted ``status`` wins
       (``SHIPPED`` > ``PLACED`` > ``CANCELLED``).
    3. **Full duplicate (Req 8.3):** when ``order_id``, ``order_ts`` and
       ``status`` are all identical, exactly one record is retained and the rest
       discarded.

    The result contains exactly one record per distinct ``order_id`` (Req 8.4)
    and is deterministic: an incumbent is only replaced by a record with a
    strictly greater key, and the survivors are returned sorted by ``order_id``
    so repeated evaluation on the same input yields an identical list (Req 8.4).

    Pure function over a list of record dicts; requires no pyspark.
    """
    survivors = {}
    for record in records:
        oid = record.get("order_id")
        incumbent = survivors.get(oid)
        if incumbent is None or _reconcile_key(record) > _reconcile_key(incumbent):
            survivors[oid] = record
    # Sort by order_id for stable, deterministic output (Req 8.4).
    return [survivors[oid] for oid in sorted(survivors, key=lambda k: str(k))]


# ---------------------------------------------------------------------------
# 2. Bookmark-tracked read (Req 1.1, 1.2, 1.3, 1.4, 1.5)
# ---------------------------------------------------------------------------

def read_incremental(glue_context, source_path, ctx=RAW_READ_CTX):
    """Read only newly-arrived raw JSON-lines files via a bookmark-tracked read.

    Uses ``glue_context.create_dynamic_frame.from_options`` against S3 with the
    stable, module-level ``transformation_ctx`` (``RAW_READ_CTX``) so the
    bookmark key is identical on every run (Req 1.2). AWS Glue's job bookmark
    decides which files are new, so on a run after a prior successful run only
    Order_Records added since then are read (Req 1.3); on the first run with no
    prior bookmark state all files are read (Req 1.5).

    * ``connection_type="s3"`` with ``recurse=True`` reads every JSON-lines file
      beneath ``source_path`` (Req 1.4).
    * ``format="json"`` parses each line as one complete Order_Record (Req 1.4).
    * Returns the resulting ``DynamicFrame`` — empty when no new files exist,
      which AWS Glue handles transparently (Req 1.5).
    * Source access errors propagate (are not caught) so the run terminates
      without advancing the bookmark (Req 1.6).

    No pyspark/awsglue import is required here: the function only calls methods
    on the ``glue_context`` passed in by the runtime orchestrator, keeping the
    module importable without a Spark environment.
    """
    return glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [source_path], "recurse": True},
        format="json",                 # JSON Lines: one Order_Record per line
        transformation_ctx=ctx,        # stable bookmark key across every run
    )


# ---------------------------------------------------------------------------
# 8. Monitoring / run metrics (Req 12.1, 12.2, 12.3)
# ---------------------------------------------------------------------------

def emit_run_metrics(processed, rejects, outcome, run_id, error=None) -> dict:
    """Emit structured run metrics and return them as a dict (Req 12.1-12.3).

    Called by the orchestrator once per run:

    * On success (``outcome == "SUCCESS"``): records the processed-record count
      (including zero) associated with the run id, a completion timestamp (UTC
      ISO 8601, computed at call time), and the rejects summary (Req 12.1, 12.2)
      and logs the metric at ``INFO``.
    * On failure (``outcome == "FAILURE"``): records the run id and the failure
      cause (``error``) and logs the metric at ``ERROR`` (Req 12.3).

    Since CloudWatch/SNS clients are not available in this environment, the
    primary deliverable is a structured, side-effect-light emitter: it builds a
    metric dict and logs it via the stdlib ``logging`` module, then returns the
    dict so the behavior is testable. Publishing to CloudWatch is attempted only
    opportunistically and any absence/failure of ``boto3`` is swallowed.

    This function never raises — monitoring must not crash the job. The entire
    body is wrapped defensively so a metrics/logging error can never mask the
    run's real outcome (Req 12.3).

    Returns the metric dict, which always contains ``run_id``, ``outcome``,
    ``processed``, ``rejects`` and ``completion_ts``; on failure it also contains
    ``error``.
    """
    try:
        completion_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        metric = {
            "run_id": run_id,
            "outcome": outcome,
            "processed": processed,
            "rejects": rejects,
            "completion_ts": completion_ts,
        }
        if outcome == "SUCCESS":
            logger.info("run_metrics %s", metric)
        else:
            # Failure indication carries the run id and the cause (Req 12.3).
            metric["error"] = error
            logger.error("run_metrics %s", metric)

        # Best-effort CloudWatch publish; absence of boto3 never breaks the job.
        try:  # pragma: no cover - depends on optional boto3 / AWS creds
            import boto3

            client = boto3.client("cloudwatch")
            client.put_metric_data(
                Namespace="GlueIncrementalETL",
                MetricData=[{
                    "MetricName": "RecordsProcessed"
                    if outcome == "SUCCESS" else "RunFailure",
                    "Dimensions": [{"Name": "RunId", "Value": str(run_id)}],
                    "Value": float(processed) if outcome == "SUCCESS" else 1.0,
                    "Timestamp": completion_ts,
                }],
            )
        except Exception:  # pragma: no cover - optional publish, never fatal
            pass

        return metric
    except Exception:  # pragma: no cover - monitoring must never crash the job
        # Fall back to a minimal, always-well-formed metric dict.
        fallback = {
            "run_id": run_id,
            "outcome": outcome,
            "processed": processed,
            "rejects": rejects,
            "completion_ts": None,
        }
        if outcome != "SUCCESS":
            fallback["error"] = error
        return fallback


# ---------------------------------------------------------------------------
# 7. Orchestrator (main) — commit only on success (Req 4, 6, 7, 10, 12)
# ---------------------------------------------------------------------------

def _empty_raw_df(spark):
    """Return a well-formed empty raw Spark DataFrame (zero-record path).

    Used when the bookmark-tracked read yields no new files: an empty
    ``DynamicFrame.toDF()`` cannot always infer a schema, so we synthesize an
    empty DataFrame from an empty RDD with an empty ``StructType``. Because the
    frame has zero rows, ``transform_records`` iterates over an empty RDD and
    yields an empty curated DataFrame and a zero-count rejects summary; the
    subsequent ``write_curated`` is a no-op returning 0, and the run still
    commits as SUCCESS with ``processed=0`` (Req 6.2, 6.4). pyspark is imported
    lazily so the module remains importable without a Spark environment.
    """
    from pyspark.sql.types import StructType

    return spark.createDataFrame(spark.sparkContext.emptyRDD(), StructType([]))


def main():
    """Glue runtime entrypoint — orchestrates commit-only-on-success (Req 4).

    Control flow mirrors design.md "Orchestrator — commit only on success":

    1. ``resolve_and_validate_args(sys.argv)`` runs BEFORE ``job.init`` and
       before any read. It fails closed on bad params (Req 10.1, 10.2, 10.3),
       so ``job.init``/read/commit are unreachable when parameters are invalid.
    2. Build ``SparkContext``/``GlueContext``/``spark``/``Job`` and call
       ``job.init(JOB_NAME, args)`` (Req 10.1).
    3. Inside a ``try``: bookmark-tracked read (Req 1) -> transform + validate
       (Req 2, 11) -> partitioned curated write (Req 3), then emit SUCCESS run
       metrics (Req 12.1, 12.2). The zero-record path (no new files) builds an
       empty raw DataFrame so the pipeline still runs, writes nothing, and
       commits SUCCESS with ``processed=0`` (Req 6.4).
    4. On ANY exception: emit FAILURE run metrics with the run id and cause
       (Req 12.3) and re-raise, leaving ``job.commit()`` unreachable so the
       bookmark is not advanced (Req 4.2, 4.4, 6.5, 7.4).
    5. ``job.commit()`` runs exactly once, only after a successful write
       (Req 4.1, 7.1, 7.2).

    The awsglue/pyspark imports are lazy (performed here) so importing this
    module for pure-function tests does not require a Spark environment. The
    orchestration calls the module-level functions by name so tests can
    monkeypatch them to verify the wiring and commit control flow.
    """
    import sys

    # Req 10.1: resolve + validate BEFORE job.init / any read; raises on bad
    # params, making job.init, read, and commit unreachable.
    args = resolve_and_validate_args(sys.argv)

    # Lazy runtime imports (kept inside main so the module imports without them).
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)                       # Req 10.1

    run_id = args["JOB_NAME"] + ":" + RUN_ID

    try:
        raw = read_incremental(glue_context, args["SOURCE_PATH"])          # Req 1
        # Zero-record path: an empty DynamicFrame may not infer a schema, so
        # build an empty raw DataFrame explicitly (Req 6.2, 6.4).
        raw_df = raw.toDF() if raw.count() > 0 else _empty_raw_df(spark)
        curated_df, rejects = transform_records(raw_df)                    # Req 2, 11
        written = write_curated(glue_context, curated_df, args["TARGET_PATH"])  # Req 3
        emit_run_metrics(processed=written, rejects=rejects,
                         outcome="SUCCESS", run_id=run_id)                  # Req 12.1/12.2
    except Exception as e:
        # Req 12.3: record failure with run id + cause; Req 4.2/4.4: propagate
        # so job.commit() below is never reached and the bookmark is not moved.
        emit_run_metrics(processed=0, rejects={}, outcome="FAILURE",
                         run_id=run_id, error=str(e))
        raise

    job.commit()                                           # Req 4.1: only on success


if __name__ == "__main__":
    main()
