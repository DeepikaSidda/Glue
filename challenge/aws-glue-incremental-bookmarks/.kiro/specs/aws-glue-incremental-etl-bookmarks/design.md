# Design Document: AWS Glue Incremental ETL with Job Bookmarks

## Overview

This design describes an AWS Glue (PySpark) ETL job that incrementally processes retail
order-event data landing in Amazon S3. On each run, AWS Glue **job bookmarks** track which
input files have already been consumed by prior successful runs, so only newly-arrived files
are read. The job reads raw order events (JSON Lines) from a configurable S3 source path,
validates them against data-quality rules, transforms valid records into a curated schema,
writes partitioned curated output to a configurable S3 target path, and commits the job so the
bookmark advances. A schedule-based AWS Glue trigger drives periodic runs, and CloudWatch
metrics plus an SNS failure alert provide monitoring.

The design preserves the starter contract in `starter/glue_incremental_job.py`:

- Resolves `JOB_NAME`, `SOURCE_PATH`, `TARGET_PATH` via `getResolvedOptions`.
- Builds `SparkContext` → `GlueContext` → `spark_session`, constructs `Job`, and calls
  `job.init(...)` and `job.commit()`.

New logic (parameter validation, bookmark-tracked read, validation, transformation,
partitioned write, reconciliation view, metrics) is added between `job.init` and `job.commit`,
with `job.commit()` reachable only on a fully successful run.

### Design Principles

- **Bookmarks own incrementality.** The job never scans the full raw prefix to compute a delta
  itself. Glue's file-level bookmark, keyed to a stable `transformation_ctx`, decides which
  files are new. This is the mandated approach (Req 1) and avoids a custom watermark store.
- **Commit is the atomic incremental boundary.** `job.commit()` runs only after a successful
  write. Any earlier failure leaves bookmark state untouched, so the affected files remain
  eligible on the next run (Req 1.6, 4.2, 4.4, 6.5, 7.4).
- **Reject-based validation, not repair.** Records that violate any data-quality rule are
  excluded from curated output, retained intact for inspection, and counted with the rules they
  violated. Valid records are forwarded unchanged except for defined type conversions
  (Req 2.2, 2.4, 2.6, 11.4, 11.5).
- **Append-only curated writes.** Each run appends its output; prior partitions are never
  rewritten or deleted. Reconciliation of updated/late records to "one row per `order_id`" is
  handled at read time by a documented view (Req 3.2, 8.4).

### Requirements Traceability Summary

| Requirement | Addressed in |
|---|---|
| 1. Bookmark-driven incremental read | Architecture, Components (Reader), LLD `read_incremental` |
| 2. Order transformation | Components (Validator/Transformer), Data Models, LLD `transform_records`, Properties 1–3 |
| 3. Curated output write | Components (Writer), Data Models (Partitioning), LLD `write_curated`, Properties 4–5 |
| 4. Job commit & bookmark advancement | Architecture (Execution Flow), LLD `main`, Error Handling |
| 5. Baseline load run | Architecture, Testing Strategy (three-run validation) |
| 6. Zero-record re-run | Architecture, LLD `main`, Testing Strategy, Property 8 |
| 7. Incremental run after new data | Architecture, Testing Strategy, Property 8 |
| 8. Updated / late-arriving records | Data Models (Reconciliation), LLD `dedup_view`, Property 6 |
| 9. Scheduled execution | Architecture (Scheduler), Operations |
| 10. Job configuration parameters | Components (Param Resolver), LLD `resolve_and_validate_args`, Property 7 |
| 11. Data quality validation | Components (Validator), Data Models (Validity rules), Properties 1–3 |
| 12. Monitoring and alerting | Architecture (Observability), Components (Monitoring), Error Handling |
| 13. Documentation deliverables | Documentation Deliverables section |

## Architecture

### System Context

```mermaid
flowchart LR
    subgraph Producers
        P[Order event producers]
    end
    subgraph S3RAW[S3 Raw bucket]
        RAW[("raw/orders/*.json
JSON Lines")]
    end
    subgraph GLUE[AWS Glue]
        TRIG[Schedule Trigger
fixed cadence 1-24h]
        JOB[Glue Job
glue_incremental_job.py
bookmarks ENABLED]
        BM[(Job Bookmark State)]
    end
    subgraph S3CUR[S3 Curated bucket]
        CUR[("curated/orders/
partitioned Parquet")]
    end
    subgraph OBS[Observability]
        CW[CloudWatch Metrics/Logs]
        SNS[SNS Alert topic]
    end

    P -->|PUT JSON Lines| RAW
    TRIG -->|start on cadence| JOB
    RAW -->|bookmark-tracked read
transformation_ctx| JOB
    JOB <-->|read / commit| BM
    JOB -->|append partitioned write| CUR
    JOB -->|metrics / logs| CW
    CW -->|on failure| SNS
```

### Execution Flow (single run)

```mermaid
sequenceDiagram
    participant T as Scheduler (Trigger)
    participant J as Glue Job
    participant A as Param Resolver
    participant R as Reader (bookmark)
    participant V as Validator
    participant X as Transformer
    participant W as Writer
    participant B as Bookmark State
    participant M as Monitoring

    T->>J: start run (MaxConcurrentRuns = 1)
    J->>A: resolve JOB_NAME, SOURCE_PATH, TARGET_PATH
    alt missing / empty / malformed param
        A-->>J: raise ValueError (names offending param)
        J-->>M: emit FAILURE + cause
        J-->>T: FAIL (no job.init data work, no commit, bookmark unchanged)
    else valid
        A-->>J: args ok
        J->>J: job.init(JOB_NAME, args)
        J->>R: create_dynamic_frame(transformation_ctx="orders_raw_read")
        R->>B: read committed bookmark
        B-->>R: last processed file state
        R-->>J: DynamicFrame of NEW files only
        alt zero new records
            J->>W: write skipped (empty)
            J->>B: job.commit() (state unchanged, 0 processed)
            J->>M: emit SUCCESS, processed = 0
            J-->>T: SUCCESS (0 records)
        else new records present
            J->>V: validate against DQ rules
            V-->>J: valid records + rejected records/counts
            J->>X: map valid records to curated schema
            X-->>J: curated DataFrame
            J->>W: append partitioned write to TARGET_PATH
            alt write fails
                W-->>J: raise
                J->>M: emit FAILURE + cause
                J-->>T: FAIL (no job.commit, bookmark unchanged)
            else write ok
                W-->>J: write complete
                J->>B: job.commit() (advance bookmark)
                J->>M: emit SUCCESS, processed = N
                J-->>T: SUCCESS (N records)
            end
        end
    end
```

### Key Architectural Decisions

1. **File-level bookmarks decide newness (Req 1).** The read uses
   `create_dynamic_frame.from_options` with a **stable** `transformation_ctx` whose identifier
   is a module constant so its value is identical across every run (Req 1.2). Glue persists
   per-`transformation_ctx` bookmark state and advances it on `job.commit()`.

2. **Commit only on success (Req 4).** `job.commit()` is placed after a successful write inside
   the orchestrator; any exception during read, validation, transform, or write propagates and
   makes `job.commit()` unreachable. This yields at-least-once file processing and prevents
   partial bookmark advancement (Req 4.2, 4.4).

3. **Zero-record runs still commit (Req 6).** When the bookmark yields no new files, the job
   skips the write and commits, ending SUCCESS with a processed count of exactly zero. The
   commit does not change stored bookmark state materially and the curated dataset is untouched
   (Req 6.2, 6.3, 6.4).

4. **Append-only curated writes with read-time reconciliation (Req 3, 8).** Updated versions of
   an order (e.g., O-1002 `PLACED` → `SHIPPED`) arrive as new incremental records and are
   appended. Collapsing to one current row per `order_id` is performed by a documented
   "latest-state" view/query at read time, so history is preserved and no partition is rewritten
   (Req 3.2, 8.4).

5. **Single scheduled trigger, no overlap (Req 9).** A Glue schedule trigger starts the job on a
   fixed cadence; the job's `MaxConcurrentRuns = 1` causes a trigger that fires during an
   in-progress run to be skipped and recorded (Req 9.3).

## Components and Interfaces

The job is decomposed into pure functions around thin Glue I/O wrappers, so validation,
transformation, partition assignment, and reconciliation logic can be property-tested without a
Spark cluster.

### 1. Parameter Resolver
- **Responsibility:** Resolve and validate `JOB_NAME`, `SOURCE_PATH`, `TARGET_PATH` before any
  data processing (Req 10.1, 10.2, 10.3, 10.4).
- **Interface:** `resolve_and_validate_args(argv) -> dict`
- **Behavior:** A missing or empty (blank-after-trim) required param raises before `job.init`
  and before any read, naming every offending parameter. A path param that is not a well-formed
  `s3://bucket/key` reference raises, naming the invalid param and the expected format. Resolved
  values are used verbatim for the run.

### 2. Bookmark-Tracked Reader
- **Responsibility:** Read only newly-arrived raw files using a stable `transformation_ctx`
  (Req 1.1, 1.3, 1.4, 1.5).
- **Interface:** `read_incremental(glue_context, source_path, ctx="orders_raw_read") -> DynamicFrame`
- **Behavior:** Uses `create_dynamic_frame.from_options` with `format="json"` (JSON Lines) and
  the constant `transformation_ctx`. Returns an empty frame when no new files exist. A source
  access error propagates so the run terminates without commit.

### 3. Data-Quality Validator
- **Responsibility:** Evaluate each record against DQ rules and split valid from rejected
  (Req 11.1–11.5, 2.2, 2.4, 2.6, 5.7).
- **Interface:** `validate_record(row) -> list[str]`  (returns the list of violated rule ids;
  empty list means valid)
- **Behavior:** Verifies required-field presence/non-null, trimmed length ≥ 1 for
  `order_id`/`customer_id`/`order_ts`, `status` in the case-sensitive enum, `order_ts` ISO 8601,
  and `amount` castable and in range. Rejected records are retained complete with their violated
  rule ids; valid records pass through unchanged.

### 4. Transformer
- **Responsibility:** Map valid records to the curated schema, applying only the defined type
  conversions (Req 2.1, 2.3, 2.5, 2.7).
- **Interface:** `transform_valid(row) -> dict`
- **Behavior:** Parses `order_ts` to a UTC timestamp, casts `amount` to a bounded double, and
  passes every other field through unchanged. Derives the partition value from `region`.

### 5. Curated Writer
- **Responsibility:** Append partitioned curated output (Req 3.1–3.4, 4.1).
- **Interface:** `write_curated(glue_context, curated_df, target_path, partition_key="partition_region") -> int`
- **Behavior:** Writes Parquet in append mode partitioned by the derived key; a no-op returning
  0 when the frame is empty (Req 6.2). A write failure raises so commit is skipped (Req 3.5).

### 6. Orchestrator (`main`)
- **Responsibility:** Wire components, enforce commit-only-on-success, and emit run metrics
  (Req 4, 6, 7, 12).
- **Interface:** `main()`

### 7. Reconciliation View (downstream / documented)
- **Responsibility:** Define how consumers collapse multiple records for one `order_id` to the
  current version (Req 8.2–8.5). Provided as a documented Athena/Spark query plus a testable
  reference function `dedup_view`.

### 8. Monitoring Component
- **Responsibility:** Record processed-record count (including zero) with run id and completion
  timestamp, and emit a failure alert within 60 seconds on failure (Req 12.1–12.3).
- **Interface:** `emit_run_metrics(processed, rejects, outcome, run_id, error=None)`

## Data Models

### Raw_Source (input) — `SOURCE_PATH`
- **Location:** `s3://<raw-bucket>/raw/orders/` (value supplied via `SOURCE_PATH`).
- **Format:** JSON Lines — one complete JSON object per line, UTF-8 (Req 1.4). Confirmed by the
  starter batches `orders_batch_1.json` and `orders_batch_2.json`.
- **Arrival behavior:** New immutable files are added over time. Updates arrive as new files
  containing a record whose `order_id` already exists (e.g., O-1002 changing `PLACED` →
  `SHIPPED` with a later `order_ts`).

**Raw record schema (as landed):**

| Field | Type | Notes |
|---|---|---|
| order_id | string | business key |
| customer_id | string | |
| order_ts | string | ISO 8601 UTC, e.g. `2026-01-10T10:15:00Z` |
| amount | number | e.g. `249.50` |
| status | string | expected one of PLACED, CANCELLED, SHIPPED |
| region | string | e.g. `south`, `west`, `north` |

### Curated_Target (output) — `TARGET_PATH`
- **Location:** `s3://<curated-bucket>/curated/orders/` (value supplied via `TARGET_PATH`).
- **Format:** **Parquet** (columnar, compressed, splittable). Curated data is query-facing
  (Athena/Spark) and benefits from columnar scans and predicate pushdown, especially with
  region partition pruning.
- **Write mode:** Append; prior run output is preserved unchanged (Req 3.2).

**Curated record schema:**

| Field | Type | Constraint | Source of value |
|---|---|---|---|
| order_id | string | non-null, trimmed length ≥ 1 | passthrough (Req 2.7) |
| customer_id | string | non-null, trimmed length ≥ 1 | passthrough |
| order_ts | timestamp | valid ISO 8601 UTC | parsed from raw string (Req 2.3) |
| amount | double | 0.00 ≤ amount ≤ 999,999,999.99 | cast from raw (Req 2.5) |
| status | string | ∈ {PLACED, CANCELLED, SHIPPED} | validated (Req 11.2) |
| region | string | may be empty | passthrough |
| partition_region | string | region value or `__unknown__` | derived (Req 3.4) |
| ingest_run_id | string | audit | Glue run id / run timestamp |

### Partitioning Strategy (Req 3.3, 3.4)

**Chosen partition key: `region`.**

Rationale:
- The retail analytics team's dominant query filter is geographic region (regional sales
  dashboards, per-region reconciliation), so partitioning by `region` lets those queries prune
  to a single partition.
- `region` is low-to-moderate cardinality and stable, avoiding the small-files explosion that a
  per-timestamp key would cause on small incremental batches and the skew of `status` (heavily
  weighted to `PLACED`).

**Default partition (Req 3.4):** A record whose `region` value is present but **empty** is
written to the single designated default partition `partition_region=__unknown__`. (A record
whose `region` field is **absent or null** is rejected by validation under Req 2.2, so it never
reaches the writer — see Validity rules below.)

Curated S3 layout:
```
curated/orders/
  partition_region=south/part-*.parquet
  partition_region=west/part-*.parquet
  partition_region=north/part-*.parquet
  partition_region=__unknown__/part-*.parquet
```

### Validity & Rejection Rules (Req 2, 11)

Validation is **reject-based**: a record that violates any rule is excluded from curated output,
retained intact, and its violated rule ids are recorded; a valid record is forwarded unchanged
except for the defined type conversions (Req 11.4, 11.5, 2.7).

A record is **rejected** when any of the following hold:

| Rule id | Condition causing rejection | Requirement |
|---|---|---|
| `missing_field` | any of the six fields is absent or null | 2.2 |
| `blank_key` | `order_id`, `customer_id`, or `order_ts` has trimmed length < 1 | 11.1 |
| `bad_timestamp` | `order_ts` is not a valid ISO 8601 UTC timestamp | 2.4, 11.3 |
| `bad_amount` | `amount` is not castable to double, or is outside [0.00, 999,999,999.99] | 2.6 |
| `bad_status` | `status` is not exactly one of PLACED / CANCELLED / SHIPPED (case-sensitive) | 11.2 |

Notes:
- **Empty vs null `region`:** a null/absent `region` is rejected (`missing_field`, Req 2.2); a
  present-but-empty `region` is valid and routed to the default partition (Req 3.4).
- Rejected-record counts (per rule and total) are recorded in run output and metrics
  (Req 5.7, 11.4, 12.1). Processing of the remaining records continues (Req 5.7).

**Type conversions applied to valid records (Req 2.7):** only `order_ts` (string → UTC
timestamp) and `amount` (raw → bounded double). All other fields are preserved unchanged.

### Reconciliation / Latest-State Model (Req 8)

Curated storage is append-only, so a given `order_id` may appear in multiple files over time.
The **surviving (current) record** for an `order_id` is selected as follows:

1. **Primary rule (Req 8.2):** the record with the **maximum `order_ts`** for that `order_id`
   wins.
2. **Tie-break on identical `order_ts` (Req 8.3):** the record with the **highest
   lexicographically-sorted `status`** value wins (`SHIPPED` > `PLACED` > `CANCELLED`).
3. **Full duplicate (Req 8.3):** if `order_id`, `order_ts`, and `status` are all identical,
   exactly one record is retained and the remaining duplicates are discarded.

Result (Req 8.4): the reconciled output contains exactly one record per `order_id`. This is
exposed to consumers as a documented latest-state view/query and mirrored by the `dedup_view`
reference function for testing. Example: O-1002 `PLACED` at `10:35` then `SHIPPED` at `12:50`
reconciles to the `SHIPPED` record (Req 8.5).

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions
of a system — essentially, a formal statement about what the system should do. Properties serve
as the bridge between human-readable specifications and machine-verifiable correctness
guarantees.*

The properties below target the **pure logic layer** — parameter/path validation, data-quality
validation and rejection reporting, field mapping and type conversion, partition-value
derivation, output cardinality, and reconciliation. These functions operate on plain
dicts/lists and can be exercised with generated inputs without a live Glue/S3 environment.
Bookmark semantics (Req 1.3, 1.5, 1.6, 4.3, 4.4), S3 append/immutability (Req 3.2), scheduler
behavior (Req 9), and metric/alert emission (Req 12) exercise external services whose behavior
does not vary meaningfully with input; those are verified by integration/example tests (see
Testing Strategy), not property tests.

### Property 1: Valid records are preserved into the curated schema

*For any* raw Order_Record that satisfies every data-quality rule, the transformation SHALL emit
exactly one curated record in which `order_id`, `customer_id`, `status`, and `region` equal
their input values unchanged, `order_ts` equals the timestamp parsed from the source ISO 8601
UTC instant, and `amount` equals the double cast from the source value; no field other than
`order_ts` and `amount` is altered.

**Validates: Requirements 2.1, 2.3, 2.5, 2.7, 11.5**

### Property 2: Records violating any data-quality rule are rejected and reported while valid records are retained

*For any* batch of raw records, every record that (a) is missing or null in any of the six
fields, (b) has `order_id`, `customer_id`, or `order_ts` with trimmed length < 1, (c) has an
`order_ts` that is not a valid ISO 8601 UTC timestamp, (d) has an `amount` that is not castable
to double or is outside [0.00, 999,999,999.99], or (e) has a `status` not exactly equal to
PLACED, CANCELLED, or SHIPPED, SHALL be excluded from the curated output, retained intact, and
recorded with every rule id it violated; every record satisfying all rules SHALL be retained;
and the transformation SHALL complete without raising.

**Validates: Requirements 2.2, 2.4, 2.6, 5.7, 11.1, 11.2, 11.3, 11.4**

### Property 3: Amount range validation honors the inclusive bounds

*For any* numeric `amount` value, the amount validity predicate SHALL accept the value if and
only if it is greater than or equal to 0.00 and less than or equal to 999,999,999.99; the exact
boundary values 0.00 and 999,999,999.99 SHALL be accepted, and any value below 0.00 or above
999,999,999.99 SHALL be rejected.

**Validates: Requirements 2.5, 2.6**

### Property 4: Partition value derivation

*For any* record, the derived partition value SHALL equal the record's `region` when `region` is
a non-empty string, and SHALL equal the single default value `__unknown__` when `region` is an
empty string.

**Validates: Requirements 3.4**

### Property 5: Exactly one curated output record per valid transformed record

*For any* batch of raw records, the number of curated output records produced SHALL equal the
number of records in the batch that satisfy every data-quality rule.

**Validates: Requirements 3.1, 5.3, 5.4**

### Property 6: Reconciliation selects one deterministic current record per order_id

*For any* multiset of curated records, `dedup_view` SHALL return exactly one surviving record per
distinct `order_id`; the survivor SHALL be the record with the maximum `order_ts` for that
`order_id`; when two or more records share the same `order_id` and identical `order_ts`, the
survivor SHALL be the one with the highest lexicographically-sorted `status`; and when
`order_id`, `order_ts`, and `status` are all identical, exactly one record SHALL be retained, so
repeated evaluation on the same input yields the same result.

**Validates: Requirements 8.2, 8.3, 8.4**

### Property 7: Parameter and path validation fails closed before any processing

*For any* argument set in which one or more of `JOB_NAME`, `SOURCE_PATH`, or `TARGET_PATH` is
missing, empty, or blank-after-trim, or in which a path parameter is not a well-formed
`s3://bucket/key` reference, `resolve_and_validate_args` SHALL raise an error that names every
offending parameter, and no source read and no bookmark commit SHALL occur.

**Validates: Requirements 10.2, 10.3**

### Property 8: Empty input produces empty output with no curated write

*For any* empty set of newly-arrived records, the transformation SHALL produce zero curated
records and the writer SHALL NOT write any new curated output.

**Validates: Requirements 6.2, 6.3, 7.3**

## Transformation Logic (Ordered Steps)

The transformation applied to Order_Records between `SOURCE_PATH` and `TARGET_PATH`, in order
(Req 13.3):

1. **Resolve & validate parameters** — resolve `JOB_NAME`, `SOURCE_PATH`, `TARGET_PATH`; fail
   closed on missing/empty/malformed values before any data processing (Req 10).
2. **Bookmark-tracked read** — read only newly-arrived JSON-lines files from `SOURCE_PATH` via
   `create_dynamic_frame.from_options` with the stable `transformation_ctx` (Req 1).
3. **Data-quality validation** — evaluate each record against the DQ rules; split into valid and
   rejected sets, retaining rejected records with their violated rule ids and counts (Req 2.2,
   2.4, 2.6, 5.7, 11).
4. **Type conversion** — for valid records, parse `order_ts` to a UTC timestamp and cast
   `amount` to a bounded double (Req 2.3, 2.5).
5. **Field mapping / passthrough** — map the six fields to the curated schema, preserving all
   non-converted values unchanged and stamping `ingest_run_id` (Req 2.1, 2.7).
6. **Partition-value derivation** — derive `partition_region` from `region`, routing empty
   values to `__unknown__` (Req 3.4).
7. **Partitioned append write** — append the curated DataFrame to `TARGET_PATH` as Parquet
   partitioned by `partition_region` (Req 3.1–3.4).
8. **Commit** — call `job.commit()` exactly once on success to advance the bookmark (Req 4).
9. **Reconciliation (read time)** — consumers apply `dedup_view` to obtain one current record
   per `order_id` (Req 8).

## Low-Level Design

The starter control flow (`getResolvedOptions` → `SparkContext`/`GlueContext` → `Job` →
`job.init` → `job.commit`) is preserved; new logic is added between `job.init` and `job.commit`.
Pure helpers are factored out so property tests can call them directly with generated inputs,
independent of Spark.

### Module layout

```
starter/glue_incremental_job.py     # orchestrator (main) — preserves starter contract
  ├─ resolve_and_validate_args()    # Req 10, 1.2
  ├─ read_incremental()             # Req 1 (bookmark-tracked read)
  ├─ validate_record()              # Req 2.2/2.4/2.6, 11 (pure, per-record)
  ├─ transform_valid()              # Req 2.1/2.3/2.5/2.7 (pure, per-record)
  ├─ partition_value()              # Req 3.4 (pure)
  ├─ write_curated()                # Req 3 (partitioned append)
  ├─ dedup_view()                   # Req 8 (documented/testable read-time view)
  └─ emit_run_metrics()             # Req 12
```

### 1. Parameter resolution (Req 10, 1.2)

```python
REQUIRED_PARAMS = ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"]
PATH_PARAMS = ["SOURCE_PATH", "TARGET_PATH"]
S3_URI = re.compile(r"^s3://[a-z0-9.\-]{3,63}/.+$")

def _is_valid_s3_uri(value: str) -> bool:
    return bool(S3_URI.match(value.strip()))

def resolve_and_validate_args(argv) -> dict:
    """Resolve/validate params BEFORE job.init or any read. Raises ValueError naming
    every offending parameter. (Req 10.2, 10.3)"""
    args = getResolvedOptions(argv, REQUIRED_PARAMS)
    missing = [p for p in REQUIRED_PARAMS
               if args.get(p) is None or str(args[p]).strip() == ""]
    if missing:
        raise ValueError(f"Missing or empty required parameter(s): {', '.join(missing)}")
    bad_paths = [p for p in PATH_PARAMS if not _is_valid_s3_uri(args[p])]
    if bad_paths:
        raise ValueError(
            f"Invalid path parameter(s) {', '.join(bad_paths)}; expected s3://bucket/key")
    return args
```

### 2. Bookmark-tracked read (Req 1.1, 1.3, 1.4, 1.5)

```python
RAW_READ_CTX = "orders_raw_read"   # STABLE across all runs (Req 1.2)

def read_incremental(glue_context, source_path, ctx=RAW_READ_CTX):
    """Bookmark-tracked read of only newly-arrived JSON-lines files. Returns a DynamicFrame;
    empty when no new files. Access errors propagate (no commit)."""
    return glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [source_path], "recurse": True},
        format="json",                 # JSON Lines
        transformation_ctx=ctx,        # ties bookmark state to this read
    )
```

Job bookmarks are enabled at the job level (`--job-bookmark-option job-bookmark-enable`);
`job.init(JOB_NAME, args)` + `job.commit()` persist/advance state. The constant `ctx` guarantees
an identical bookmark key on every run (Req 1.2). Glue determines file newness, satisfying
Req 1.3/1.4/1.5 without custom code.

### 3. Validation & transformation (Req 2, 11, 3.4)

```python
VALID_STATUS = {"PLACED", "CANCELLED", "SHIPPED"}   # case-sensitive (Req 11.2)
DEFAULT_PARTITION = "__unknown__"
AMOUNT_MIN, AMOUNT_MAX = 0.00, 999_999_999.99
KEY_FIELDS = ("order_id", "customer_id", "order_ts")
ALL_FIELDS = ("order_id", "customer_id", "order_ts", "amount", "status", "region")

def _parse_ts(raw):
    """Return datetime for a valid ISO 8601 UTC string, else None."""
    ...

def _amount_in_range(x) -> bool:      # Req 2.5, 2.6 (Property 3)
    return isinstance(x, (int, float)) and AMOUNT_MIN <= float(x) <= AMOUNT_MAX

def validate_record(row) -> list[str]:
    """Return the list of violated rule ids ([] means valid). (Req 2.2/2.4/2.6, 11)"""
    violations = []
    for f in ALL_FIELDS:                                   # Req 2.2
        if f not in row or row[f] is None:
            violations.append(f"missing_field:{f}")
    for f in KEY_FIELDS:                                   # Req 11.1
        v = row.get(f)
        if v is not None and str(v).strip() == "":
            violations.append(f"blank_key:{f}")
    if _parse_ts(row.get("order_ts")) is None:             # Req 2.4, 11.3
        violations.append("bad_timestamp")
    amt = _try_float(row.get("amount"))
    if amt is None or not _amount_in_range(amt):           # Req 2.6
        violations.append("bad_amount")
    if row.get("status") not in VALID_STATUS:              # Req 11.2
        violations.append("bad_status")
    return _dedupe_preserving_order(violations)

def partition_value(region) -> str:                        # Req 3.4 (Property 4)
    return region if (region is not None and str(region) != "") else DEFAULT_PARTITION

def transform_valid(row) -> dict:
    """Map a VALID record to the curated schema; only order_ts/amount converted. (Req 2.7)"""
    return {
        "order_id": row["order_id"],
        "customer_id": row["customer_id"],
        "order_ts": _parse_ts(row["order_ts"]),            # Req 2.3
        "amount": float(row["amount"]),                    # Req 2.5
        "status": row["status"],
        "region": row["region"],
        "partition_region": partition_value(row["region"]),# Req 3.4
        "ingest_run_id": RUN_ID,
    }
```

Batch application over Spark rows:

```python
def transform_records(df):
    """Returns (curated_df, rejects). Never raises on bad records. (Req 5.7, 11.4)"""
    tagged = df.rdd.map(lambda r: (validate_record(r.asDict()), r.asDict()))
    valid = tagged.filter(lambda t: len(t[0]) == 0).map(lambda t: transform_valid(t[1]))
    rejects = tagged.filter(lambda t: len(t[0]) > 0)            # retained intact (Req 11.4)
    reject_counts = (rejects.flatMap(lambda t: t[0])
                            .map(lambda rule: (rule, 1)).reduceByKey(add).collectAsMap())
    return to_dataframe(valid), {"total": rejects.count(), "by_rule": reject_counts}
```

### 4. Curated write (Req 3)

```python
PARTITION_KEY = "partition_region"

def write_curated(glue_context, curated_df, target_path, partition_key=PARTITION_KEY) -> int:
    """Append partitioned Parquet. No-op on empty input (Req 6.2). Raises on write failure so
    the caller skips job.commit (Req 3.5)."""
    n = curated_df.count()
    if n == 0:
        return 0                                       # Property 8 / Req 6.2
    (curated_df.write
               .mode("append")                         # Req 3.2 preserve prior output
               .partitionBy(partition_key)             # Req 3.3 partition by region
               .parquet(target_path))                  # Parquet curated format
    return n
```

### 5. Orchestrator — commit only on success (Req 4, 6, 7, 12)

```python
def main():
    args = resolve_and_validate_args(sys.argv)         # Req 10 (raises before init)
    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)                   # Req 10.1
    run_id = args["JOB_NAME"] + ":" + RUN_ID

    try:
        raw = read_incremental(glue_context, args["SOURCE_PATH"])          # Req 1
        raw_df = raw.toDF() if raw.count() > 0 else empty_raw_df(spark)
        curated_df, rejects = transform_records(raw_df)                    # Req 2, 11
        written = write_curated(glue_context, curated_df, args["TARGET_PATH"])  # Req 3
        emit_run_metrics(processed=written, rejects=rejects,
                         outcome="SUCCESS", run_id=run_id)                  # Req 12.1/12.2
    except Exception as e:
        emit_run_metrics(processed=0, rejects={}, outcome="FAILURE",
                         run_id=run_id, error=str(e))                      # Req 12.3
        raise                                          # Req 4.2/4.4: propagate, do NOT commit

    job.commit()                                       # Req 4.1: only reached on success

if __name__ == "__main__":
    main()
```

The `try/except ... raise` guarantees `job.commit()` is unreachable on any failure, so bookmark
state is not advanced (Req 4.2, 4.4, 6.5, 7.4). On a zero-record run the write is a no-op and
`job.commit()` is reached, ending SUCCESS with processed = 0 (Req 6.4).

### 6. Reconciliation view — read-time latest-state (Req 8)

```python
def dedup_view(records):
    """Collapse to one surviving record per order_id. (Req 8.2, 8.3, 8.4)
    Survivor = max order_ts; tie -> highest lexicographic status; full duplicate -> keep one."""
    def sort_key(r):
        return (r["order_ts"], r["status"])            # order_ts primary, status tie-break
    survivors = {}
    for r in records:
        oid = r["order_id"]
        if oid not in survivors or sort_key(r) > sort_key(survivors[oid]):
            survivors[oid] = r
    return list(survivors.values())
```

Equivalent Athena/Spark SQL for consumers:

```sql
SELECT * FROM (
  SELECT o.*,
         ROW_NUMBER() OVER (
           PARTITION BY order_id
           ORDER BY order_ts DESC, status DESC
         ) AS rn
  FROM curated_orders o
) WHERE rn = 1;
```

## Error Handling

| Condition | Handling | Requirement |
|---|---|---|
| Missing/empty `JOB_NAME`/`SOURCE_PATH`/`TARGET_PATH` | `resolve_and_validate_args` raises before `job.init`; names every offender; no read, no commit | 10.2 |
| Malformed `s3://` path param | Raise before read naming the param and expected format | 10.3 |
| Source inaccessible | Glue read raises; exception propagates; no commit | 1.6 |
| Any field absent/null | Reject record, record `missing_field:<f>`, continue | 2.2 |
| `order_id`/`customer_id`/`order_ts` blank after trim | Reject, record `blank_key:<f>`, continue | 11.1 |
| Unparseable `order_ts` | Reject, record `bad_timestamp`, continue | 2.4, 11.3 |
| `amount` non-numeric or out of [0, 999,999,999.99] | Reject, record `bad_amount`, continue | 2.6 |
| `status` not in enum (case-sensitive) | Reject, record `bad_status`, continue | 11.2 |
| Empty (present) `region` | Route to `partition_region=__unknown__`, keep record | 3.4 |
| Malformed record in batch | Exclude, retain intact, count rejected, continue | 5.7, 11.4 |
| Zero new files | Transform empty, skip write, still `job.commit` (state unchanged) | 6.2, 6.4 |
| Curated write failure | Exception propagates; `job.commit` skipped; prior data intact | 3.5, 7.4 |
| Any pre-commit failure | Emit FAILURE metric/alert, re-raise; bookmark unchanged | 4.2, 4.4, 12.3 |
| Commit operation failure | Job fails; bookmark retains prior position; error surfaced | 4.5 |
| Overlapping scheduled run | `MaxConcurrentRuns = 1` skips the new trigger and records the skip | 9.3 |

Failures are logged to CloudWatch; a failure metric drives an SNS alert within 60 seconds
(Req 12.3).

## Operations: Scheduling & Monitoring (Req 9, 12)

**Scheduler (Req 9):**
- **Trigger type:** an AWS Glue **schedule trigger** (cron-based) that starts the Glue job.
- **Cadence:** a fixed interval within the allowed 1–24 hour range; the reference configuration
  uses **hourly** (`cron(0 * * * ? *)`). (Req 9.1)
- **Parameters passed:** the trigger starts the job with the configured `--SOURCE_PATH` and
  `--TARGET_PATH` (and `--JOB_NAME`) arguments (Req 9.2).
- **No overlap:** the job's `MaxConcurrentRuns = 1`; a trigger that fires while a run is in
  progress is skipped and the skip is recorded (Req 9.3).
- **Start-failure:** a failed start is recorded against the failing trigger without altering the
  configured cadence for subsequent triggers (Req 9.4).

**Monitoring (Req 12):**
- On successful completion, `emit_run_metrics` publishes the processed-record count (including
  zero) to CloudWatch, dimensioned by run identifier and run completion timestamp
  (Req 12.1, 12.2).
- On failure, a CloudWatch alarm on the job's failure metric triggers an SNS notification within
  60 seconds, identifying the failed run and its cause (Req 12.3).

## Testing Strategy

A dual approach is used: **property-based tests** for the pure logic layer and
**example/integration tests** for Glue/S3/scheduler/monitoring behavior.

### Property-Based Tests

- **Library:** `hypothesis` (Python) driving the pure helpers and the record-level
  validation/transformation/dedup logic. Spark is not required — these functions operate on
  plain dicts/lists, so they run fast in-process.
- **Iterations:** minimum **100** per property.
- **Tagging:** each test is tagged
  `# Feature: aws-glue-incremental-etl-bookmarks, Property {n}: {property text}`.
- **Coverage:** one property-based test per correctness property:
  - Property 1 → valid records preserved into curated schema (fields unchanged; `order_ts`
    parsed to equal instant; `amount` cast equal).
  - Property 2 → records violating any DQ rule excluded, retained, and reported; valid retained;
    no raise.
  - Property 3 → amount range predicate honors inclusive bounds (0.00 and 999,999,999.99
    accepted; just-outside rejected).
  - Property 4 → partition value derivation (empty region → `__unknown__`; else region).
  - Property 5 → output cardinality equals count of valid records.
  - Property 6 → reconciliation: one survivor per `order_id`, max `order_ts`, status tie-break,
    full-duplicate collapse, deterministic.
  - Property 7 → parameter/path validation fails closed and names offenders.
  - Property 8 → empty input → empty output, no write (asserted via a stub writer).

Generators produce: valid records; records missing/nulling each field; blank/whitespace keys;
unparseable `order_ts` strings; non-numeric and boundary/out-of-range `amount`; case-variant and
out-of-enum `status`; empty vs non-empty `region`; non-ASCII/edge strings; and multisets with
duplicate `order_id`s including identical-`order_ts` ties and full duplicates. These cover the
edge-case criteria (empty/whitespace, encoding, boundaries) drawn from the requirements.

### Example / Unit Tests

- **Commit control flow:** inject a writer/transform exception; assert `job.commit` is **not**
  called (Req 4.2, 6.5, 7.4). Assert `job.commit` **is** called exactly once on success,
  including the zero-record path (Req 4.1, 6.4).
- **Starter-contract:** the three params are resolved before any read and `job.init`/
  `job.commit` are invoked in order (Req 10.1, 10.4).
- **Reconciliation example:** O-1002 `PLACED` then `SHIPPED`-later reconciles to `SHIPPED`
  (Req 8.5).
- **Config smoke tests:** read uses the constant `transformation_ctx` (Req 1.2); job bookmarks
  enabled (Req 1.1); writer uses Parquet partitioned by region (Req 3.3); job
  `MaxConcurrentRuns == 1` (Req 9.3); trigger schedule within 1–24h (Req 9.1).

### Integration / Three-Run Validation (Req 5, 6, 7)

Executed against a real (or moto/LocalStack-mocked) S3 + Glue job with bookmarks enabled. The
run-by-run evidence is captured in `docs/validation.md`:

| Run | Raw input change | Expected processed | Expected curated effect |
|---|---|---|---|
| Run 1 (baseline) | `orders_batch_1.json` present (O-1001, O-1002, O-1003), no prior bookmark | exactly 3 | 3 curated records written |
| Run 2 (zero-record re-run) | no new files since Run 1 | exactly 0 | curated unchanged; bookmark unchanged; SUCCESS |
| Run 3 (incremental) | add `orders_batch_2.json` (O-1004, O-1005, updated O-1002) | exactly 3 (new files only) | 3 appended; latest-state view shows O-1002 = SHIPPED |

Each run records input change, processed count, and evidence that only the incremental subset
was processed (Req 5, 6, 7). Failure/monitoring integration tests cover commit-failure bookmark
retention (Req 4.5), append immutability (Req 3.2), scheduler overlap/skip (Req 9.3), and
failure-alert emission within 60s (Req 12.3).

## Documentation Deliverables (Req 13)

1. **`docs/design.md`** — populated from this design with non-empty sections for:
   - Raw_Source definition — location and JSON-lines format (Req 13.1; see Data Models →
     Raw_Source).
   - Curated_Target definition — location and Parquet output format (Req 13.2; see Data Models →
     Curated_Target).
   - Transformation logic — the ordered list of steps (Req 13.3; see Transformation Logic).
   - Scheduler cadence — trigger type and frequency (Req 13.4; see Operations).
   - Reconciliation strategy including the `order_ts` tie-break (Req 8.6; see Data Models →
     Reconciliation).
2. **`docs/validation.md`** — records, for the baseline run, the zero-record re-run, and the
   incremental run, the processed Order_Record count as a non-negative integer labeled by run,
   with the zero-record re-run recorded as exactly 0 (Req 13.5, 13.6).
