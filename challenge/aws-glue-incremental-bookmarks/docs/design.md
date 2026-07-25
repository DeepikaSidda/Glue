# Design Notes: AWS Glue Incremental ETL with Job Bookmarks

This document records the design of the AWS Glue (PySpark) ETL job that incrementally
processes retail order events. On each run, AWS Glue **job bookmarks** track which input
files prior successful runs already consumed, so only newly-arrived files are read. The job
reads raw order events (JSON Lines) from a configurable S3 source path, validates them,
transforms valid records into a curated schema, writes partitioned curated Parquet to a
configurable S3 target path, and commits so the bookmark advances.

## 1. Business Logic

The existing pipeline reloads all raw order data on every run, which inflates cost and
runtime as history grows. This job replaces full-refresh behavior with **incremental
processing driven by AWS Glue job bookmarks**: each run processes only Order_Records that
have not been consumed by a prior successful run. A scheduled trigger drives periodic runs,
data-quality validation keeps malformed records out of the curated dataset, and a read-time
reconciliation view collapses updated/late-arriving records to the current state per order.

## 2. Source Definition (Raw_Source)

**Requirement 13.1** — location and data format of the raw source.

- **Location:** the S3 prefix supplied via the `SOURCE_PATH` job parameter, for example
  `s3://<raw-bucket>/raw/orders/`. The value is used verbatim as the read location for the
  whole run; the job never hard-codes a bucket or scans outside this prefix.
- **Format:** **JSON Lines** — one complete JSON object per line, UTF-8 encoded, one
  Order_Record per line. Read with `format="json"` via the Glue DynamicFrame reader.
  Confirmed by the starter batches `starter/data/orders_batch_1.json` and
  `orders_batch_2.json`.
- **Arrival / update behavior:** new files are immutable and added to the prefix over time.
  Existing files are never mutated in place. **Updates arrive as new records** carrying an
  `order_id` that already exists (for example O-1002 changing `PLACED` → `SHIPPED` with a
  later `order_ts`), landed in a new file. Glue's file-level bookmark treats each new file as
  incremental input on the next run.

**Raw record schema (as landed):**

| Field | Type | Notes |
|---|---|---|
| order_id | string | business key |
| customer_id | string | customer identifier |
| order_ts | string | ISO 8601 UTC, format `YYYY-MM-DDThh:mm:ssZ`, e.g. `2026-01-10T10:15:00Z` |
| amount | number | order value, e.g. `249.50` |
| status | string | one of `PLACED`, `CANCELLED`, `SHIPPED` (case-sensitive) |
| region | string | e.g. `south`, `west`, `north`; may be present-but-empty |

## 3. Target Definition (Curated_Target)

**Requirement 13.2** — location and output format of the curated target.

- **Location:** the S3 prefix supplied via the `TARGET_PATH` job parameter, for example
  `s3://<curated-bucket>/curated/orders/`. Used verbatim as the write location for the run.
- **Format:** **Parquet** — columnar, compressed, and splittable. The curated data is
  query-facing (Athena / Spark) and benefits from columnar scans and predicate pushdown,
  especially with region partition pruning.
- **Write mode:** **append-only**. Each run appends its output; output produced by prior
  successful runs is never modified, overwritten, or deleted (Req 3.2). A write failure
  raises before commit, leaving prior output unchanged (Req 3.5).
- **Partitioning:** partitioned by `partition_region`, which is the record's `region` value,
  or the single default partition `__unknown__` when `region` is present but empty (Req 3.3,
  3.4). Region is the dominant analytics query filter and is low-to-moderate cardinality,
  which keeps partitions balanced and avoids a small-files explosion on small incremental
  batches.

**Curated record schema:**

| Field | Type | Constraint | Source of value |
|---|---|---|---|
| order_id | string | non-null, trimmed length ≥ 1 | passthrough |
| customer_id | string | non-null, trimmed length ≥ 1 | passthrough |
| order_ts | timestamp | valid ISO 8601 UTC | parsed from raw string |
| amount | double | 0.00 ≤ amount ≤ 999,999,999.99 | cast from raw number |
| status | string | ∈ {PLACED, CANCELLED, SHIPPED} | validated passthrough |
| region | string | may be empty | passthrough |
| partition_region | string | region value or `__unknown__` | derived |
| ingest_run_id | string | audit column | Glue run id / run timestamp |

**Curated S3 layout:**

```
curated/orders/
  partition_region=south/part-*.parquet
  partition_region=west/part-*.parquet
  partition_region=north/part-*.parquet
  partition_region=__unknown__/part-*.parquet
```

## 4. Incremental Strategy

- **Bookmarks own incrementality.** Job bookmarks are enabled for all runs
  (`--job-bookmark-option job-bookmark-enable`). The job never computes a delta by scanning
  the full raw prefix; Glue's file-level bookmark decides which files are new.
- **Stable transformation_ctx.** The bookmark-tracked read uses
  `create_dynamic_frame.from_options` with a stable `transformation_ctx="orders_raw_read"`
  held as a module constant so its value is identical across every run (Req 1.2). Glue
  persists per-`transformation_ctx` bookmark state and advances it on `job.commit()`.
- **Commit is the atomic boundary.** `job.commit()` runs only after a successful write. Any
  earlier failure (read, validation, transform, write) makes commit unreachable, so the
  bookmark stays at the last successful position and the affected files remain eligible next
  run (Req 4.2, 4.4, 6.5, 7.4).
- **Updates / late records** are handled by append + read-time reconciliation (see §7), not
  by rewriting partitions.

## 5. Transformation Logic (Ordered Steps)

**Requirement 13.3** — the transformation applied to Order_Records between `SOURCE_PATH` and
`TARGET_PATH`, in order:

1. **Resolve & validate parameters** — resolve `JOB_NAME`, `SOURCE_PATH`, `TARGET_PATH` and
   **fail closed** on any missing, empty, blank-after-trim, or malformed `s3://bucket/key`
   value *before* any data processing, naming every offending parameter (Req 10).
2. **Bookmark-tracked read** — read only newly-arrived JSON-lines files from `SOURCE_PATH`
   via `create_dynamic_frame.from_options` with the stable
   `transformation_ctx="orders_raw_read"` (Req 1).
3. **Data-quality validation** — evaluate each record against reject-based rules
   (`missing_field`, `blank_key`, `bad_timestamp`, `bad_amount`, `bad_status`); split into
   valid and rejected sets, retaining rejected records intact along with their violated rule
   ids and per-rule counts (Req 2.2, 2.4, 2.6, 5.7, 11).
4. **Type conversion** — for valid records, parse `order_ts` to a UTC timestamp and cast
   `amount` to a bounded double in `0.00 .. 999,999,999.99` (Req 2.3, 2.5).
5. **Field mapping / passthrough** — map the six raw fields to the curated schema, preserving
   every non-converted value unchanged, and stamp `ingest_run_id` (Req 2.1, 2.7).
6. **Partition-value derivation** — derive `partition_region` from `region`, routing
   present-but-empty values to `__unknown__` (Req 3.4).
7. **Partitioned append write** — append the curated DataFrame to `TARGET_PATH` as Parquet
   partitioned by `partition_region` (Req 3.1–3.4).
8. **Commit** — call `job.commit()` exactly once on success to advance the bookmark (Req 4).
9. **Reconciliation (read time)** — consumers apply the `dedup_view` query to obtain exactly
   one current record per `order_id` (Req 8; see §7).

## 6. Schedule & Operations

**Requirement 13.4** — Scheduler trigger type and execution frequency.

- **Trigger type:** an **AWS Glue schedule trigger** (cron-based) that starts the Glue_Job on
  a configured cadence.
- **Frequency:** a fixed interval between 1 hour and 24 hours (Req 9.1). The reference
  configuration is **hourly**, expressed as the Glue cron `cron(0 * * * ? *)`.
- **No overlap:** the job sets `MaxConcurrentRuns = 1`, so a trigger that fires while a
  previous run is still in progress is skipped and recorded rather than starting a concurrent
  run (Req 9.3).
- **Parameters passed by the trigger:** `--JOB_NAME`, `--SOURCE_PATH`, and `--TARGET_PATH`,
  so the same job definition is reusable across environments (Req 9.2, 10).
- **Monitoring / alerting:** each successful run records the processed-record count (including
  zero) with the run id and completion timestamp; a run failure emits an SNS failure alert
  within 60 seconds identifying the failed run id and cause (Req 12).

## 7. Reconciliation Strategy (Latest-State per order_id)

**Requirement 8.6** — the documented strategy for reconciling multiple Order_Records that
share the same `order_id`, including the tie-break rule for identical `order_ts`.

Curated storage is **append-only**, so a given `order_id` may appear in multiple records over
time. The surviving (current) record for each `order_id` is selected as follows:

1. **Primary rule (Req 8.2):** the record with the **maximum `order_ts`** for that `order_id`
   wins.
2. **Tie-break on identical `order_ts` (Req 8.3):** the record with the **highest
   lexicographically-sorted `status`** wins — `SHIPPED` > `PLACED` > `CANCELLED`.
3. **Full duplicate (Req 8.3):** when `order_id`, `order_ts`, and `status` are all identical,
   exactly one record is kept and the remaining duplicates are discarded.

**Result (Req 8.4):** the reconciled output contains **exactly one record per `order_id`**.
This is exposed to consumers as a documented latest-state view and mirrored by the
`dedup_view` reference function for testing.

**Equivalent Athena / Spark SQL view:**

```sql
CREATE OR REPLACE VIEW orders_current AS
SELECT order_id, customer_id, order_ts, amount, status, region,
       partition_region, ingest_run_id
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY order_id
           ORDER BY order_ts DESC, status DESC
         ) AS rn
  FROM curated_orders
)
WHERE rn = 1;
```

`ORDER BY order_ts DESC` implements the primary max-`order_ts` rule, and `status DESC`
implements the lexicographic tie-break (`SHIPPED` > `PLACED` > `CANCELLED`); `rn = 1` yields
one row per `order_id`.

**Worked example (Req 8.5):** order O-1002 is landed as `PLACED` in one run and later as
`SHIPPED` with a more recent `order_ts` in a subsequent run. Both records are appended to
curated storage, but the reconciliation view keeps only the `SHIPPED` record for O-1002 as
its current state.
