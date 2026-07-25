# Incremental ETL with AWS Glue Job Bookmarks — Approach, Learnings, Implementation

*Builders Skill Sprint – Analytics Month (AWS User Group Madurai)*

## The problem

A retail analytics pipeline was reloading **every** raw order file from S3 on every run. As
history grows, full-refresh ETL gets slower and more expensive for zero added value — yesterday's
orders don't change just because a new file landed today. The challenge: reprocess **only new
data** each run using **AWS Glue job bookmarks**, without falling back to a full refresh.

## The core idea: let bookmarks own incrementality

The temptation is to build your own "what's new" logic — a watermark table, a last-modified
timestamp, a manifest. AWS Glue already solves this with **job bookmarks**: Glue tracks, per a
stable `transformation_ctx`, which files a prior *successful* run consumed, and advances that
state only when the job calls `job.commit()`.

Two design rules fall out of that:

1. **The `transformation_ctx` must be constant across runs.** I hold it as a module constant
   (`RAW_READ_CTX = "orders_raw_read"`) so the bookmark key never drifts.
2. **Commit is the atomic boundary.** `job.commit()` runs *only* after a successful write. Any
   earlier failure propagates, commit is unreachable, and the bookmark stays at the last good
   position — so the affected files remain eligible next run. That gives at-least-once file
   processing with no partial advancement.

```python
def read_incremental(glue_context, source_path, ctx=RAW_READ_CTX):
    return glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [source_path], "recurse": True},
        format="json",                 # JSON Lines: one order per line
        transformation_ctx=ctx,        # stable bookmark key across every run
    )
```

## Architecture at a glance

```
S3 raw/orders (JSON Lines)
   -> Glue job (bookmarks ENABLED)
        1. resolve & validate params (fail closed)
        2. bookmark-tracked read (only new files)
        3. data-quality validation (reject-based)
        4. type conversion (order_ts -> timestamp, amount -> bounded double)
        5. field mapping + ingest_run_id
        6. derive partition_region
        7. append partitioned Parquet
        8. job.commit()  <-- only on success
   -> S3 curated/orders (Parquet, partitioned by region)
   -> read-time dedup_view => one current row per order_id
```

A schedule trigger (hourly cron, `MaxConcurrentRuns = 1`) drives periodic runs; CloudWatch
metrics + an SNS alarm cover monitoring.

## Design decisions worth calling out

**Reject-based validation, not repair.** Each record is checked against explicit rules —
`missing_field`, `blank_key`, `bad_timestamp`, `bad_amount`, `bad_status`. A violating record is
excluded from curated output, retained intact, and counted by the rules it broke. Valid records
pass through unchanged except two conversions: `order_ts` → UTC timestamp, `amount` → a double
bounded to `[0.00, 999,999,999.99]`.

**Append-only writes + read-time reconciliation.** Updates (e.g. O-1002 going `PLACED` →
`SHIPPED`) arrive as new records with an existing `order_id`. Instead of rewriting partitions, I
append and reconcile at read time to "one current row per `order_id`":

- primary rule: max `order_ts` wins;
- tie-break on identical `order_ts`: highest lexicographic `status` (`SHIPPED` > `PLACED` >
  `CANCELLED`);
- full duplicate (`order_id` + `order_ts` + `status` identical): keep exactly one.

```sql
SELECT * FROM (
  SELECT o.*, ROW_NUMBER() OVER (
           PARTITION BY order_id ORDER BY order_ts DESC, status DESC) AS rn
  FROM curated_orders o
) WHERE rn = 1;
```

**Partition by `region`.** Region is the dominant query filter and low cardinality, so it prunes
well without a small-files explosion. Present-but-empty regions route to a single `__unknown__`
partition; null/absent regions are rejected upstream.

**Pure logic, testable without Spark.** I factored the validation/transform/partition/dedup logic
into pure functions over plain dicts and kept the `awsglue`/`pyspark` imports lazy inside `main()`.
That let me property-test the whole logic layer with Hypothesis (100+ examples per property) with
no cluster — 8 correctness properties plus commit-control-flow and starter-contract unit tests.

## Proving incremental behavior

The whole point is the three-run sequence:

| Run | Input change | Processed |
|---|---|---|
| Baseline | `orders_batch_1.json` (3 orders), no bookmark | **3** |
| Zero-record re-run | nothing new | **0** |
| Incremental | add `orders_batch_2.json` (incl. updated O-1002) | **3** |

I captured these by executing the real logic against the fixtures with a local harness that
emulates the bookmark (a JSON state file advanced only on success) and writes real partitioned
Parquet. The zero-record run processing exactly `0` is the proof that records are never
reprocessed, and the reconciliation view collapses the two O-1002 rows to the `SHIPPED` state.

The same sequence runs on real AWS Glue via the Terraform in `infra/` — S3 buckets, the Glue job
with bookmarks enabled, the schedule trigger, and failure alerting — with `docs/deployment.md`
walking through capturing the CloudWatch counts.

## Learnings

- **Bookmark state lives with `job.commit()`.** If you commit too early (before the write), you
  can lose data on failure; if you never commit, you reprocess forever. Placing commit strictly
  after a successful write is the whole game.
- **A constant `transformation_ctx` is easy to get wrong.** Generating it dynamically (per date,
  per run) silently breaks incrementality — the bookmark key changes and Glue thinks everything is
  new.
- **Zero-record runs must still commit.** A no-op run should end SUCCESS with `processed = 0`, not
  fail or skip commit — otherwise a quiet hour looks like a broken pipeline.
- **Separating pure logic from Spark I/O pays off.** Property-based tests caught edge cases
  (booleans as amounts, whitespace keys, identical-`order_ts` ties) fast and locally.

## What I'd add next

Athena table + a small dashboard over the curated data, CDK as an alternative to Terraform, and a
dead-letter path that persists rejected records (with their violated-rule ids) for inspection.

---

*Repo layout: `starter/glue_incremental_job.py` (job), `tests/` (property + unit tests),
`scripts/local_incremental_run.py` (local three-run harness), `infra/` (Terraform),
`docs/design.md`, `docs/validation.md`, `docs/deployment.md`.*
