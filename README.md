# Incremental ETL with AWS Glue Job Bookmarks

An AWS Glue (PySpark) ETL pipeline that incrementally processes retail order
events from Amazon S3 using **Glue job bookmarks** — so each run processes only
the records that arrived since the last successful run, never re-reading data it
has already handled.

Built for the **AWS User Group Madurai – "Builders Skill Sprint – Analytics
Month"** challenge, and extended with partitioning, data-quality validation,
monitoring/alerting, late-record reconciliation, Infrastructure as Code, and a
full property-based test suite.

---

## Table of Contents

- [Why this exists](#why-this-exists)
- [How it works](#how-it-works)
- [Features](#features)
- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Data model](#data-model)
- [Quick start](#quick-start)
  - [1. Run it locally (no AWS account)](#1-run-it-locally-no-aws-account)
  - [2. Run the tests](#2-run-the-tests)
  - [3. Deploy to AWS](#3-deploy-to-aws)
- [Validation results](#validation-results)
- [Configuration parameters](#configuration-parameters)
- [Latest-state reconciliation](#latest-state-reconciliation)
- [Correctness properties](#correctness-properties)
- [Documentation](#documentation)
- [Challenge & submission](#challenge--submission)

---

## Why this exists

A retail analytics team receives raw order events (JSON Lines) in S3 throughout
the day. The original ETL **reloaded everything on every run** — slow and
expensive, like re-reading an entire book each day just to see the new page.

This project replaces that with **incremental processing**: Glue job bookmarks
remember which source files have already been consumed, so each run reads only
the new files, transforms them, and appends clean output — proving three
behaviours:

1. **Baseline run** processes all existing records.
2. **Re-run with no new data** processes **exactly zero** records.
3. **Incremental run** (after new data arrives) processes **only** the new records.

## How it works

On every run the job:

1. **Resolves & validates parameters** (`JOB_NAME`, `SOURCE_PATH`, `TARGET_PATH`) — fails closed before touching any data.
2. **Reads only newly-arrived files** via a bookmark-tracked read using a *stable* `transformation_ctx`, so Glue's file-level bookmark decides what's new.
3. **Validates** each record against data-quality rules; bad records are rejected (kept for inspection with the rules they broke), not silently dropped.
4. **Transforms** valid records into a curated schema (parses `order_ts`, casts `amount`), passing all other fields through unchanged.
5. **Writes** partitioned Parquet to the curated path in **append** mode (prior output is never rewritten).
6. **Commits only on success** — `job.commit()` runs only after a successful write, so any earlier failure leaves the bookmark untouched and the files remain eligible next run (no data loss, no duplication).

## Features

**Core (challenge requirements)**

- ✅ **Bookmark-driven incremental read** — stable `transformation_ctx`, bookmarks enabled at the job level.
- ✅ **Commit-only-on-success** — atomic bookmark advancement; failures never partially advance.
- ✅ **Order transformation** — six-field mapping with `order_ts` → UTC timestamp and bounded `amount` → double.
- ✅ **Append-only curated writes** — prior partitions preserved.
- ✅ **Three-run validation** — baseline / zero-record / incremental.

**Enhancements (optional, all implemented)**

- 🗂️ **Partitioning** — curated Parquet partitioned by `partition_region` (region, or `__unknown__` for empty region).
- 🔍 **Data-quality validation** — reject-based rules with retained rejects and per-rule counts.
- 📈 **Monitoring & alerting** — custom CloudWatch metric (`RecordsProcessed`) + a failure alarm wired to SNS.
- 🔁 **Late / updated records** — append + read-time `dedup_view` reconciles to one current row per `order_id`.
- 🏗️ **Infrastructure as Code** — full Terraform in `infra/` (S3, IAM, Glue job, schedule trigger, alerting).
- 🧪 **Property-based test suite** — `hypothesis` (≥100 examples per property) + unit + local end-to-end tests.
- 💻 **Local run harness** — execute the real logic against fixtures with emulated bookmarks, no AWS needed.

## Architecture

```mermaid
flowchart LR
    P[Order event producers] -->|PUT JSON Lines| RAW[("S3 raw/orders/
JSON Lines")]
    TRIG[Schedule trigger
hourly] -->|start| JOB[Glue Job
bookmarks ENABLED
MaxConcurrentRuns=1]
    RAW -->|bookmark-tracked read
stable transformation_ctx| JOB
    JOB <-->|read / commit| BM[(Job bookmark state)]
    JOB -->|append partitioned write| CUR[("S3 curated/orders/
partitioned Parquet")]
    JOB -->|metrics / logs| CW[CloudWatch]
    CW -->|on failure| SNS[SNS alert]
```

Per-run control flow: **resolve args → job.init → read new files → validate →
transform → write → job.commit**. `job.commit()` is reachable only on a fully
successful run.

## Repository layout

```
starter/
  glue_incremental_job.py     # the Glue job: pure logic helpers + main orchestrator
  data/
    orders_batch_1.json       # baseline fixture (Run 1)
    orders_batch_2.json       # incremental fixture (Run 3, incl. updated O-1002)
scripts/
  local_incremental_run.py    # local three-run bookmark simulation (no AWS)
tests/                        # property-based + unit + local e2e tests
infra/                        # Terraform IaC (S3, IAM, Glue job, trigger, alerting)
docs/
  design.md                   # design deliverable (source, target, logic, schedule)
  validation.md               # run-by-run incremental proof (3 / 0 / 3)
  deployment.md               # AWS deploy & run guide
  blog.md                     # blog post draft
requirements-test.txt         # test/local-run dependencies
SOLUTION.md                   # solution index mapping deliverables to files
README.md                     # this file
```

### Key functions in `starter/glue_incremental_job.py`

| Function | Responsibility |
|---|---|
| `resolve_and_validate_args(argv)` | Resolve/validate params, fail closed before any read |
| `read_incremental(glue_context, source_path, ctx)` | Bookmark-tracked read of new JSON-lines files |
| `validate_record(row) -> list[str]` | Return violated rule ids (`[]` = valid); never raises |
| `transform_valid(row) -> dict` | Map valid record to curated schema (converts only `order_ts`, `amount`) |
| `partition_value(region) -> str` | Derive partition value (`region` or `__unknown__`) |
| `transform_records(df)` | Batch split into curated rows + rejects summary |
| `write_curated(...)` | Append partitioned Parquet; no-op on empty; raises on write failure |
| `dedup_view(records)` | Reconcile to one current row per `order_id` |
| `emit_run_metrics(...)` | Record processed count / emit failure indication |
| `main()` | Orchestrator with commit-only-on-success control flow |

## Data model

**Raw input** (`SOURCE_PATH`, JSON Lines — one JSON object per line):

| Field | Type | Notes |
|---|---|---|
| order_id | string | business key |
| customer_id | string | |
| order_ts | string | ISO 8601 UTC, e.g. `2026-01-10T10:15:00Z` |
| amount | number | e.g. `249.50` |
| status | string | PLACED, CANCELLED, or SHIPPED |
| region | string | e.g. `south`, `west`, `north` |

**Curated output** (`TARGET_PATH`, Parquet, partitioned by `partition_region`):

| Field | Type | Source |
|---|---|---|
| order_id | string | passthrough |
| customer_id | string | passthrough |
| order_ts | timestamp | parsed from raw ISO 8601 |
| amount | double | cast, bounded `[0.00, 999999999.99]` |
| status | string | validated enum |
| region | string | passthrough |
| partition_region | string | derived (region or `__unknown__`) |
| ingest_run_id | string | audit stamp |

**Rejection rules:** a record is rejected (and retained with its violated rule
ids) if any field is missing/null (`missing_field`), a key field is blank
(`blank_key`), `order_ts` isn't valid ISO 8601 (`bad_timestamp`), `amount` isn't
castable or is out of range (`bad_amount`), or `status` isn't one of the three
exact values (`bad_status`).

## Quick start

Clone your fork, then pick a path. The **local path needs no AWS account** and
is the fastest way to see it work.

### 1. Run it locally (no AWS account)

Executes the **real** validation / transform / reconciliation logic against the
fixture batches, emulating Glue's file-level bookmark, and writes partitioned
Parquet under `.local_run/`.

```bash
# From the project root:
python -m pip install -r requirements-test.txt

python scripts/local_incremental_run.py --clean
```

Expected output (abridged):

```
=== Run 1 - Baseline ===            records processed: 3
=== Run 2 - Zero-record re-run ===  records processed: 0
=== Run 3 - Incremental ===         records processed: 3
=== Latest-state view (dedup_view) ===
    O-1002 -> SHIPPED @ ...
RESULT: PASS
```

That single command demonstrates the whole point of the challenge: **3 → 0 → 3**
and the updated order `O-1002` reconciling to `SHIPPED`.

### 2. Run the tests

```bash
python -m pip install -r requirements-test.txt
python -m pytest tests -q
```

This runs the property-based suite (8 correctness properties, ≥100 generated
examples each via `hypothesis`), plus unit tests (commit control flow, starter
contract, metrics) and the local end-to-end test.

### 3. Deploy to AWS

Full walkthrough in [`docs/deployment.md`](docs/deployment.md). In short:

**Prerequisites:** an AWS account with credentials configured (`aws configure`),
Terraform ≥ 1.5, and the AWS CLI.

```bash
cd infra
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars: set a globally-unique aws_account_suffix,
# your region, and optionally an alert_email.

terraform init
terraform apply
```

This provisions the raw/curated/scripts S3 buckets (all with public access
**blocked**), a least-privilege IAM role, the Glue job (**bookmarks enabled**,
`MaxConcurrentRuns=1`), an hourly schedule trigger (disabled until you enable
it), and an SNS + CloudWatch failure alarm.

Then run the three-run validation:

```bash
RAW=$(terraform output -raw raw_bucket)
JOB=$(terraform output -raw glue_job_name)

# Run 1 — baseline
aws s3 cp ../starter/data/orders_batch_1.json "s3://$RAW/raw/orders/orders_batch_1.json"
aws glue start-job-run --job-name "$JOB"          # -> processed 3

# Run 2 — zero-record re-run (add nothing)
aws glue start-job-run --job-name "$JOB"          # -> processed 0

# Run 3 — incremental (add batch 2)
aws s3 cp ../starter/data/orders_batch_2.json "s3://$RAW/raw/orders/orders_batch_2.json"
aws glue start-job-run --job-name "$JOB"          # -> processed 3
```

Enable the schedule when ready (`enable_schedule = true` + `terraform apply`, or
`aws glue start-trigger --name "${JOB}-hourly"`), and `terraform destroy` to
tear everything down.

## Validation results

The local simulation and the AWS runs both produce the required incremental
proof (see [`docs/validation.md`](docs/validation.md)):

| Run | Description | Records processed |
|---|---|---|
| Run 1 | Baseline load | **3** |
| Run 2 | Re-run, no new data | **0** |
| Run 3 | Incremental (batch 2 added) | **3** |

Reconciliation: `O-1002` (PLACED → later SHIPPED) resolves to **SHIPPED**, one
row per `order_id`.

## Configuration parameters

Passed as Glue job arguments (and validated at startup):

| Parameter | Meaning |
|---|---|
| `JOB_NAME` | Glue job name (bookmark identity) |
| `SOURCE_PATH` | S3 URI to read raw JSON-lines from, e.g. `s3://bucket/raw/orders/` |
| `TARGET_PATH` | S3 URI to write curated Parquet to, e.g. `s3://bucket/curated/orders/` |
| `--job-bookmark-option` | `job-bookmark-enable` (set by the Terraform) |

A missing/empty/blank parameter, or a path that isn't a well-formed
`s3://bucket/key`, makes the job fail **before** any data processing.

## Latest-state reconciliation

Curated storage is append-only, so an `order_id` can appear multiple times over
runs. Consumers get the current version with this query (mirrored by
`dedup_view` for testing):

```sql
SELECT * FROM (
  SELECT o.*,
         ROW_NUMBER() OVER (PARTITION BY order_id
                            ORDER BY order_ts DESC, status DESC) AS rn
  FROM curated_orders o
) WHERE rn = 1;
```

Rule: **max `order_ts` wins**; ties broken by highest lexicographic `status`;
full duplicates collapse to one row.

## Correctness properties

The pure logic layer is verified by 8 `hypothesis` properties:

1. Valid records are preserved into the curated schema.
2. Rule-violating records are rejected and reported; valid ones retained.
3. Amount range honors inclusive bounds `[0.00, 999999999.99]`.
4. Partition value derivation (`region` or `__unknown__`).
5. Exactly one curated record per valid input record.
6. Reconciliation selects one deterministic current record per `order_id`.
7. Parameter/path validation fails closed before any processing.
8. Empty input produces empty output with no curated write.

## Documentation

| Doc | Contents |
|---|---|
| [`docs/design.md`](docs/design.md) | Source/target, transformation steps, schedule, reconciliation |
| [`docs/validation.md`](docs/validation.md) | Run-by-run processed-record counts |
| [`docs/deployment.md`](docs/deployment.md) | AWS deploy & run guide |
| [`docs/blog.md`](docs/blog.md) | Blog post draft |
| [`SOLUTION.md`](SOLUTION.md) | Deliverable-to-file index |
| `.kiro/specs/aws-glue-incremental-etl-bookmarks/` | Full requirements, design, and task spec |

## Challenge & submission

Original challenge: **AWS User Group Madurai — Builders Skill Sprint (Analytics
Month), February 2026.** To submit your own version: fork the challenge repo,
complete it, publish a blog post explaining your approach, and submit the form.

References:
- [AWS Glue job bookmarks — talk](https://www.youtube.com/watch?v=9HN6oWJBHtc)
- [Incremental data processing with Glue bookmarks — article](https://medium.com/@abinayasv/incremental-data-processing-with-glue-bookmark-3cb9e8a26b14)
