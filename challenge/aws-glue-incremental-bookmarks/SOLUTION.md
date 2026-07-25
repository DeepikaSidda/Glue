# Solution Index

Solution to the *Incremental ETL with AWS Glue Job Bookmarks* challenge (see `README.md`).

## Deliverables

| Challenge deliverable | Where |
|---|---|
| 1. Completed Glue job script | `starter/glue_incremental_job.py` |
| 2. Design doc (source, target, logic, schedule) | `docs/design.md` |
| 3. Validation doc (run-by-run incremental proof) | `docs/validation.md` |
| Blog post draft (submission requirement) | `docs/blog.md` |

## Enhancements included

- **Partitioning** — curated Parquet partitioned by `partition_region` (region, or `__unknown__`).
- **Data-quality validation** — reject-based rules with retained rejects + per-rule counts.
- **Monitoring/alerting** — `emit_run_metrics` + CloudWatch alarm → SNS (in `infra/`).
- **Updated/late records** — append-only writes + read-time `dedup_view` reconciliation.
- **Infrastructure as code** — `infra/` (Terraform): S3, IAM, Glue job (bookmarks enabled,
  `MaxConcurrentRuns=1`), hourly schedule trigger, failure alerting.

## How to verify

Local, no AWS account (executes the real logic against the fixtures with emulated bookmarks):

```bash
python scripts/local_incremental_run.py --clean     # prints 3 / 0 / 3 and O-1002 -> SHIPPED
python -m pytest tests -q                            # 41 tests (8 properties + unit + e2e)
```

Real AWS Glue (steps 1–7 of the README): see `docs/deployment.md` (uses `infra/`).

## Repo layout

```
starter/glue_incremental_job.py   # the Glue job (pure logic + orchestrator)
tests/                            # property-based + unit + local e2e tests
scripts/local_incremental_run.py  # local three-run bookmark simulation
infra/                            # Terraform IaC for the AWS deployment
docs/design.md                    # design deliverable
docs/validation.md                # validation deliverable (captured 3/0/3)
docs/deployment.md                # AWS deploy & run guide
docs/blog.md                      # blog post draft
```

## What still requires you (cannot be done without your AWS account / accounts)

- Running `terraform apply` and the three Glue runs on your AWS account, then pasting the
  CloudWatch processed-record counts into the "AWS run" column of `docs/validation.md`.
- Publishing the blog post and submitting the Google Form (by 15 March 2026).
