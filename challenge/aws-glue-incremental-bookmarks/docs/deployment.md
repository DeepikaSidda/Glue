# Deployment & Run Guide

This guide covers the AWS-side steps of the challenge (README steps 1–7): provision the
infrastructure, run the three-run incremental validation on real AWS Glue, and capture the
processed-record counts into `docs/validation.md`.

There are two paths:

- **Local (no AWS account):** run `scripts/local_incremental_run.py` to execute the pipeline's
  real logic against the fixtures with emulated bookmark semantics. Already captured in
  `docs/validation.md`.
- **AWS (real Glue + bookmarks):** the steps below, using the Terraform in `infra/`.

## Prerequisites (AWS path)

- An AWS account and credentials configured (`aws configure` or environment variables).
- Terraform >= 1.5 and the AWS CLI installed.
- Permissions to create S3 buckets, IAM roles, Glue jobs/triggers, SNS topics, and CloudWatch
  alarms.

## 1. Provision infrastructure

```bash
cd infra
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars: set a globally-unique aws_account_suffix, region, optional alert_email.

terraform init
terraform apply
```

This creates the raw/curated/scripts S3 buckets, uploads `starter/glue_incremental_job.py`, and
creates the Glue job with **job bookmarks enabled** (`--job-bookmark-option job-bookmark-enable`),
`MaxConcurrentRuns = 1`, the hourly schedule trigger (disabled until you enable it), and the
failure SNS topic + CloudWatch alarm.

Note the outputs:

```bash
terraform output           # raw_bucket, curated_bucket, source_path, target_path, glue_job_name
```

## 2. Upload the baseline batch (Run 1 input)

```bash
RAW=$(terraform output -raw raw_bucket)
aws s3 cp ../starter/data/orders_batch_1.json "s3://$RAW/raw/orders/orders_batch_1.json"
```

## 3. Run 1 — Baseline

```bash
JOB=$(terraform output -raw glue_job_name)
RUN1=$(aws glue start-job-run --job-name "$JOB" --query JobRunId --output text)
aws glue get-job-run --job-name "$JOB" --run-id "$RUN1" \
  --query 'JobRun.{State:JobRunState,Records:ExecutionTime}'
```

Wait for `SUCCEEDED`. Confirm 3 curated records were written:

```bash
CUR=$(terraform output -raw curated_bucket)
aws s3 ls "s3://$CUR/curated/orders/" --recursive
```

Record **processed = 3** in `docs/validation.md` (AWS run column).

## 4. Run 2 — Zero-record re-run (no new data)

Do **not** add any files. Start the job again:

```bash
RUN2=$(aws glue start-job-run --job-name "$JOB" --query JobRunId --output text)
```

Because the bookmark already consumed `orders_batch_1.json`, the read returns no new files. The
job SUCCEEDS with **processed = 0** and the curated dataset is unchanged. Record **0**.

## 5. Run 3 — Incremental (add batch 2)

```bash
aws s3 cp ../starter/data/orders_batch_2.json "s3://$RAW/raw/orders/orders_batch_2.json"
RUN3=$(aws glue start-job-run --job-name "$JOB" --query JobRunId --output text)
```

Only `orders_batch_2.json` is read (**processed = 3**); the 3 records are appended. Record **3**.

## 6. Verify latest-state reconciliation

Query the curated data with Athena (create a table over `s3://$CUR/curated/orders/`) using the
view from `docs/design.md`:

```sql
SELECT * FROM (
  SELECT o.*,
         ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY order_ts DESC, status DESC) AS rn
  FROM curated_orders o
) WHERE rn = 1;
```

Confirm **O-1002 resolves to `SHIPPED`** (the later `order_ts` wins) and there is exactly one row
per `order_id`.

## 7. Enable the schedule

Once validated, enable periodic runs by setting `enable_schedule = true` in `terraform.tfvars`
and re-applying, or:

```bash
aws glue start-trigger --name "${JOB}-hourly"
```

## 8. Capture evidence & fill the AWS column

Read the processed-record counts from the custom CloudWatch metric emitted by
`emit_run_metrics` (namespace `GlueIncrementalETL`, metric `RecordsProcessed`, dimension `RunId`),
or from the Glue run logs, and paste them into the "Records processed (AWS run)" column in
`docs/validation.md`.

## Bookmark-retention failure check (optional hardening)

To prove the bookmark does not advance on failure (Req 4.2/4.4/7.4): temporarily point
`--TARGET_PATH` at a path the role cannot write, run the job (it fails, no commit), restore the
path, and re-run — the same files are reprocessed, confirming the bookmark stayed put.

## Teardown

```bash
cd infra
terraform destroy
```

(With `force_destroy_buckets = true` the non-empty buckets are removed too.)
