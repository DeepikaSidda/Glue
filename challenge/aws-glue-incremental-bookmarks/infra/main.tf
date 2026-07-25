##############################################################################
# AWS Glue Incremental ETL with Job Bookmarks — Infrastructure as Code
#
# Provisions:
#   - S3 buckets (or prefixes) for raw and curated data + the Glue script
#   - An IAM role for the Glue job with least-privilege S3 + Glue/CloudWatch access
#   - A Glue job created from starter/glue_incremental_job.py with job
#     bookmarks ENABLED and MaxConcurrentRuns = 1
#   - A schedule trigger (hourly cron) that starts the job with the
#     SOURCE_PATH / TARGET_PATH parameters
#   - A CloudWatch metric alarm + SNS topic for failure alerting
#
# This is a reference deployment. Review names/regions before `terraform apply`.
##############################################################################

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

locals {
  raw_prefix     = "raw/orders/"
  curated_prefix = "curated/orders/"
  script_key     = "scripts/glue_incremental_job.py"

  source_path = "s3://${aws_s3_bucket.raw.bucket}/${local.raw_prefix}"
  target_path = "s3://${aws_s3_bucket.curated.bucket}/${local.curated_prefix}"
}

##############################################################################
# S3 buckets
##############################################################################

resource "aws_s3_bucket" "raw" {
  bucket        = "${var.name_prefix}-raw-${var.aws_account_suffix}"
  force_destroy = var.force_destroy_buckets
}

resource "aws_s3_bucket" "curated" {
  bucket        = "${var.name_prefix}-curated-${var.aws_account_suffix}"
  force_destroy = var.force_destroy_buckets
}

resource "aws_s3_bucket" "scripts" {
  bucket        = "${var.name_prefix}-scripts-${var.aws_account_suffix}"
  force_destroy = var.force_destroy_buckets
}

# Block public access on all three buckets (curated data is internal).
resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "curated" {
  bucket                  = aws_s3_bucket.curated.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "scripts" {
  bucket                  = aws_s3_bucket.scripts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Upload the Glue job script from the repo.
resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.scripts.id
  key    = local.script_key
  source = "${path.module}/../starter/glue_incremental_job.py"
  etag   = filemd5("${path.module}/../starter/glue_incremental_job.py")
}

##############################################################################
# IAM role for the Glue job
##############################################################################

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue_job" {
  name               = "${var.name_prefix}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# AWS-managed baseline for Glue service (CloudWatch logs, Glue APIs).
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_job.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Least-privilege S3 access scoped to the three buckets.
data "aws_iam_policy_document" "glue_s3" {
  statement {
    sid     = "ListBuckets"
    actions = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [
      aws_s3_bucket.raw.arn,
      aws_s3_bucket.curated.arn,
      aws_s3_bucket.scripts.arn,
    ]
  }

  statement {
    sid       = "ReadRawAndScript"
    actions   = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.raw.arn}/*",
      "${aws_s3_bucket.scripts.arn}/*",
    ]
  }

  statement {
    sid       = "WriteCurated"
    actions   = ["s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.curated.arn}/*"]
  }
}

resource "aws_iam_role_policy" "glue_s3" {
  name   = "${var.name_prefix}-glue-s3"
  role   = aws_iam_role.glue_job.id
  policy = data.aws_iam_policy_document.glue_s3.json
}

# Allow the job to publish the custom CloudWatch metrics emitted by
# emit_run_metrics (namespace GlueIncrementalETL).
data "aws_iam_policy_document" "glue_cw" {
  statement {
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["GlueIncrementalETL"]
    }
  }
}

resource "aws_iam_role_policy" "glue_cw" {
  name   = "${var.name_prefix}-glue-cw"
  role   = aws_iam_role.glue_job.id
  policy = data.aws_iam_policy_document.glue_cw.json
}

##############################################################################
# Glue job — bookmarks ENABLED, single concurrent run
##############################################################################

resource "aws_glue_job" "incremental" {
  name              = var.job_name
  role_arn          = aws_iam_role.glue_job.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 2

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/${local.script_key}"
  }

  # Req 1.1: enable job bookmarks for all runs.
  # Req 10: SOURCE_PATH / TARGET_PATH passed as job parameters.
  default_arguments = {
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--SOURCE_PATH"                      = local.source_path
    "--TARGET_PATH"                      = local.target_path
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-language"                     = "python"
  }

  # Req 9.3: a trigger firing during an in-progress run is skipped.
  execution_property {
    max_concurrent_runs = 1
  }
}

##############################################################################
# Schedule trigger — hourly cadence (within the mandated 1–24h range)
##############################################################################

resource "aws_glue_trigger" "schedule" {
  name     = "${var.job_name}-hourly"
  type     = "SCHEDULED"
  schedule = var.schedule_cron # default: cron(0 * * * ? *) => hourly
  enabled  = var.enable_schedule

  actions {
    job_name = aws_glue_job.incremental.name
    # Req 9.2: the trigger starts the job with the configured paths.
    arguments = {
      "--SOURCE_PATH" = local.source_path
      "--TARGET_PATH" = local.target_path
    }
  }
}

##############################################################################
# Failure alerting — SNS + CloudWatch alarm (Req 12.3)
##############################################################################

resource "aws_sns_topic" "alerts" {
  name = "${var.name_prefix}-glue-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# Alarm on the Glue job's failed-task metric; notifies within ~60s of failure.
resource "aws_cloudwatch_metric_alarm" "job_failure" {
  alarm_name          = "${var.job_name}-failure"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "Glue"
  period              = 60
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "AWS Glue incremental ETL job reported a failed task."
  dimensions = {
    JobName = aws_glue_job.incremental.name
    Type    = "gauge"
  }
  alarm_actions = [aws_sns_topic.alerts.arn]
  treat_missing_data = "notBreaching"
}
