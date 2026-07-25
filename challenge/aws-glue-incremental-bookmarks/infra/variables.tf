variable "aws_region" {
  description = "AWS region to deploy into."
  type        = string
  default     = "ap-south-1"
}

variable "name_prefix" {
  description = "Prefix applied to created resource names (buckets, roles, topics)."
  type        = string
  default     = "orders-inc-etl"
}

variable "aws_account_suffix" {
  description = "A globally-unique suffix for S3 bucket names (e.g. your AWS account id or initials). S3 bucket names must be globally unique."
  type        = string
}

variable "job_name" {
  description = "Name of the AWS Glue job (passed to the script as JOB_NAME)."
  type        = string
  default     = "orders_incremental"
}

variable "schedule_cron" {
  description = "Glue schedule expression. Default is hourly (within the mandated 1-24h range)."
  type        = string
  default     = "cron(0 * * * ? *)"
}

variable "enable_schedule" {
  description = "Whether the schedule trigger is enabled on creation. Set false to run manually first, then enable."
  type        = bool
  default     = false
}

variable "alert_email" {
  description = "Optional email address subscribed to the failure-alert SNS topic. Leave empty to skip."
  type        = string
  default     = ""
}

variable "force_destroy_buckets" {
  description = "If true, S3 buckets can be destroyed even when non-empty (useful for demos/teardown)."
  type        = bool
  default     = false
}
