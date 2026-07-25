output "raw_bucket" {
  description = "Raw data bucket name."
  value       = aws_s3_bucket.raw.bucket
}

output "curated_bucket" {
  description = "Curated data bucket name."
  value       = aws_s3_bucket.curated.bucket
}

output "scripts_bucket" {
  description = "Bucket holding the uploaded Glue script."
  value       = aws_s3_bucket.scripts.bucket
}

output "source_path" {
  description = "SOURCE_PATH passed to the Glue job."
  value       = local.source_path
}

output "target_path" {
  description = "TARGET_PATH passed to the Glue job."
  value       = local.target_path
}

output "glue_job_name" {
  description = "Name of the Glue job."
  value       = aws_glue_job.incremental.name
}

output "schedule_trigger" {
  description = "Name of the schedule trigger."
  value       = aws_glue_trigger.schedule.name
}

output "alerts_topic_arn" {
  description = "SNS topic ARN for failure alerts."
  value       = aws_sns_topic.alerts.arn
}
