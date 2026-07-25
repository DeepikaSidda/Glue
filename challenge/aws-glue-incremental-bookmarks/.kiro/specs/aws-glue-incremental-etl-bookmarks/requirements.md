# Requirements Document

## Introduction

This feature delivers an AWS Glue ETL job that incrementally processes retail order events. Raw order events (JSON lines) arrive in an S3 raw path throughout the day. The existing pipeline reloads all data on every run, increasing cost and runtime. This feature replaces the full-refresh behavior with incremental processing driven by AWS Glue job bookmarks, so that each run processes only order records that have not been processed by a prior successful run.

The job reads from a configurable source path using a bookmark-tracked read, applies transformations to the order schema, writes curated output to a configurable target path, and commits the job so the bookmark advances. The solution is validated through a run-by-run sequence: a baseline load, a re-run with no new data (which must process zero records), and an incremental run after new data is added. The feature also covers scheduled/triggered execution, handling of updated/late-arriving records, curated dataset partitioning, data quality validation, monitoring, and the required documentation deliverables.

## Glossary

- **Glue_Job**: The AWS Glue Spark ETL job that reads raw order events, transforms them, writes curated output, and commits the job.
- **Job_Bookmark**: The AWS Glue job bookmark mechanism that tracks which source data has already been processed across job runs.
- **Transformation_Ctx**: The `transformation_ctx` identifier associated with the bookmark-tracked read operation in the Glue_Job.
- **Source_Path**: The S3 location (provided via the `SOURCE_PATH` job parameter) where raw order events land as JSON-lines files.
- **Target_Path**: The S3 location (provided via the `TARGET_PATH` job parameter) where curated output is written.
- **Order_Record**: A single order event with fields `order_id` (string), `customer_id` (string), `order_ts` (ISO8601 timestamp), `amount` (double), `status` (one of PLACED, CANCELLED, SHIPPED), and `region` (string).
- **Curated_Dataset**: The transformed order data written to the Target_Path.
- **Transformation_Processor**: The component of the Glue_Job that applies transformations to Order_Records.
- **Curated_Writer**: The component of the Glue_Job that writes the Curated_Dataset to the Target_Path.
- **Data_Quality_Validator**: The component that validates Order_Records against defined data quality rules.
- **Scheduler**: The AWS Glue trigger or schedule that starts the Glue_Job on a defined cadence.
- **Monitoring_Component**: The component responsible for emitting run metrics and failure alerts.
- **Operator**: A member of the retail analytics team who runs, schedules, and validates the Glue_Job.

## Requirements

### Requirement 1: Bookmark-Driven Incremental Read

**User Story:** As a retail analytics engineer, I want the Glue job to read only unprocessed source data using job bookmarks, so that runtime and cost are reduced compared to a full refresh.

#### Acceptance Criteria

1. THE Glue_Job SHALL enable AWS Glue job bookmarks for all runs.
2. WHEN the Glue_Job reads from the Source_Path, THE Glue_Job SHALL perform the read using a bookmark-tracked Transformation_Ctx whose identifier value remains identical across every run.
3. WHEN the Glue_Job runs after a prior successful run, THE Glue_Job SHALL read only Order_Records that were added to the Source_Path after the prior successful run.
4. THE Glue_Job SHALL read Order_Records from the Source_Path in JSON-lines format, where each line contains exactly one complete JSON object representing one Order_Record.
5. WHEN the Glue_Job runs and no prior Job_Bookmark state exists, THE Glue_Job SHALL read all Order_Records present in the Source_Path.
6. IF the Glue_Job run does not complete successfully, THEN THE Glue_Job SHALL NOT advance the Job_Bookmark beyond the state recorded at the last successful run.
7. WHEN the Glue_Job runs after a prior successful run and zero Order_Records were added to the Source_Path since that run, THE Glue_Job SHALL complete with a success status and process zero Order_Records.

### Requirement 2: Order Transformation

**User Story:** As a retail analytics engineer, I want incoming order events transformed into a curated schema, so that downstream consumers receive clean, consistent data.

#### Acceptance Criteria

1. WHEN the Transformation_Processor receives an Order_Record containing the fields `order_id`, `customer_id`, `order_ts`, `amount`, `status`, and `region`, THE Transformation_Processor SHALL map each of these six fields to its corresponding field in the Curated_Dataset schema.
2. IF the Transformation_Processor receives an Order_Record in which any of the fields `order_id`, `customer_id`, `order_ts`, `amount`, `status`, or `region` is absent or null, THEN THE Transformation_Processor SHALL reject the Order_Record without writing it to the Curated_Dataset and SHALL produce an error indication identifying the missing or null field.
3. WHEN the Transformation_Processor processes an Order_Record, THE Transformation_Processor SHALL parse `order_ts` as an ISO8601 timestamp in UTC (format `YYYY-MM-DDThh:mm:ssZ`).
4. IF the value of `order_ts` cannot be parsed as an ISO8601 UTC timestamp, THEN THE Transformation_Processor SHALL reject the Order_Record without writing it to the Curated_Dataset and SHALL produce an error indication identifying the invalid timestamp value.
5. WHEN the Transformation_Processor processes an Order_Record, THE Transformation_Processor SHALL cast `amount` to a double value within the range 0.00 to 999,999,999.99 inclusive.
6. IF the value of `amount` cannot be cast to a double or falls outside the range 0.00 to 999,999,999.99 inclusive, THEN THE Transformation_Processor SHALL reject the Order_Record without writing it to the Curated_Dataset and SHALL produce an error indication identifying the invalid amount value.
7. WHEN the Transformation_Processor writes an Order_Record to the Curated_Dataset, THE Transformation_Processor SHALL preserve each input Order_Record field value unchanged in its corresponding Curated_Dataset output field, except for the type conversions applied to `order_ts` and `amount`.

### Requirement 3: Curated Output Write

**User Story:** As a retail analytics engineer, I want transformed orders written to a curated S3 location, so that the data is available for analytics.

#### Acceptance Criteria

1. WHEN the Transformation_Processor completes transformation of the read Order_Records, THE Curated_Writer SHALL write to the Target_Path exactly one Curated_Dataset output record for every transformed Order_Record.
2. WHEN the Curated_Writer writes the Curated_Dataset, THE Curated_Writer SHALL append output to the Target_Path without modifying or overwriting any Curated_Dataset records produced by prior successful runs.
3. WHERE curated partitioning is configured, THE Curated_Writer SHALL partition the Curated_Dataset by the `region` field value.
4. WHERE curated partitioning is configured AND an Order_Record has an empty `region` value, THE Curated_Writer SHALL write that record to a single designated default partition.
5. IF the Curated_Writer does not complete writing the full Curated_Dataset to the Target_Path, THEN THE Curated_Writer SHALL report an error that identifies the write failure AND SHALL leave the Curated_Dataset records produced by prior successful runs unchanged.

### Requirement 4: Job Commit and Bookmark Advancement

**User Story:** As a retail analytics engineer, I want the job to commit its bookmark after a successful run, so that the next run continues from the correct position.

#### Acceptance Criteria

1. WHEN the Curated_Writer successfully completes writing all Order_Records for the current run to the Curated_Dataset, THE Glue_Job SHALL commit the job exactly once.
2. IF the Curated_Writer does not successfully complete writing all Order_Records for the current run to the Curated_Dataset, THEN THE Glue_Job SHALL NOT commit the job.
3. WHEN the Glue_Job commits, THE Job_Bookmark SHALL advance to include every Order_Record processed in the current run and SHALL exclude every Order_Record not processed in the current run.
4. IF the Glue_Job fails at any point before committing, THEN THE Job_Bookmark SHALL retain the exact position recorded at the end of the prior successful run without partial advancement.
5. IF the Glue_Job commit operation fails, THEN THE Glue_Job SHALL terminate with a failure status, THE Job_Bookmark SHALL retain the position from the prior successful run, and THE Glue_Job SHALL surface an error indicating the commit failure.

### Requirement 5: Baseline Load Run

**User Story:** As an Operator, I want an initial baseline run to process all existing raw orders, so that the curated dataset starts complete.

#### Acceptance Criteria

1. WHEN the Glue_Job runs for the first time with no prior Job_Bookmark position, THE Glue_Job SHALL process every Order_Record present in the Source_Path at the moment the run starts.
2. WHILE a baseline run is executing, THE Glue_Job SHALL exclude any Order_Record that arrives in the Source_Path after the run start time from the current run's processing scope.
3. WHEN the baseline run completes, THE Curated_Writer SHALL produce a Curated_Dataset containing exactly one Order_Record in the output for each Order_Record read during the baseline run.
4. WHEN the baseline run completes, THE Curated_Writer SHALL produce a Curated_Dataset whose total Order_Record count equals the total count of Order_Records read from the Source_Path during that run.
5. WHEN the baseline run completes with all read Order_Records written to the Curated_Dataset, THE Glue_Job SHALL advance the Job_Bookmark position to mark all processed Order_Records as consumed.
6. IF the Source_Path contains zero Order_Records when the baseline run starts, THEN THE Glue_Job SHALL complete the run without producing any Order_Record in the Curated_Dataset and SHALL advance the Job_Bookmark to reflect a completed run with zero records processed.
7. IF an Order_Record read from the Source_Path is malformed, THEN THE Glue_Job SHALL exclude that record from the Curated_Dataset, continue processing the remaining Order_Records, and record an error indication identifying the count of malformed records rejected.

### Requirement 6: Zero-Record Re-Run

**User Story:** As an Operator, I want a re-run with no new data to process nothing, so that records are never reprocessed or duplicated.

#### Acceptance Criteria

1. WHEN the Glue_Job runs after a prior successful run AND zero Order_Records have been added to the Source_Path since the prior successful run completed, THE Glue_Job SHALL read exactly zero Order_Records for processing.
2. WHEN the Glue_Job processes zero Order_Records, THE Curated_Writer SHALL add exactly zero new records to the Curated_Dataset.
3. WHEN the Glue_Job processes zero Order_Records, THE Curated_Writer SHALL leave the total count and content of all pre-existing records in the Curated_Dataset unchanged, with zero records added, modified, or deleted.
4. WHEN the Glue_Job completes a run that processed zero Order_Records, THE Glue_Job SHALL terminate with a successful completion status.
5. IF the Glue_Job fails during a zero-Order_Record run, THEN THE Curated_Writer SHALL preserve the Curated_Dataset in its pre-run state with zero records added, modified, or deleted, and THE Glue_Job SHALL return a failure completion status.

### Requirement 7: Incremental Run After New Data

**User Story:** As an Operator, I want a subsequent run after adding new data to process only the new records, so that incremental behavior is proven.

#### Acceptance Criteria

1. WHEN Order_Records are added to the Source_Path after a prior successful run AND the Glue_Job runs again, THE Glue_Job SHALL process only the Order_Records added to the Source_Path since the prior successful run AND SHALL NOT reprocess any Order_Records that were processed in any prior successful run.
2. WHEN the incremental run completes successfully, THE Curated_Writer SHALL append to the Curated_Dataset exactly the set of Order_Records processed during the incremental run AND SHALL NOT add any Order_Record that already exists in the Curated_Dataset from a prior run.
3. IF no Order_Records have been added to the Source_Path since the prior successful run AND the Glue_Job runs again, THEN THE Glue_Job SHALL process zero Order_Records AND THE Curated_Writer SHALL leave the Curated_Dataset unchanged.
4. IF the incremental run fails before completion, THEN THE Curated_Writer SHALL NOT add any partial subset of the incremental Order_Records to the Curated_Dataset, THE Glue_Job SHALL preserve the prior successful run state so that the added Order_Records remain eligible for processing on the next run, AND THE Glue_Job SHALL produce an error indication that the incremental run did not complete.

### Requirement 8: Handling Updated and Late-Arriving Records

**User Story:** As a retail analytics engineer, I want updated versions of an existing order to be captured, so that status changes such as an order moving from PLACED to SHIPPED are reflected in the curated data.

#### Acceptance Criteria

1. WHEN an Order_Record with an `order_id` that was processed in a prior run is added to the Source_Path with an updated `status`, THE Glue_Job SHALL process the added Order_Record as an incremental record.
2. WHERE the reconciliation strategy is configured to retain the latest version, THE Transformation_Processor SHALL identify the current version of each `order_id` as the Order_Record with the most recent `order_ts`.
3. IF two or more Order_Records share the same `order_id` and the same `order_ts`, THEN THE Transformation_Processor SHALL select as the current version the Order_Record with the highest lexicographically-sorted `status` value, and IF the `status` values are also identical, THEN THE Transformation_Processor SHALL retain exactly one Order_Record and discard the duplicates.
4. WHERE the reconciliation strategy is configured to retain the latest version, THE Transformation_Processor SHALL exclude every superseded Order_Record version of each `order_id` from the curated output, such that the curated output contains exactly one Order_Record per `order_id`.
5. WHEN an Order_Record for `order_id` O-1002 with `status` PLACED is processed in one run and an Order_Record for `order_id` O-1002 with `status` SHIPPED and a more recent `order_ts` is processed in a subsequent run, THE Transformation_Processor SHALL retain only the SHIPPED Order_Record for O-1002 in the curated output.
6. THE design SHALL document the chosen strategy for reconciling multiple Order_Records that share the same `order_id`, including the tie-breaking rule applied when `order_ts` values are identical.

### Requirement 9: Scheduled Execution

**User Story:** As an Operator, I want the Glue job to run on a schedule, so that incremental processing occurs periodically without manual triggering.

#### Acceptance Criteria

1. THE Scheduler SHALL start the Glue_Job on a configured cadence expressed as a fixed interval between 1 hour and 24 hours.
2. WHEN a scheduled trigger fires, THE Scheduler SHALL start the Glue_Job with the configured Source_Path and Target_Path parameters.
3. IF a scheduled trigger fires while a previous Glue_Job invocation is still running, THEN THE Scheduler SHALL skip the new invocation and record that the trigger was skipped due to an in-progress run.
4. IF the Scheduler fails to start the Glue_Job when a scheduled trigger fires, THEN THE Scheduler SHALL record a start-failure indication identifying the failed trigger and SHALL leave the configured cadence unchanged for subsequent triggers.
5. THE design SHALL document the Scheduler trigger type, the configured cadence interval, and the configured Source_Path and Target_Path parameters passed to the Glue_Job.

### Requirement 10: Job Configuration Parameters

**User Story:** As an Operator, I want source and target locations supplied as parameters, so that the same job can be reused across environments.

#### Acceptance Criteria

1. WHEN the Glue_Job starts, THE Glue_Job SHALL resolve the `JOB_NAME`, `SOURCE_PATH`, and `TARGET_PATH` parameters from the supplied job arguments before any data processing begins.
2. IF one or more of the required parameters `JOB_NAME`, `SOURCE_PATH`, or `TARGET_PATH` is absent or resolves to an empty string, THEN THE Glue_Job SHALL terminate before processing any data and produce an error that names each missing or empty parameter.
3. IF `SOURCE_PATH` or `TARGET_PATH` is present but does not conform to the expected location format (a non-empty path string valid for the configured storage location), THEN THE Glue_Job SHALL terminate before processing any data and produce an error that names the invalid parameter and indicates the expected format.
4. WHILE all required parameters are resolved and valid, THE Glue_Job SHALL use the resolved `SOURCE_PATH` as the read location and the resolved `TARGET_PATH` as the write location for the duration of the run, without modifying either value.

### Requirement 11: Data Quality Validation

**User Story:** As a retail analytics engineer, I want incoming orders validated against data quality rules, so that malformed records are surfaced rather than silently written.

#### Acceptance Criteria

1. WHEN the Data_Quality_Validator evaluates an Order_Record, THE Data_Quality_Validator SHALL verify that `order_id`, `customer_id`, and `order_ts` are each present and contain a non-null value whose length is at least 1 character after leading and trailing whitespace is removed.
2. WHEN the Data_Quality_Validator evaluates an Order_Record, THE Data_Quality_Validator SHALL verify that `status` matches exactly one of the case-sensitive values PLACED, CANCELLED, or SHIPPED.
3. WHEN the Data_Quality_Validator evaluates an Order_Record, THE Data_Quality_Validator SHALL verify that `order_ts` is a valid ISO 8601 timestamp.
4. IF an Order_Record fails one or more data quality rules, THEN THE Data_Quality_Validator SHALL exclude the Order_Record from the valid output, retain the complete failing Order_Record, and record each rule that the Order_Record violated.
5. WHEN an Order_Record satisfies all data quality rules, THE Data_Quality_Validator SHALL forward the Order_Record unchanged to the valid output.

### Requirement 12: Monitoring and Alerting

**User Story:** As an Operator, I want run metrics and failure alerts, so that I can confirm incremental behavior and respond to failures.

#### Acceptance Criteria

1. WHEN a Glue_Job run completes successfully, THE Monitoring_Component SHALL record the count of Order_Records processed during that run, including a count of zero, associated with the identifier of that run.
2. WHEN the Monitoring_Component records the count of Order_Records processed for a run, THE Monitoring_Component SHALL associate the recorded count with the run identifier and the run completion timestamp.
3. IF a Glue_Job run fails, THEN THE Monitoring_Component SHALL emit a failure alert within 60 seconds of the failure that identifies the failed run by its run identifier and indicates the failure cause.

### Requirement 13: Documentation Deliverables

**User Story:** As a challenge participant, I want design and validation documentation, so that the solution's logic and incremental proof are recorded.

#### Acceptance Criteria

1. THE design documentation SHALL describe the Source_Path, including its location and data format.
2. THE design documentation SHALL describe the Target_Path, including its location and output format.
3. THE design documentation SHALL describe the transformation logic as an ordered list of each transformation step applied to Order_Records between the Source_Path and the Target_Path.
4. THE design documentation SHALL describe the Scheduler cadence, including the trigger type and the execution frequency.
5. THE validation documentation SHALL record, for the baseline run, the zero-record re-run, and the incremental run, the count of Order_Records processed in each run as a non-negative integer, with each count labeled by its corresponding run.
6. THE validation documentation SHALL record, for the zero-record re-run, a processed Order_Records count equal to zero.
