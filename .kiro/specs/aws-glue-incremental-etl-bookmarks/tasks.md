# Implementation Plan: AWS Glue Incremental ETL with Job Bookmarks

## Overview

This plan implements the design in `starter/glue_incremental_job.py`, preserving the starter
contract (`getResolvedOptions` → `SparkContext`/`GlueContext` → `Job` → `job.init` →
`job.commit`) and inserting the new pure logic layer and Glue I/O wrappers between `job.init`
and `job.commit`. Work proceeds bottom-up: the pure, Spark-independent helpers
(`resolve_and_validate_args`, `validate_record`, `transform_valid`, `partition_value`,
`dedup_view`) are implemented and property-tested first, then the thin Glue wrappers
(`read_incremental`, `write_curated`, `emit_run_metrics`), then the `main` orchestrator that
wires them together with commit-only-on-success control flow. Property-based tests use
`hypothesis` (minimum 100 iterations, one test per correctness property, tagged per property).
Finally the `docs/design.md` and `docs/validation.md` deliverables are populated.

Implementation language: **Python (PySpark)** — mandated by the design.

## Tasks

- [x] 1. Set up module scaffolding and test harness
  - [x] 1.1 Create test infrastructure and module constants
    - Add a `tests/` package with `conftest.py` and a shared `hypothesis` strategies module
      (`tests/strategies.py`) that generates: fully valid Order_Records; records missing/nulling
      each of the six fields; blank/whitespace `order_id`/`customer_id`/`order_ts`; unparseable
      `order_ts` strings; non-numeric and boundary/out-of-range `amount`; case-variant and
      out-of-enum `status`; empty vs non-empty `region`; and multisets with duplicate `order_id`
      (identical `order_ts` ties and full duplicates)
    - Add a `requirements-test.txt` pinning `hypothesis` and `pytest`; configure hypothesis
      profile with `max_examples=100`
    - In `starter/glue_incremental_job.py`, add module constants used throughout:
      `REQUIRED_PARAMS`, `PATH_PARAMS`, `S3_URI`, `RAW_READ_CTX="orders_raw_read"`,
      `VALID_STATUS`, `DEFAULT_PARTITION="__unknown__"`, `AMOUNT_MIN`, `AMOUNT_MAX`,
      `KEY_FIELDS`, `ALL_FIELDS`, `PARTITION_KEY`, and a `RUN_ID`
    - _Requirements: 1.2, 11.2, 3.4, 2.5_

- [x] 2. Implement parameter and path resolution
  - [x] 2.1 Implement `resolve_and_validate_args` and `_is_valid_s3_uri`
    - Resolve `JOB_NAME`, `SOURCE_PATH`, `TARGET_PATH` via `getResolvedOptions` before any read
    - Raise `ValueError` naming every missing/empty/blank-after-trim required parameter
    - Raise `ValueError` naming every path parameter that is not a well-formed `s3://bucket/key`
      reference, including the expected format
    - Return resolved values verbatim on success
    - _Requirements: 10.1, 10.2, 10.3, 10.4, 1.2_

  - [x]* 2.2 Write property test for parameter/path validation
    - **Property 7: Parameter and path validation fails closed before any processing**
    - Generate argument sets with one or more missing/empty/blank params or malformed `s3://`
      paths; assert `resolve_and_validate_args` raises and the error names every offender; assert
      no read/commit path is reached (use a spy for the read wrapper)
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 7`
    - **Validates: Requirements 10.2, 10.3**

- [x] 3. Implement data-quality validation
  - [x] 3.1 Implement validation helpers and `validate_record`
    - Implement `_parse_ts` (ISO 8601 UTC → datetime, else None), `_try_float`,
      `_amount_in_range`, and `_dedupe_preserving_order`
    - Implement `validate_record(row) -> list[str]` returning ordered violated rule ids
      (`missing_field:<f>`, `blank_key:<f>`, `bad_timestamp`, `bad_amount`, `bad_status`); empty
      list means valid; never raises
    - _Requirements: 2.2, 2.4, 2.6, 11.1, 11.2, 11.3, 11.4, 11.5, 5.7_

  - [x]* 3.2 Write property test for reject-based validation
    - **Property 2: Records violating any data-quality rule are rejected and reported while valid records are retained**
    - Generate mixed batches; assert every rule-violating record is flagged with every rule id it
      violates, valid records return `[]`, and validation completes without raising
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 2`
    - **Validates: Requirements 2.2, 2.4, 2.6, 5.7, 11.1, 11.2, 11.3, 11.4**

  - [x]* 3.3 Write property test for amount range bounds
    - **Property 3: Amount range validation honors the inclusive bounds**
    - Generate numeric amounts including boundaries; assert `_amount_in_range` accepts iff
      `0.00 <= amount <= 999,999,999.99`, boundaries accepted, just-outside rejected
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 3`
    - **Validates: Requirements 2.5, 2.6**

- [x] 4. Implement transformation and partition derivation
  - [x] 4.1 Implement `partition_value` and `transform_valid`
    - `partition_value(region)` returns `region` when non-empty else `DEFAULT_PARTITION`
    - `transform_valid(row)` maps a valid record to the curated schema, converting only
      `order_ts` (→ UTC timestamp) and `amount` (→ bounded double), passing all other fields
      through unchanged, deriving `partition_region`, and stamping `ingest_run_id`
    - _Requirements: 2.1, 2.3, 2.5, 2.7, 3.4_

  - [x]* 4.2 Write property test for partition derivation
    - **Property 4: Partition value derivation**
    - Generate records with empty and non-empty `region`; assert derived value equals `region`
      when non-empty and `__unknown__` when empty
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 4`
    - **Validates: Requirements 3.4**

  - [x]* 4.3 Write property test for valid-record preservation
    - **Property 1: Valid records are preserved into the curated schema**
    - Generate valid records; assert `order_id`/`customer_id`/`status`/`region` unchanged,
      `order_ts` equals the parsed instant, `amount` equals the double cast, and no other field
      is altered
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 1`
    - **Validates: Requirements 2.1, 2.3, 2.5, 2.7, 11.5**

- [x] 5. Implement batch transform and curated write
  - [x] 5.1 Implement `transform_records` and `write_curated`
    - `transform_records(df)` tags each record via `validate_record`, produces the curated
      DataFrame of valid records plus a rejects summary (`total` and `by_rule` counts), and never
      raises on bad records
    - `write_curated(glue_context, curated_df, target_path, partition_key)` returns 0 as a no-op
      on empty input, otherwise appends Parquet partitioned by `partition_region`; a write
      failure raises so the caller skips `job.commit`
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 4.1, 5.3, 5.4, 5.7, 6.2, 11.4_

  - [x]* 5.2 Write property test for output cardinality
    - **Property 5: Exactly one curated output record per valid transformed record**
    - Generate mixed batches; assert the count of curated output records equals the count of
      records satisfying every DQ rule
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 5`
    - **Validates: Requirements 3.1, 5.3, 5.4**

  - [x]* 5.3 Write property test for empty-input no-write
    - **Property 8: Empty input produces empty output with no curated write**
    - Drive an empty input set through the transform/write path with a stub writer; assert zero
      curated records and that the writer performs no write
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 8`
    - **Validates: Requirements 6.2, 6.3, 7.3**

- [x] 6. Implement reconciliation (latest-state) logic
  - [x] 6.1 Implement `dedup_view`
    - Collapse records to one survivor per `order_id`: max `order_ts` wins; tie broken by highest
      lexicographic `status`; full duplicate (`order_id`+`order_ts`+`status` identical) keeps
      exactly one; deterministic across repeated evaluation
    - _Requirements: 8.2, 8.3, 8.4_

  - [x]* 6.2 Write property test for reconciliation
    - **Property 6: Reconciliation selects one deterministic current record per order_id**
    - Generate multisets with duplicate `order_id`, identical-`order_ts` ties, and full
      duplicates; assert exactly one survivor per `order_id` chosen by the documented rules and
      that repeated evaluation is stable
    - Tag: `# Feature: aws-glue-incremental-etl-bookmarks, Property 6`
    - **Validates: Requirements 8.2, 8.3, 8.4**

  - [x]* 6.3 Write reconciliation example test
    - Example: O-1002 `PLACED` at an earlier `order_ts` then `SHIPPED` at a later `order_ts`
      reconciles to the `SHIPPED` record
    - _Requirements: 8.5_

- [x] 7. Implement bookmark-tracked read and monitoring
  - [x] 7.1 Implement `read_incremental`
    - Read newly-arrived JSON-lines files via `create_dynamic_frame.from_options`
      (`connection_type="s3"`, `format="json"`, `recurse=True`) using the constant
      `transformation_ctx=RAW_READ_CTX` so the bookmark key is identical on every run; returns an
      empty frame when no new files exist; source access errors propagate
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5_

  - [x] 7.2 Implement `emit_run_metrics`
    - Record processed-record count (including zero) with run id and completion timestamp on
      success; emit a failure indication with run id and cause on failure
    - _Requirements: 12.1, 12.2, 12.3_

- [x] 8. Implement orchestrator and wire components
  - [x] 8.1 Implement `main` with commit-only-on-success control flow
    - Call `resolve_and_validate_args(sys.argv)` before `job.init`; build
      `SparkContext`/`GlueContext`/`Job`; call `job.init(JOB_NAME, args)`
    - Wire `read_incremental` → `transform_records` → `write_curated`; emit SUCCESS metrics and
      call `job.commit()` exactly once only after a successful write (including the zero-record
      path); on any exception emit FAILURE metrics and re-raise so `job.commit()` is unreachable
    - Guard with `if __name__ == "__main__": main()`
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 6.4, 7.1, 7.2, 10.1_

  - [x]* 8.2 Write unit tests for commit control flow
    - Inject a writer/transform exception and assert `job.commit` is NOT called; assert
      `job.commit` IS called exactly once on success, including the zero-record path
    - _Requirements: 4.1, 4.2, 6.4, 6.5, 7.4_

  - [x]* 8.3 Write starter-contract unit tests
    - Assert the three params are resolved before any read, `job.init`/`job.commit` are invoked
      in order, and the read uses the constant `transformation_ctx`
    - _Requirements: 10.1, 10.4, 1.2_

- [x] 9. Checkpoint - Ensure all tests pass
  - Ensure all property and unit tests pass, ask the user if questions arise.

- [x] 10. Populate documentation deliverables
  - [x] 10.1 Populate `docs/design.md`
    - Write non-empty sections for: Raw_Source (location and JSON-lines format); Curated_Target
      (location and Parquet output format); transformation logic as an ordered step list;
      Scheduler cadence (trigger type and frequency); and the reconciliation strategy including
      the `order_ts` tie-break rule
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 8.6_

  - [x] 10.2 Populate `docs/validation.md`
    - Record the processed Order_Record count as a non-negative integer for the baseline run, the
      zero-record re-run, and the incremental run, each labeled by its run, with the zero-record
      re-run recorded as exactly 0
    - _Requirements: 13.5, 13.6_

- [x] 11. Final checkpoint - Ensure all tests pass
  - Ensure all tests pass and documentation deliverables are complete, ask the user if questions
    arise.

## Notes

- Tasks marked with `*` are optional test sub-tasks and can be skipped for a faster MVP; core
  implementation sub-tasks are never marked optional.
- Each task references specific requirement sub-clauses for traceability.
- Property tests use `hypothesis` with a minimum of 100 iterations and one test per correctness
  property, each tagged with its property number.
- Property tests target the pure logic layer (params/paths, validation, transformation, partition
  derivation, output cardinality, reconciliation, empty-input); bookmark semantics, S3
  append/immutability, scheduler behavior, and metric/alert emission are covered by
  example/integration tests and the three-run validation captured in `docs/validation.md`.
- Checkpoints ensure incremental validation.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1", "2.1"] },
    { "id": 1, "tasks": ["3.1", "2.2"] },
    { "id": 2, "tasks": ["4.1", "3.2"] },
    { "id": 3, "tasks": ["5.1", "3.3", "4.2"] },
    { "id": 4, "tasks": ["6.1", "4.3", "5.2"] },
    { "id": 5, "tasks": ["7.1", "5.3", "6.2"] },
    { "id": 6, "tasks": ["7.2", "6.3"] },
    { "id": 7, "tasks": ["8.1"] },
    { "id": 8, "tasks": ["8.2", "10.1", "10.2"] },
    { "id": 9, "tasks": ["8.3"] }
  ]
}
```
