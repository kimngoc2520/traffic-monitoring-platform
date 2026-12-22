# Silver v5.2: R2 (Bronze) -> Spark -> MinIO (Silver)

## Apply
Copy over the repo, delete v3's `src/streaming/quarantine.py` and
`docker-compose-silver-snippet.yml` (replaced by `docker-compose.silver.yml`).
Install requirements-silver.txt in the Spark image, create the MinIO bucket, fill R2/MinIO vars.

    spark-submit src/streaming/silver.py --source tomtom --date 2026-12-20
    spark-submit src/streaming/silver.py --source weather --date 2026-12-20 [--force]

    pytest tests/unit      # 14 tests, local Spark, no R2/MinIO needed

## What changed vs v4 (review P0/P1/P2)
- P0.1 Bronze is streamed in 4 MB chunks R2 -> MinIO staging (driver RAM = one chunk), then read with
  `spark.read.text` (distributed). Skip check uses the R2 ETag+size, so an unchanged day downloads nothing.
- P0.2 (v5.1: rollback no longer deletes the old partition when the first rename fails)
- P0.2 Silver is written to `silver/_staging/...`, validated (columns + row count), then published by a
  reversible swap: marker removed -> old partition parked in `silver/_backup/` -> staging moved in -> new
  `_SUCCESS.json`. Any failure restores the old partition and marker. Tests cover a crash during publish
  and a run with zero valid rows. NOTE: s3a directory rename is copy+delete, so the swap is short but
  NOT atomic; readers must only read a date partition whose `_SUCCESS.json` exists.
- P0.3 TomTom completeness: `current_speed` required (else quarantine). `free_flow_speed` NULL/0 is allowed
  (agreed rule: speed_ratio = NULL). Other NULLs (travel times, confidence, coordinates, road_closure)
  are counted as warnings in the quality report. Edit `REQUIRED` in tomtom_processor.py to change this.
- P1.3 Dedup conflict now ADDS `EVENT_ID_CONTENT_CONFLICT` to the row's existing errors.
- P1.2 Contract test checks exact names, order and types of TomTom (22) and Weather (48 + 4 extra = 52).
- P1.4 Marker has status, source, date, run id, versions, bronze fingerprint and all counts.
- P2 Quality report: completeness, validity errors, uniqueness, plausibility ranges, warnings.
  Processing log: input URI/fingerprint/sha256, schema version, Spark app id, per-step status,
  sequential `run_001.json`, `run_002.json`, ... Pinned boto3/pytest. Compose override is a valid file.

## Not changed on purpose
- No `join_key` column in Silver: the agreed schema has 22 TomTom columns and lists the composite key
  as a key only. `common/keys.py: with_join_key()` builds it for Gold.

## For the team to confirm
- `_SUCCESS.json` (the folder diagram shows `_SUCCESS`, the table says `_SUCCESS.json`; Bronze uses .json).
- `silver/_quarantine/`, `_staging/`, `_backup/` sit beside `_metadata/` (not in the agreed tree).
- Bronze (R2) and Silver (MinIO) use separate buckets/credentials (R2_BUCKET vs MINIO_BUCKET).
- Time features are UTC; Gold adds local-time columns.

## Not included / not verified
Camera, Kafka, Dagster. Tested only on local Spark (local folders), NOT against real R2, MinIO or the
Spark cluster: the s3a path (hadoop-aws 3.3.4) and boto3 R2 streaming still need a smoke test.

## v5.2 changes (from review of v5.1)
- Quarantine and quality report are staged and replace the published ones only AFTER Silver is
  published. A failed run writes `quality_reports/.../failed_run_<run_id>.json` and keeps its
  quarantine rows in `silver/_quarantine_failed/` instead of overwriting the last good run.
- After Silver is published, bookkeeping (quarantine, report, schema json, checkpoint) failing is
  recorded as `metadata_status` in the log; Silver stays `success`. A rerun is safe.
- The Bronze copy is rejected if bytes copied != object size.
- Weather: `...T10:00Z` (zone but no seconds) is normalised before parsing; Spark returns NULL otherwise.
  Tests cover Z, +07:00, -0500 and negative `utc_offset_seconds`.
- Publish rollback only undoes what actually happened (v5.1).

## Deliberately NOT done
- `current_speed` stays nullable in the schema: the agreed TomTom schema says nullable. It is
  rejected by the validation rule `REQUIRED` instead. Team decides whether to change the contract.
- No partition lock in code: S3A has no atomic create-if-absent. Allow one run per source/date at a
  time in the orchestrator (e.g. a Dagster concurrency limit).
- `join_key` stays a Gold concern (IDs are controlled values, so `|` collisions are theoretical).
