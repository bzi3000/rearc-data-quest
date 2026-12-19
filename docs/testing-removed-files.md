# Testing removed-file handling on dev (D23, D24)

The ingest workflow has a dev-only input, `simulate_removed`, that hides the named files from the
BLS listing. Ingestion then takes the same path it would if BLS really dropped them. Nothing is
deleted anywhere. The workflow and `ingestion.run` both refuse the input outside dev.

Names below use the dev schemas (`dev_databricks_*`) in `rearc_quest_dev`.

## Run 1: hide a file
1. Actions > ingest > Run workflow: environment `dev`, simulate_removed `pr.footnote`.
2. The log shows `SIMULATION: hiding pr.footnote` and `REMOVED from source: pr.footnote`.
3. The manifest has the tombstone:
   ```sql
   SELECT source_path, status, status_reason, ingested_at, landed_path
   FROM rearc_quest_dev.dev_databricks_landing.ingest_manifest
   WHERE source_path = 'pr.footnote' ORDER BY ingested_at DESC;
   ```
4. Silver keeps its last good version. Start a pipeline update (not a full refresh) if the job
   skipped it, then check that the rows are still current:
   ```sql
   SELECT count(*) FROM rearc_quest_dev.dev_databricks_silver.bls_footnote WHERE __END_AT IS NULL;
   ```
5. SQL > Alerts > **rq - BLS files removed from source** > Run now. It triggers and emails the alert
   address.

## Run 2: bring it back
1. Run the workflow again on `dev` with simulate_removed empty.
2. The manifest's latest `pr.footnote` row is `current` again, with a new landed path.
3. The Silver count is unchanged (same bytes, so no SCD2 changes).
4. Run the alert again: it shows OK. Alerts don't email on OK (`notify_on_ok: false`).
