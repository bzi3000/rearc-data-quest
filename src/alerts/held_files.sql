-- SQL Alert: rq - BLS files held by row-drop guard (D4d). Fires when issue_count > 0.
-- BLS files whose latest manifest row is 'held' (row count dropped more than row_drop_threshold).
-- Reference copy: the deployed query is in resources/alerts.yml (bundle ${...} substitutions).
SELECT count(*) AS issue_count FROM (
  SELECT source_path, max_by(status, ingested_at) AS latest_status
  FROM ${var.catalog}.${resources.schemas.landing.name}.ingest_manifest
  WHERE source = 'bls'
  GROUP BY source_path
) WHERE latest_status = 'held'
