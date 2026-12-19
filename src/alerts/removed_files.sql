-- SQL Alert: rq - BLS files removed from source (D23). Fires when issue_count > 0.
-- BLS files whose latest manifest row is 'removed'. Landed copies are kept and every downstream
-- table keeps its last good version; the alert repeats daily until BLS restores the file.
-- Reference copy: the deployed query is in resources/alerts.yml (bundle ${...} substitutions).
SELECT count(*) AS issue_count FROM (
  SELECT source_path, max_by(status, ingested_at) AS latest_status
  FROM ${var.catalog}.${resources.schemas.landing.name}.ingest_manifest
  WHERE source = 'bls'
  GROUP BY source_path
) WHERE latest_status = 'removed'
