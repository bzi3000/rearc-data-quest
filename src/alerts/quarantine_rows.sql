-- SQL Alert: rq - new quarantined rows (D3g, D20). Fires when issue_count > 0.
-- BLS rows with bad keys ingested in the last day, plus unparseable DataUSA records in the newest version.
-- Reference copy: the deployed query is in resources/alerts.yml (bundle ${...} substitutions).
SELECT
  (SELECT count(*) FROM ${var.catalog}.${resources.schemas.silver.name}.bls_pr_quarantine
   WHERE _ingested_at >= current_timestamp() - INTERVAL 1 DAY)
  + (SELECT count(*) FROM ${var.catalog}.${resources.schemas.silver.name}.population_quarantine)
  AS issue_count
