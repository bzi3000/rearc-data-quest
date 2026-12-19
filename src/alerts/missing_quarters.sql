-- SQL Alert: rq - historical missing quarters (D3e). Fires when issue_count > 0.
-- Historical series-years with fewer than 4 quarters (latest year and partial first/last years excluded).
-- Reference copy: the deployed query is in resources/alerts.yml (bundle ${...} substitutions).
SELECT count(*) AS issue_count
FROM ${var.catalog}.${resources.schemas.gold.name}.dq_missing_quarters
