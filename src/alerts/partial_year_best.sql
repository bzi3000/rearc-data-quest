-- SQL Alert: rq - best year is a partial year (D19). Fires when issue_count > 0.
-- Q2 best years with fewer than 4 quarters. Allowed to win, but worth a look (missing or misreported data).
-- Reference copy: the deployed query is in resources/alerts.yml (bundle ${...} substitutions).
SELECT count(*) AS issue_count
FROM ${var.catalog}.${resources.schemas.gold.name}.q2_best_year_by_series
WHERE NOT is_complete_year
