-- SQL Alert: rq - series removed by BLS (D2c). Fires when issue_count > 0.
-- Series that lost their current row in Silver within the last 2 days.
-- Reference copy: the deployed query is in resources/alerts.yml (bundle ${...} substitutions).
SELECT count(*) AS issue_count
FROM ${var.catalog}.${resources.schemas.gold.name}.dq_removed_series
WHERE removed_at_version >= unix_timestamp() - 2 * 86400
