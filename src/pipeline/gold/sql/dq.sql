-- Gold data-quality views, Spark SQL alternative. Same as gold/pyspark/dq.py.

CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.dq_missing_quarters
COMMENT 'Historical series-years missing quarters.'
AS WITH yearly AS (
  SELECT
    series_id, year,
    count(DISTINCT period) AS quarter_count,
    array_sort(array_except(array('Q01', 'Q02', 'Q03', 'Q04'), collect_set(period))) AS missing_periods
  FROM ${rq.catalog}.${rq.gold_schema}.fact_productivity_quarterly
  GROUP BY series_id, year
), latest AS (
  SELECT max(year) AS latest_year FROM ${rq.catalog}.${rq.gold_schema}.fact_productivity_quarterly
)
SELECT y.series_id, y.year, y.quarter_count, y.missing_periods
FROM yearly y
CROSS JOIN latest l
LEFT JOIN ${rq.catalog}.${rq.gold_schema}.dim_series d ON d.series_id = y.series_id
WHERE y.quarter_count < 4
  AND y.year < l.latest_year
  AND NOT coalesce(y.year = d.begin_year AND d.begin_period > 'Q01', false)
  AND NOT coalesce(y.year = d.end_year AND d.end_period < 'Q04', false);

CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.dq_removed_series
COMMENT 'Series removed by BLS (no current row).'
AS SELECT series_id, max(__END_AT) AS removed_at_version
FROM ${rq.catalog}.${rq.silver_schema}.bls_series
GROUP BY series_id
HAVING max(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END) = 0;
