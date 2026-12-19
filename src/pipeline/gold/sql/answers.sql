-- Gold answers, Spark SQL alternative. Must match gold/pyspark/answers.py (tests/parity).

-- Q1: mean and standard deviation of US population, 2013-2018 inclusive.
-- population_stddev is the sample standard deviation; population_stddev_pop is shown for contrast.
CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.q1_population_stats
COMMENT 'Q1: US population mean/stddev 2013-2018.'
AS SELECT
  min(year) AS from_year,
  max(year) AS to_year,
  count(*) AS year_count,
  avg(population) AS population_mean,
  stddev_samp(population) AS population_stddev,
  stddev_pop(population) AS population_stddev_pop
FROM ${rq.catalog}.${rq.gold_schema}.population_by_year
WHERE year BETWEEN 2013 AND 2018;

-- Q2: best year per series = largest sum of quarterly values (Q01-Q04), ties to the earliest year.
CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.q2_best_year_by_series
COMMENT 'Q2: best year per series (largest sum of quarterly values), with a readable label.'
AS WITH yearly AS (
  SELECT series_id, year, sum(value) AS value, count(DISTINCT period) AS quarter_count
  FROM ${rq.catalog}.${rq.gold_schema}.fact_productivity_quarterly
  GROUP BY series_id, year
), best AS (
  SELECT * FROM yearly
  QUALIFY row_number() OVER (PARTITION BY series_id ORDER BY value DESC, year ASC) = 1
)
SELECT
  b.series_id, d.series_label, b.year, b.value, b.quarter_count,
  b.quarter_count = 4 AS is_complete_year,
  d.measure_text, d.sector_name, d.duration_text
FROM best b
LEFT JOIN ${rq.catalog}.${rq.gold_schema}.dim_series d ON d.series_id = b.series_id;

-- Q3: PRS30006032 Q01 value per year, with population where available, plus population_available (D21).
CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.q3_prs30006032_q01_with_population
COMMENT 'Q3: PRS30006032 Q01 value by year, joined to US population where available.'
AS SELECT f.series_id, f.year, f.period, f.value, p.population,
  p.population IS NOT NULL AS population_available
FROM ${rq.catalog}.${rq.gold_schema}.fact_productivity_quarterly f
LEFT JOIN ${rq.catalog}.${rq.gold_schema}.population_by_year p ON p.year = f.year
WHERE f.series_id = 'PRS30006032' AND f.period = 'Q01';
