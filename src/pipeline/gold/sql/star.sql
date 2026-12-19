-- Gold thin star, Spark SQL alternative (D3c). Same tables and columns as gold/pyspark/star.py.
-- Selected when the bundle variable gold_impl = sql. ${...} are pipeline configuration values.

CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.fact_productivity_quarterly
COMMENT 'Current BLS productivity values by series, year and quarter (Q01-Q04).'
AS SELECT
  series_id,
  year,
  period,
  CAST(substring(period, 2, 2) AS INT) AS quarter,
  value,
  footnote_codes
FROM ${rq.catalog}.${rq.silver_schema}.bls_pr_quarterly
WHERE __END_AT IS NULL;

CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.dim_series
COMMENT 'BLS series with current human-readable labels (sector, class, measure, duration).'
AS SELECT
  s.series_id,
  concat_ws(' | ', sec.sector_name, cls.class_text, m.measure_text, d.duration_text) AS series_label,
  s.sector_code, sec.sector_name,
  s.class_code, cls.class_text,
  s.measure_code, m.measure_text,
  s.duration_code, d.duration_text,
  s.seasonal AS seasonal_code, sea.seasonal_text,
  s.base_year, s.begin_year, s.begin_period, s.end_year, s.end_period
FROM ${rq.catalog}.${rq.silver_schema}.bls_series s
LEFT JOIN ${rq.catalog}.${rq.silver_schema}.bls_sector sec
  ON sec.sector_code = s.sector_code AND sec.__END_AT IS NULL
LEFT JOIN ${rq.catalog}.${rq.silver_schema}.bls_class cls
  ON cls.class_code = s.class_code AND cls.__END_AT IS NULL
LEFT JOIN ${rq.catalog}.${rq.silver_schema}.bls_measure m
  ON m.measure_code = s.measure_code AND m.__END_AT IS NULL
LEFT JOIN ${rq.catalog}.${rq.silver_schema}.bls_duration d
  ON d.duration_code = s.duration_code AND d.__END_AT IS NULL
LEFT JOIN ${rq.catalog}.${rq.silver_schema}.bls_seasonal sea
  ON sea.seasonal_code = s.seasonal AND sea.__END_AT IS NULL
WHERE s.__END_AT IS NULL;

CREATE OR REFRESH MATERIALIZED VIEW ${rq.catalog}.${rq.gold_schema}.population_by_year
COMMENT 'US population by year (DataUSA).'
AS SELECT year, population
FROM ${rq.catalog}.${rq.silver_schema}.population_by_year;
