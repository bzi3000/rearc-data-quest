"""Gold answers, PySpark primary. Must match src/pipeline/gold/sql/answers.sql (parity test).

- gold.q1_population_stats: mean and stddev of US population, 2013-2018 inclusive.
- gold.q2_best_year_by_series: best year per series_id (max sum of value), with label and
  quarter_count (no imputation, D3e).
- gold.q3_prs30006032_q01_with_population: value per year joined to population where available.
"""
from pyspark import pipelines as dp  # noqa: F401

# TODO (Sat 19 Dec)
