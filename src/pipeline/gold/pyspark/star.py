"""Gold thin star, PySpark primary (D3d): materialized views.

- gold.fact_productivity_quarterly
- gold.dim_series (current labels only, D3h; human-readable label from sector/measure/class/duration)
- gold.population_by_year
"""
from pyspark import pipelines as dp  # noqa: F401

# TODO (Sat 19 Dec)
