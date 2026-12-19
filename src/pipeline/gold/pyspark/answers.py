"""Gold answers, PySpark primary. Must match gold/sql/answers.sql (tests/parity).

- gold.q1_population_stats: mean and standard deviation of US population, 2013-2018 inclusive.
  population_stddev is the sample standard deviation (Spark's stddev); the population version
  is included as population_stddev_pop so the choice is visible.
- gold.q2_best_year_by_series: for every series, the year with the largest sum of quarterly
  values (Q01-Q04 only; the Q05 annual average lives in a separate Silver table, D3b). Ties go
  to the earliest year. quarter_count shows how many quarters the sum covers; no imputation (D3e).
- gold.q3_prs30006032_q01_with_population: PRS30006032 Q01 value per year with that year's
  population where available (left join), plus population_available (D21). DataUSA ACS 1-year
  starts in 2013, has no 2020 release, and recent years publish late, so nulls are expected.
"""
from _config import fqn, spark_session
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


def gold(table: str):
    return spark_session().read.table(fqn("gold", table))


@dp.materialized_view(name=fqn("gold", "q1_population_stats"), comment="Q1: US population mean/stddev 2013-2018.")
def q1_population_stats():
    return (
        gold("population_by_year")
        .where(F.col("year").between(2013, 2018))
        .agg(
            F.min("year").alias("from_year"),
            F.max("year").alias("to_year"),
            F.count("*").alias("year_count"),
            F.avg("population").alias("population_mean"),
            F.stddev_samp("population").alias("population_stddev"),
            F.stddev_pop("population").alias("population_stddev_pop"),
        )
    )


@dp.materialized_view(
    name=fqn("gold", "q2_best_year_by_series"),
    comment="Q2: best year per series (largest sum of quarterly values), with a readable label.",
)
def q2_best_year_by_series():
    yearly = gold("fact_productivity_quarterly").groupBy("series_id", "year").agg(
        F.sum("value").alias("value"),
        F.countDistinct("period").alias("quarter_count"),
    )
    w = Window.partitionBy("series_id").orderBy(F.col("value").desc(), F.col("year").asc())
    best = yearly.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    labels = gold("dim_series").select("series_id", "series_label", "measure_text", "sector_name", "duration_text")
    return best.join(labels, "series_id", "left").select(
        "series_id", "series_label", "year", "value", "quarter_count",
        (F.col("quarter_count") == 4).alias("is_complete_year"),
        "measure_text", "sector_name", "duration_text",
    )


@dp.materialized_view(
    name=fqn("gold", "q3_prs30006032_q01_with_population"),
    comment="Q3: PRS30006032 Q01 value by year, joined to US population where available.",
)
def q3_prs30006032_q01_with_population():
    f = gold("fact_productivity_quarterly").where((F.col("series_id") == "PRS30006032") & (F.col("period") == "Q01"))
    return f.join(gold("population_by_year"), "year", "left").select(
        "series_id", "year", "period", "value", "population",
        F.col("population").isNotNull().alias("population_available"),
    )
