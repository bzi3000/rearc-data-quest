"""Gold data-quality views that feed SQL Alerts (D3e, D2c). They report; they never fail the run (D4d).

- gold.dq_missing_quarters: historical series-years with fewer than 4 quarters. Excludes the
  latest year in the data (Q4 not yet published) and partial first/last years of a series per
  pr.series begin_period/end_period.
- gold.dq_removed_series: series BLS no longer publishes (no current row in Silver SCD2).
"""
from _config import fqn, spark_session
from pyspark import pipelines as dp
from pyspark.sql import functions as F

ALL_QUARTERS = F.array(*[F.lit(q) for q in ("Q01", "Q02", "Q03", "Q04")])


@dp.materialized_view(name=fqn("gold", "dq_missing_quarters"), comment="Historical series-years missing quarters.")
def dq_missing_quarters():
    spark = spark_session()
    fact = spark.read.table(fqn("gold", "fact_productivity_quarterly"))
    series = spark.read.table(fqn("gold", "dim_series")).select("series_id", "begin_year", "begin_period",
                                                                 "end_year", "end_period")
    latest_year = fact.agg(F.max("year").alias("latest_year"))
    yearly = fact.groupBy("series_id", "year").agg(
        F.countDistinct("period").alias("quarter_count"),
        F.array_sort(F.array_except(ALL_QUARTERS, F.collect_set("period"))).alias("missing_periods"),
    )
    partial_first = (F.col("year") == F.col("begin_year")) & (F.col("begin_period") > "Q01")
    partial_last = (F.col("year") == F.col("end_year")) & (F.col("end_period") < "Q04")
    return (
        yearly.crossJoin(latest_year)
        .join(series, "series_id", "left")
        .where(
            (F.col("quarter_count") < 4)
            & (F.col("year") < F.col("latest_year"))
            & ~F.coalesce(partial_first, F.lit(False))
            & ~F.coalesce(partial_last, F.lit(False))
        )
        .select("series_id", "year", "quarter_count", "missing_periods")
    )


@dp.materialized_view(name=fqn("gold", "dq_removed_series"), comment="Series removed by BLS (no current row).")
def dq_removed_series():
    s = spark_session().read.table(fqn("silver", "bls_series"))
    return (
        s.groupBy("series_id")
        .agg(
            F.max(F.when(F.col("__END_AT").isNull(), 1).otherwise(0)).alias("_is_current"),
            F.max("__END_AT").alias("removed_at_version"),
        )
        .where("_is_current = 0")
        .drop("_is_current")
    )
