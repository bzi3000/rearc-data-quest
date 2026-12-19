"""Gold thin star, PySpark primary (D3c, D3d). All dimensional modeling lives in Gold.

- gold.fact_productivity_quarterly: current quarterly values (Q01-Q04), one row per series/year/quarter.
- gold.dim_series: one row per series with current labels only (D3h) and a readable series_label.
- gold.population_by_year: US population by year.

Silver keeps SCD2 history; "current" means __END_AT IS NULL.
"""
from _config import fqn, spark_session
from pyspark import pipelines as dp
from pyspark.sql import functions as F


def current(table: str):
    """Current rows of a Silver SCD2 table, without the SCD2 columns."""
    return (
        spark_session().read.table(fqn("silver", table))
        .where(F.col("__END_AT").isNull())
        .drop("__START_AT", "__END_AT")
    )


@dp.materialized_view(
    name=fqn("gold", "fact_productivity_quarterly"),
    comment="Current BLS productivity values by series, year and quarter (Q01-Q04).",
)
def fact_productivity_quarterly():
    return current("bls_pr_quarterly").select(
        "series_id",
        "year",
        "period",
        F.substring("period", 2, 2).cast("int").alias("quarter"),
        "value",
        "footnote_codes",
    )


@dp.materialized_view(
    name=fqn("gold", "dim_series"),
    comment="BLS series with current human-readable labels (sector, class, measure, duration).",
)
def dim_series():
    sector = current("bls_sector").select("sector_code", "sector_name")
    klass = current("bls_class").select("class_code", "class_text")
    measure = current("bls_measure").select("measure_code", "measure_text")
    duration = current("bls_duration").select("duration_code", "duration_text")
    seasonal = current("bls_seasonal").select(F.col("seasonal_code").alias("seasonal"), "seasonal_text")
    return (
        current("bls_series")
        .join(sector, "sector_code", "left")
        .join(klass, "class_code", "left")
        .join(measure, "measure_code", "left")
        .join(duration, "duration_code", "left")
        .join(seasonal, "seasonal", "left")
        .select(
            "series_id",
            F.concat_ws(" | ", "sector_name", "class_text", "measure_text", "duration_text").alias("series_label"),
            "sector_code", "sector_name",
            "class_code", "class_text",
            "measure_code", "measure_text",
            "duration_code", "duration_text",
            F.col("seasonal").alias("seasonal_code"), "seasonal_text",
            "base_year", "begin_year", "begin_period", "end_year", "end_period",
        )
    )


@dp.materialized_view(name=fqn("gold", "population_by_year"), comment="US population by year (DataUSA).")
def population_by_year():
    return spark_session().read.table(fqn("silver", "population_by_year")).select("year", "population")
