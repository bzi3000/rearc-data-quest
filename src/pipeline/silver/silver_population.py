"""Silver population: typed (year INT, population BIGINT) from the newest DataUSA version.

DataUSA is re-fetched daily and landed only when it changes, so the newest version is the
current truth; older versions stay in Bronze for audit.

Rows whose year or population can't be parsed are not dropped quietly and don't fail the update
(D20): they go to silver.population_quarantine with a reason, which can feed an alert.
"""
from _config import fqn, spark_session
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from transforms import population_rows

VALID = F.col("year").isNotNull() & F.col("population").isNotNull()


def newest_population_rows():
    b = spark_session().read.table(fqn("bronze", "datausa_population"))
    newest = b.agg(F.max("_ingested_at").alias("_ingested_at"))
    latest = b.join(newest, "_ingested_at")
    return population_rows(latest.select("raw_json")).crossJoin(latest.select("_source_file", "_ingested_at"))


@dp.materialized_view(name=fqn("silver", "population_by_year"), comment="US population by year (DataUSA ACS).")
def population_by_year():
    return newest_population_rows().where(VALID).select("year", "population", "nation", "nation_id")


@dp.materialized_view(
    name=fqn("silver", "population_quarantine"),
    comment="DataUSA records from the newest version whose year or population could not be parsed (D20).",
)
def population_quarantine():
    return newest_population_rows().where(~VALID).select(
        "year", "population", "nation", "nation_id",
        F.when(F.col("year").isNull(), "unparseable year").otherwise("unparseable population").alias("reason"),
        "_source_file", "_ingested_at",
    )
