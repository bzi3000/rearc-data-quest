"""Silver population: typed (year INT, population BIGINT) from the newest DataUSA version.

DataUSA is re-fetched daily and landed only when it changes, so the newest version is the
current truth; older versions stay in Bronze for audit.
"""
from _config import fqn, spark_session
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from transforms import population_rows


@dp.materialized_view(name=fqn("silver", "population_by_year"), comment="US population by year (DataUSA ACS).")
@dp.expect_or_drop("year_present", "year IS NOT NULL")
@dp.expect_or_drop("population_present", "population IS NOT NULL")
def population_by_year():
    b = spark_session().read.table(fqn("bronze", "datausa_population"))
    newest = b.agg(F.max("_ingested_at").alias("_ingested_at"))
    return population_rows(b.join(newest, "_ingested_at")).select(
        "year", "population", "nation", "nation_id"
    )
