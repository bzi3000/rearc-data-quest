"""Bronze DataUSA population (D3a): one row per landed JSON version, kept as raw text."""
from _config import fqn, spark_session, volume_root
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from transforms import ingested_at_from_path


@dp.table(name=fqn("bronze", "datausa_population"), comment="Raw DataUSA population JSON, one row per version.")
@dp.expect("json_present", "raw_json IS NOT NULL")
def datausa_population():
    return (
        spark_session().readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")
        .option("cloudFiles.partitionColumns", "")
        .load(f"{volume_root()}/datausa/population/ingested_at=*/*")
        .select(
            F.col("value").alias("raw_json"),
            F.col("_metadata.file_path").alias("_source_file"),
            ingested_at_from_path(F.col("_metadata.file_path")).alias("_ingested_at"),
        )
    )
