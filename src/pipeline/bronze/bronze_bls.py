"""Bronze BLS tables (D3a): Auto Loader over the immutable landing folders, every column as text.

One streaming table per file family the model uses:
  bronze.bls_pr_data      <- bls/pr/pr.data.*/ingested_at=*/   (all data files, all versions)
  bronze.bls_pr_series    <- bls/pr/pr.series/...
  bronze.bls_pr_<lookup>  <- bls/pr/pr.<lookup>/...            (class, duration, footnote, ...)
Every landed version is loaded once (Auto Loader checkpoints), including versions held by the
row-drop guard; Silver decides which versions count by reading the manifest. Files that aren't
tabular (pr.txt, pr.contacts) stay in the Volume only. Expectations warn, never drop (D3a).
"""
from _config import fqn, spark_session, volume_root
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from transforms import LOOKUP_KEYS, ingested_at_from_path, trim_column_names


def read_bls(file_glob: str):
    """Stream every landed version of the matching BLS files as all-string columns."""
    df = (
        spark_session().readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("sep", "\t")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")  # everything as STRING
        .option("cloudFiles.partitionColumns", "")  # don't turn ingested_at=... into a column
        .option("cloudFiles.schemaEvolutionMode", "rescue")  # new columns land in _rescued_data
        .load(f"{volume_root()}/bls/pr/{file_glob}/ingested_at=*/*")
    )
    return trim_column_names(df).select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        ingested_at_from_path(F.col("_metadata.file_path")).alias("_ingested_at"),
    )


@dp.table(name=fqn("bronze", "bls_pr_data"), comment="Raw BLS pr.data.* rows, all versions, all text.")
@dp.expect("series_id_present", "series_id IS NOT NULL")
@dp.expect("year_present", "year IS NOT NULL")
@dp.expect("period_present", "period IS NOT NULL")
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def bls_pr_data():
    return read_bls("pr.data.*")


@dp.table(name=fqn("bronze", "bls_pr_series"), comment="Raw BLS pr.series rows, all versions, all text.")
@dp.expect("series_id_present", "series_id IS NOT NULL")
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def bls_pr_series():
    return read_bls("pr.series")


def _lookup_table(name: str):
    @dp.table(name=fqn("bronze", f"bls_pr_{name}"), comment=f"Raw BLS pr.{name} rows, all versions, all text.")
    @dp.expect("no_rescued_data", "_rescued_data IS NULL")
    def _bronze_lookup():
        return read_bls(f"pr.{name}")


for _name in LOOKUP_KEYS:
    _lookup_table(_name)
