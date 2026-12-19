"""Snapshot sources for AUTO CDC FROM SNAPSHOT (D3f).

Each BLS file is a full snapshot. The manifest (landing.ingest_manifest) lists every landed
version; only versions with status 'current' count, so files held by the row-drop guard (D4d)
never reach Silver. A 'removed' row (file gone from BLS, D23) is a tombstone, not an empty
snapshot, so each Silver table keeps its last good version until BLS restores the file. Snapshot
versions are the landing time as epoch seconds, so SCD2 __START_AT/__END_AT tell you which
ingestion introduced or closed a row.
"""
from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from transforms import trim_column_names, trim_values


def current_versions(spark, manifest_fqn: str, source_path: str) -> list[tuple[int, str]]:
    """[(version, landed_path)] for 'current' versions of one BLS file, oldest first."""
    try:
        manifest = spark.read.table(manifest_fqn)
    except Exception as e:
        raise RuntimeError(
            f"Cannot read the ingest manifest {manifest_fqn}. It is created by the ingest service "
            "principal on its first run; the pipeline's run-as identity needs SELECT on it (granted "
            "at schema level in databricks.yml for dev). Run the ingest workflow first if it doesn't "
            f"exist yet. Underlying error: {e}"
        ) from e
    rows = (
        manifest.where((F.col("source") == "bls") & (F.col("source_path") == source_path) & (F.col("status") == "current"))
        .select(F.unix_timestamp("ingested_at").alias("v"), "landed_path")
        .orderBy("v")
        .collect()
    )
    return [(int(r.v), r.landed_path) for r in rows]


def read_bls_file(spark, path: str) -> DataFrame:
    """Batch-read one landed BLS file: all strings, trimmed names and values."""
    raw = spark.read.option("sep", "\t").option("header", "true").csv(path)
    return trim_values(trim_column_names(raw))


def snapshot_source(
    spark,
    versions: Callable[[], list[tuple[int, str]]],
    transform: Callable[[DataFrame], DataFrame],
) -> Callable[[int | None], tuple[DataFrame, int] | None]:
    """Build the next_snapshot_and_version callback: return the oldest version newer than the
    last one processed, or None when caught up."""

    def next_snapshot_and_version(latest: int | None):
        for version, path in versions():
            if latest is None or version > latest:
                return transform(read_bls_file(spark, path)), version
        return None

    return next_snapshot_and_version
