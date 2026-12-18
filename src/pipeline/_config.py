"""Pipeline configuration helpers. Values come from the pipeline `configuration` block.

Lives in the pipeline root_path (not in a library glob), so pipeline source files can import it.
"""
from __future__ import annotations

from pyspark.sql import SparkSession


def spark_session() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def conf(key: str) -> str:
    return spark_session().conf.get(f"rq.{key}")


def fqn(layer: str, table: str) -> str:
    """Fully qualified name, e.g. fqn('silver', 'bls_pr_quarterly')."""
    return f"{conf('catalog')}.{conf(layer + '_schema')}.{table}"


def volume_root() -> str:
    return conf("raw_volume_path")


def manifest_fqn() -> str:
    return fqn("landing", "ingest_manifest")
