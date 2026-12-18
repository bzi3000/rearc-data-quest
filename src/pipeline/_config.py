"""Pipeline configuration helpers. Values come from the pipeline `configuration` block."""
from __future__ import annotations


def conf(spark, key: str) -> str:
    return spark.conf.get(f"rq.{key}")


def fqn(spark, layer: str, table: str) -> str:
    """Fully qualified name, e.g. fqn(spark, 'silver', 'bls_pr_quarterly')."""
    return f"{conf(spark, 'catalog')}.{conf(spark, layer + '_schema')}.{table}"
