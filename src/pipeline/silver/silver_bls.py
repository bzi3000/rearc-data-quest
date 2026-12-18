"""Silver BLS (D3b, D3f, D3g, D3h).

- AUTO CDC FROM SNAPSHOT into SCD2 streaming tables. Each BLS file is a full snapshot, so a
  revised value closes the old row and opens a new one, and a row BLS drops is closed out.
- Split by grain (D3b): silver.bls_pr_quarterly (Q01-Q04) and silver.bls_pr_annual (Q05, the
  annual average). Reversible with a full refresh, since Silver rebuilds from immutable files.
- silver.bls_series and silver.bls_<lookup> are SCD2 too (D3h); Gold shows current labels.
- Guards (D3g): a missing expected column raises and fails the update. Rows with null or
  malformed keys are dropped from Silver and kept in silver.bls_pr_quarantine.
- Which data file feeds Silver comes from pipeline config rq.bls_data_file.
"""
from _config import conf, fqn, manifest_fqn, spark_session
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from snapshots import current_versions, snapshot_source
from transforms import (
    ANNUAL_PERIOD,
    DATA_KEYS,
    LOOKUP_KEYS,
    QUARTERLY_PERIODS,
    invalid_key_reason,
    typed_data,
    typed_dimension,
    valid_data_key,
)

spark = spark_session()


def _scd2_from_file(table: str, source_path: str, transform, keys: list[str], comment: str):
    target = fqn("silver", table)
    dp.create_streaming_table(name=target, comment=comment)
    dp.create_auto_cdc_from_snapshot_flow(
        target=target,
        source=snapshot_source(spark, lambda: current_versions(spark, manifest_fqn(), source_path), transform),
        keys=keys,
        stored_as_scd_type=2,
    )


# ---- cleaned, conformed BLS values, split by grain (dimensional modeling happens in Gold) ----
DATA_FILE = conf("bls_data_file")

_scd2_from_file(
    "bls_pr_quarterly", DATA_FILE, lambda df: typed_data(df, QUARTERLY_PERIODS), DATA_KEYS,
    f"BLS productivity values, quarters Q01-Q04, SCD2 history from {DATA_FILE}.",
)
_scd2_from_file(
    "bls_pr_annual", DATA_FILE, lambda df: typed_data(df, [ANNUAL_PERIOD]), DATA_KEYS,
    f"BLS productivity annual averages (Q05), SCD2 history from {DATA_FILE}.",
)

# ---- dimensions ------------------------------------------------------------------------------
_scd2_from_file(
    "bls_series", "pr.series", lambda df: typed_dimension(df, "pr.series", "series_id")[0], ["series_id"],
    "BLS series catalog (sector, class, measure, duration, ...), SCD2.",
)


for _name, _key in LOOKUP_KEYS.items():
    _scd2_from_file(
        f"bls_{_name}", f"pr.{_name}",
        lambda df, n=_name, k=_key: typed_dimension(df, f"pr.{n}", k)[0], [_key],
        f"BLS pr.{_name} lookup, SCD2.",
    )


# ---- quarantine (D3g) -------------------------------------------------------------------------
@dp.materialized_view(
    name=fqn("silver", "bls_pr_quarantine"),
    comment="pr.data rows with null or malformed keys, from every landed version. Feeds an alert.",
)
def bls_pr_quarantine():
    b = spark.read.table(fqn("bronze", "bls_pr_data"))
    trimmed = b.select(*[F.nullif(F.trim(F.col(c)), F.lit("")).alias(c) if c in ("series_id", "year", "period") else F.col(c)
                         for c in b.columns])
    return trimmed.where(~F.coalesce(valid_data_key(), F.lit(False))).select(
        "series_id", "year", "period", "value", "footnote_codes",
        invalid_key_reason().alias("reason"), "_source_file", "_ingested_at",
    )
