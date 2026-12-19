"""Pure DataFrame transforms shared by Bronze and Silver. No pipeline decorators here, so this
module is unit-tested locally with plain PySpark (tests/unit/test_transforms.py).

BLS time-series files are tab-delimited with a header row. Header names and values are padded
with spaces (e.g. "series_id        ") and header case varies, so names are trimmed and
lowercased and values are trimmed before use.
"""
from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

INGESTED_AT_RE = r"ingested_at=(\d{8}T\d{6}Z)"
DATA_COLUMNS = ["series_id", "year", "period", "value", "footnote_codes"]
DATA_KEYS = ["series_id", "year", "period"]
QUARTERLY_PERIODS = ["Q01", "Q02", "Q03", "Q04"]
ANNUAL_PERIOD = "Q05"  # BLS annual average

# Key column of each lookup file, per the BLS layout documented in pr.txt. If BLS renames one,
# require_columns fails the update loudly (D3g) instead of loading a broken dimension.
LOOKUP_KEYS = {
    "class": "class_code",
    "duration": "duration_code",
    "footnote": "footnote_code",
    "measure": "measure_code",
    "period": "period",
    "seasonal": "seasonal_code",
    "sector": "sector_code",
}


def clean_name(name: str) -> str:
    """Normalize a BLS header: trim, lowercase, and make it safe as a Delta column name.

    BLS headers are inconsistent (pr.seasonal uses "Seasonal_code"), so every name is lowercased.
    """
    return re.sub(r"[ ,;{}()\n\t=]+", "_", name.strip().lower()).strip("_")


def trim_column_names(df: DataFrame) -> DataFrame:
    return df.toDF(*[c if c.startswith("_") else clean_name(c) for c in df.columns])


def ingested_at_from_path(path_col: Column) -> Column:
    """Timestamp from the landing path segment ingested_at=YYYYMMDDTHHMMSSZ (D2b)."""
    return F.to_timestamp(F.regexp_extract(path_col, INGESTED_AT_RE, 1), "yyyyMMdd'T'HHmmss'Z'")


def trim_values(df: DataFrame) -> DataFrame:
    """Trim every string column; empty strings become null. Metadata columns (_*) are untouched."""
    out = []
    for field in df.schema.fields:
        c = F.col(f"`{field.name}`")
        if field.name.startswith("_") or field.dataType.simpleString() != "string":
            out.append(c)
        else:
            out.append(F.nullif(F.trim(c), F.lit("")).alias(field.name))
    return df.select(*out)


def require_columns(df: DataFrame, required: list[str], what: str) -> None:
    """Schema guard (D3g): a missing expected column fails the update."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"{what}: expected columns {missing} are missing; found {df.columns}")


def valid_data_key() -> Column:
    """Well-formed keys for pr.data rows."""
    return (
        F.col("series_id").rlike(r"^PR[A-Z0-9]+$")
        & F.col("year").rlike(r"^\d{4}$")
        & F.col("period").rlike(r"^Q0[1-5]$")
    )


def invalid_key_reason() -> Column:
    return (
        F.when(F.col("series_id").isNull(), "null series_id")
        .when(~F.col("series_id").rlike(r"^PR[A-Z0-9]+$"), "malformed series_id")
        .when(F.col("year").isNull(), "null year")
        .when(~F.col("year").rlike(r"^\d{4}$"), "malformed year")
        .when(F.col("period").isNull(), "null period")
        .when(~F.col("period").rlike(r"^Q0[1-5]$"), "malformed period")
    )


def typed_data(raw: DataFrame, periods: list[str]) -> DataFrame:
    """A trimmed pr.data snapshot -> typed rows with valid keys for the given periods.

    Rows with bad keys are dropped here; silver.bls_pr_quarantine keeps them (D3g).
    """
    require_columns(raw, DATA_COLUMNS, "pr.data")
    return (
        raw.where(valid_data_key() & F.col("period").isin(periods))
        .select(
            F.col("series_id"),
            F.col("year").cast("int").alias("year"),
            F.col("period"),
            F.col("value").cast("double").alias("value"),
            F.col("footnote_codes"),
        )
        .dropDuplicates(DATA_KEYS)
    )


def typed_dimension(raw: DataFrame, what: str, key: str | None = None) -> tuple[DataFrame, str]:
    """A trimmed lookup or series snapshot. The key is the first column unless given.

    Year and ordering columns become INT; everything else stays a trimmed string.
    """
    key = key or raw.columns[0]
    require_columns(raw, [key], what)
    int_cols = {c for c in raw.columns if c.endswith("_year") or c in ("display_level", "sort_sequence")}
    df = raw.where(F.col(key).isNotNull()).select(
        *[F.col(c).cast("int").alias(c) if c in int_cols else F.col(c) for c in raw.columns if not c.startswith("_")]
    )
    return df.dropDuplicates([key]), key


def _lower_keys(m: Column) -> Column:
    return F.map_from_entries(F.transform(F.map_entries(m), lambda e: F.struct(F.lower(e["key"]), e["value"])))


def population_rows(raw_json: DataFrame) -> DataFrame:
    """DataUSA jsonrecords text -> one row per (nation, year).

    Parsed defensively: keys are matched case-insensitively ("Year" or "year"), numbers may
    arrive as JSON numbers or strings, and the records may sit under "data" or be a bare array.
    """
    top = _lower_keys(F.from_json(F.col("raw_json"), "map<string,string>"))
    records = F.coalesce(
        F.from_json(top.getItem("data"), "array<map<string,string>>"),
        F.from_json(F.col("raw_json"), "array<map<string,string>>"),
    )
    rows = raw_json.select(F.explode(records).alias("r")).select(_lower_keys(F.col("r")).alias("r"))
    return rows.select(
        F.col("r")["nation id"].alias("nation_id"),
        F.col("r")["nation"].alias("nation"),
        F.expr("try_cast(r['year'] AS INT)").alias("year"),
        F.expr("CAST(try_cast(r['population'] AS DOUBLE) AS BIGINT)").alias("population"),
    )
