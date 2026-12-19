"""Parity test (D3c): the PySpark Gold (primary) and the Spark SQL Gold (alternative) must
produce the same tables from the same Silver data.

Runs locally on plain PySpark: builds small Silver tables, materializes the PySpark Gold into
schema `gold` and the SQL Gold into schema `gold_sql`, then compares every table row by row.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
from pipeline_helpers import load
from pyspark.sql import Row

GOLD_SQL = Path(__file__).resolve().parents[2] / "src" / "pipeline" / "gold" / "sql"
ORDER = ["fact_productivity_quarterly", "dim_series", "population_by_year", "q1_population_stats",
         "q2_best_year_by_series", "q3_prs30006032_q01_with_population", "dq_missing_quarters",
         "dq_removed_series"]
NOW, OLD = None, 1


def seed_silver(spark):
    def scd2(rows, end=None):
        return [dict(r, __START_AT=1, __END_AT=end) for r in rows]

    q = []
    for y, vals in {2019: [1, 2, 3, 4], 2020: [5, 6, 7, 8], 2021: [1, 1, None, 1], 2022: [9, 9]}.items():
        for i, v in enumerate(vals, 1):
            if v is not None:
                q.append({"series_id": "PRS30006032", "year": y, "period": f"Q0{i}", "value": float(v),
                          "footnote_codes": None})
    q += [{"series_id": "PRS85006092", "year": 2020, "period": f"Q0{i}", "value": 3.0, "footnote_codes": None}
          for i in range(1, 5)]
    q += [{"series_id": "PRS85006092", "year": 2021, "period": f"Q0{i}", "value": 3.0, "footnote_codes": None}
          for i in range(1, 5)]  # tie with 2020 -> earliest year wins
    old = [{"series_id": "PRS30006032", "year": 2019, "period": "Q01", "value": 0.5, "footnote_codes": None}]
    tables = {
        "bls_pr_quarterly": scd2(q) + scd2(old, end=OLD),
        "bls_series": scd2([
            {"series_id": "PRS30006032", "sector_code": "3000", "class_code": "6", "measure_code": "03",
             "duration_code": "2", "seasonal": "S", "base_year": None, "begin_year": 2019, "begin_period": "Q01",
             "end_year": 2022, "end_period": "Q02"},
            {"series_id": "PRS85006092", "sector_code": "8500", "class_code": "6", "measure_code": "09",
             "duration_code": "2", "seasonal": "S", "base_year": None, "begin_year": 2020, "begin_period": "Q01",
             "end_year": 2021, "end_period": "Q04"},
        ]) + scd2([{"series_id": "PRSGONE", "sector_code": "3000", "class_code": "6", "measure_code": "03",
                    "duration_code": "2", "seasonal": "S", "base_year": None, "begin_year": 2000,
                    "begin_period": "Q01", "end_year": 2001, "end_period": "Q04"}], end=OLD),
        "bls_sector": scd2([{"sector_code": "3000", "sector_name": "Manufacturing"},
                            {"sector_code": "8500", "sector_name": "Nonfarm business"}]),
        "bls_class": scd2([{"class_code": "6", "class_text": "All workers"}]),
        "bls_measure": scd2([{"measure_code": "03", "measure_text": "Unit labor costs"},
                             {"measure_code": "09", "measure_text": "Labor productivity"}]),
        "bls_duration": scd2([{"duration_code": "2", "duration_text": "% change same quarter 1 year ago"}]),
        "bls_seasonal": scd2([{"seasonal_code": "S", "seasonal_text": "Seasonally adjusted"}]),
    }
    types = {"year": "int", "value": "double", "base_year": "int", "begin_year": "int", "end_year": "int",
             "__START_AT": "bigint", "__END_AT": "bigint"}
    for name, rows in tables.items():
        cols = list(rows[0])
        ddl = ", ".join(f"`{c}` {types.get(c, 'string')}" for c in cols)
        spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], ddl).write.mode("overwrite") \
            .saveAsTable(f"silver.{name}")
    pop = [Row(year=y, population=p, nation="United States", nation_id="01000US")
           for y, p in [(2013, 316128839), (2014, 318857056), (2015, 321418821), (2016, 323127515),
                        (2017, 325719178), (2018, 327167439), (2019, 328239523), (2020, 331449281)]]
    spark.createDataFrame(pop).write.mode("overwrite").saveAsTable("silver.population_by_year")


def build_pyspark_gold(dp, spark):
    for f in ("gold/pyspark/star.py", "gold/pyspark/answers.py", "gold/pyspark/dq.py"):
        load(f)
    for name in ORDER:
        dp.datasets[f"spark_catalog.gold.{name}"][1]().write.mode("overwrite").saveAsTable(f"gold.{name}")


def build_sql_gold(spark):
    subs = {"rq.catalog": "spark_catalog", "rq.gold_schema": "gold_sql", "rq.silver_schema": "silver"}
    for f in ("star.sql", "answers.sql", "dq.sql"):
        text = re.sub(r"--[^\n]*", "", (GOLD_SQL / f).read_text())
        text = re.sub(r"\$\{([\w.]+)\}", lambda m: subs[m.group(1)], text)
        for stmt in [s.strip() for s in text.split(";") if s.strip()]:
            m = re.match(r"CREATE OR REFRESH MATERIALIZED VIEW (\S+)\s+(?:COMMENT '[^']*'\s+)?AS\s+(.*)", stmt, re.DOTALL)
            assert m, stmt[:80]
            spark.sql(f"DROP TABLE IF EXISTS {m.group(1)}")
            spark.sql(f"CREATE TABLE {m.group(1)} AS {m.group(2)}")


def rows(spark, table):
    df = spark.read.table(table)
    out = []
    for r in df.collect():
        out.append(tuple(round(v, 6) if isinstance(v, float) else v for v in r))
    return df.columns, sorted(out, key=repr)


def test_gold_answers_match(dp, spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS gold")
    spark.sql("CREATE DATABASE IF NOT EXISTS gold_sql")
    seed_silver(spark)
    build_pyspark_gold(dp, spark)
    build_sql_gold(spark)
    for name in ORDER:
        assert rows(spark, f"gold.{name}") == rows(spark, f"gold_sql.{name}"), name

    # spot-check the answers themselves
    q2 = {r.series_id: (r.year, r.value, r.quarter_count) for r in spark.read.table("gold.q2_best_year_by_series").collect()}
    assert q2["PRS30006032"] == (2020, 26.0, 4)
    assert q2["PRS85006092"] == (2020, 12.0, 4)  # tie -> earliest year
    q3 = sorted((r.year, r.value, r.population, r.population_available)
                for r in spark.read.table("gold.q3_prs30006032_q01_with_population").collect())
    assert q3[0] == (2019, 1.0, 328239523, True) and q3[-1] == (2022, 9.0, None, False)
    q1 = spark.read.table("gold.q1_population_stats").first()
    assert q1.year_count == 6 and round(q1.population_mean) == 322069808
    missing = [(r.series_id, r.year, list(r.missing_periods)) for r in spark.read.table("gold.dq_missing_quarters").collect()]
    assert missing == [("PRS30006032", 2021, ["Q03"])]  # 2022 is the latest year, so not flagged
    assert [r.series_id for r in spark.read.table("gold.dq_removed_series").collect()] == ["PRSGONE"]
    label = spark.read.table("gold.dim_series").where("series_id = 'PRS85006092'").first().series_label
    assert label == "Nonfarm business | All workers | Labor productivity | % change same quarter 1 year ago"
