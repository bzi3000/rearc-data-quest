"""Local tests for the pipeline sources with plain PySpark (needs Java).

`pyspark.pipelines` on Databricks has decorators that OSS PySpark lacks (expect, AUTO CDC from
snapshot), so a recording fake stands in for it. The tests check that the expected datasets are
defined and run the transforms and snapshot callbacks on local files.
"""
from __future__ import annotations

from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from pipeline_helpers import load

DATA_V1 = ("series_id        \tyear\tperiod\t       value\tfootnote_codes\n"
           "PRS30006011      \t1995\tQ01\t          1.0\t\n"
           "PRS30006011      \t1995\tQ02\t          2.0\t\n"
           "PRS30006011      \t1995\tQ05\t          1.5\t\n"
           "PRS30006011      \t1995\tQ02\t          2.0\t\n"  # duplicate key
           "                 \t1996\tQ01\t          9.0\t\n"  # bad key
           "PRS30006011      \t19x6\tQ01\t          9.0\t\n")  # bad key


def write(tmp_path, name, ts, text):
    p = tmp_path / "bls" / "pr" / name / f"ingested_at={ts}" / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)
    return str(p)


def test_bronze_defines_tables(dp):
    load("bronze/bronze_bls.py")
    load("bronze/bronze_datausa.py")
    names = set(dp.datasets)
    assert {"spark_catalog.bronze.bls_pr_data", "spark_catalog.bronze.bls_pr_series",
            "spark_catalog.bronze.bls_pr_sector", "spark_catalog.bronze.datausa_population"} <= names
    # Bronze only warns (D3a): no expect_or_drop / expect_or_fail anywhere
    assert {e[0] for exps in dp.expectations.values() for e in exps} == {"expect"}


def test_silver_snapshots_scd2_split_and_quarantine(dp, spark, tmp_path):
    from pyspark.sql import Row

    p1 = write(tmp_path, "pr.data.1.AllData", "20261218T000000Z", DATA_V1)
    p2 = write(tmp_path, "pr.data.1.AllData", "20261219T000000Z", DATA_V1.replace("2.0", "2.5"))
    held = write(tmp_path, "pr.data.1.AllData", "20261220T000000Z", DATA_V1)
    rows = [Row(source="bls", source_path="pr.data.1.AllData", landed_path=p, ingested_at=datetime(2026, 12, d),
                status=st) for p, d, st in [(p1, 18, "current"), (p2, 19, "current"), (held, 20, "held")]]
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable("landing.ingest_manifest")

    load("silver/silver_bls.py")
    q = dp.flows["spark_catalog.silver.bls_pr_quarterly"]
    a = dp.flows["spark_catalog.silver.bls_pr_annual"]
    assert q[1] == ["series_id", "year", "period"] and q[2] == 2
    assert "spark_catalog.silver.bls_sector" in dp.flows

    nxt = q[0]
    df1, v1 = nxt(None)
    assert sorted((r.period, r.value) for r in df1.collect()) == [("Q01", 1.0), ("Q02", 2.0)]
    df2, v2 = nxt(v1)
    assert v2 > v1 and ("Q02", 2.5) in [(r.period, r.value) for r in df2.collect()]
    assert nxt(v2) is None  # held version is skipped (D4d)

    adf, _ = a[0](None)
    assert [(r.period, r.value) for r in adf.collect()] == [("Q05", 1.5)]

    # quarantine reads Bronze
    from pyspark.sql import functions as F
    from snapshots import read_bls_file
    (read_bls_file(spark, p1).withColumn("_source_file", F.lit(p1)).withColumn("_ingested_at", F.current_timestamp())
     .write.mode("overwrite").saveAsTable("bronze.bls_pr_data"))
    reasons = sorted(r.reason for r in dp.datasets["spark_catalog.silver.bls_pr_quarantine"][1]().collect())
    assert reasons == ["malformed year", "null series_id"]


def test_removed_file_keeps_last_good_version(dp, spark, tmp_path):
    """D23: a 'removed' tombstone is not a snapshot, so every Silver table (data, series and each
    lookup) keeps its last good version instead of closing all rows. A file that returns is a new
    snapshot again."""
    from pyspark.sql import Row

    cls = "class_code\tclass_text\tdisplay_level\tselectable\tsort_sequence\n6\tAll workers\t0\tT\t1\n"
    p1 = write(tmp_path, "pr.class", "20261218T000000Z", cls)
    p3 = write(tmp_path, "pr.class", "20261221T000000Z", cls.replace("All workers", "All persons"))
    d1 = write(tmp_path, "pr.data.1.AllData", "20261218T000000Z", DATA_V1)
    rows = [Row(source="bls", source_path=sp, landed_path=p, ingested_at=datetime(2026, 12, d), status=st)
            for sp, p, d, st in [("pr.class", p1, 18, "current"), ("pr.class", None, 19, "removed"),
                                 ("pr.data.1.AllData", d1, 18, "current"),
                                 ("pr.data.1.AllData", None, 19, "removed")]]
    schema = "source string, source_path string, landed_path string, ingested_at timestamp, status string"
    spark.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable("landing.ingest_manifest")

    load("silver/silver_bls.py")
    for flow in ("spark_catalog.silver.bls_class", "spark_catalog.silver.bls_pr_quarterly"):
        nxt = dp.flows[flow][0]
        df, v1 = nxt(None)
        assert df.count() > 0
        assert nxt(v1) is None, f"{flow}: removal must not produce an (empty) snapshot"

    # BLS brings pr.class back with a change: a new snapshot again
    rows.append(Row(source="bls", source_path="pr.class", landed_path=p3, ingested_at=datetime(2026, 12, 21),
                    status="current"))
    spark.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable("landing.ingest_manifest")
    nxt = dp.flows["spark_catalog.silver.bls_class"][0]
    _, v1 = nxt(None)
    df3, v3 = nxt(v1)
    assert v3 > v1 and [r.class_text for r in df3.collect()] == ["All persons"]


def test_missing_column_fails(dp, spark, tmp_path):
    p = write(tmp_path, "pr.data.1.AllData", "20261218T000000Z", "series_id\tyear\tvalue\nPRS1\t2000\t1\n")
    from snapshots import read_bls_file
    from transforms import QUARTERLY_PERIODS, typed_data
    with pytest.raises(ValueError, match="period"):
        typed_data(read_bls_file(spark, p), QUARTERLY_PERIODS)


def test_population_from_newest_version(dp, spark):
    from pyspark.sql import Row
    old = '{"data":[{"Nation ID":"01000US","Nation":"United States","Year":2013,"Population":1}]}'
    new = ('{"data":[{"Nation ID":"01000US","Nation":"United States","Year":2013,"Population":316128839},'
           '{"Nation ID":"01000US","Nation":"United States","Year":"2014","Population":318857056}]}')
    spark.createDataFrame([Row(raw_json=old, _source_file="a", _ingested_at=datetime(2026, 12, 17)),
                           Row(raw_json=new, _source_file="b", _ingested_at=datetime(2026, 12, 18))]
                          ).write.mode("overwrite").saveAsTable("bronze.datausa_population")
    load("silver/silver_population.py")
    out = dp.datasets["spark_catalog.silver.population_by_year"][1]().orderBy("year").collect()
    assert [(r.year, r.population) for r in out] == [(2013, 316128839), (2014, 318857056)]
    assert dp.datasets["spark_catalog.silver.population_quarantine"][1]().count() == 0
    # Population may be quarantined but never silently dropped or failing (D20)
    assert not any(e[0] in ("expect_or_drop", "expect_or_fail") for e in dp.expectations.get("population_by_year", []))


def test_population_quarantine_routes_bad_rows(dp, spark):
    from pyspark.sql import Row
    doc = ('{"data":[{"Year":2013,"Population":316128839.0},{"Year":"n/a","Population":1.0},'
           '{"Year":2015,"Population":"unknown"}]}')
    spark.createDataFrame([Row(raw_json=doc, _source_file="f", _ingested_at=datetime(2026, 12, 19))]
                          ).write.mode("overwrite").saveAsTable("bronze.datausa_population")
    load("silver/silver_population.py")
    good = dp.datasets["spark_catalog.silver.population_by_year"][1]().collect()
    bad = dp.datasets["spark_catalog.silver.population_quarantine"][1]().orderBy("reason").collect()
    assert [(r.year, r.population) for r in good] == [(2013, 316128839)]
    assert [r.reason for r in bad] == ["unparseable population", "unparseable year"]
    assert {r._source_file for r in bad} == {"f"}


def test_headers_normalized(dp, spark, tmp_path):
    p = write(tmp_path, "pr.seasonal", "20261218T000000Z", "Seasonal_code \tSeasonal_text\nS \tSeasonally Adjusted\n")
    from snapshots import read_bls_file
    from transforms import typed_dimension
    df, _ = typed_dimension(read_bls_file(spark, p), "pr.seasonal", "seasonal_code")
    assert df.columns == ["seasonal_code", "seasonal_text"]
    assert [tuple(r) for r in df.collect()] == [("S", "Seasonally Adjusted")]


# Exact top-level shape of the landed DataUSA file (seen in bronze on 2026-12-18), trimmed to one record.
DATAUSA_REAL_SHAPE = (
    '{"annotations":{"topic":"Diversity","dataset_link":"http://www.census.gov/programs-surveys/acs/",'
    '"source_description":"The American Community Survey (ACS) is conducted by the US Census and sent to a '
    'portion of the population every year.","source_name":"Census Bureau","subtopic":"Demographics",'
    '"dataset_name":"ACS 1-year Estimate","table_id":"B01003"},"page":{"limit":0,"offset":0,"total":11},'
    '"columns":["Nation ID","Nation","Year","Population"],'
    '"data":[{"Nation ID":"01000US","Nation":"United States","Year":2013,"Population":316128839.0}]}'
)
# Population arrives as a JSON float (316128839.0). Read as a string it becomes "3.16128839E8", which
# a direct CAST to BIGINT turns into null; that silently emptied silver.population_by_year once.


@pytest.mark.parametrize("doc", [
    DATAUSA_REAL_SHAPE,
    '{"data":[{"Nation ID":"01000US","Nation":"United States","Year":2013,"Population":316128839}]}',
    '{"data":[{"nation id":"01000US","nation":"United States","year":"2013","population":"316128839"}]}',
    '{"Data":[{"Year":2013,"Population":3.16128839E8,"Nation":"United States"}]}',
    '[{"Year":"2013","Population":316128839}]',
])
def test_population_parsing_shapes(spark, doc):
    from transforms import population_rows
    out = population_rows(spark.createDataFrame([(doc,)], "raw_json string")).collect()
    assert [(r.year, r.population) for r in out] == [(2013, 316128839)]
