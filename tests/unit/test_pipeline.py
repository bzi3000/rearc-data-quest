"""Local tests for the pipeline sources with plain PySpark (needs Java).

`pyspark.pipelines` on Databricks has decorators that OSS PySpark lacks (expect, AUTO CDC from
snapshot), so a recording fake stands in for it. The tests check that the expected datasets are
defined and run the transforms and snapshot callbacks on local files.
"""
from __future__ import annotations

import importlib
import sys
import types
from datetime import datetime
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

PIPELINE = Path(__file__).resolve().parents[2] / "src" / "pipeline"


class FakeDP(types.ModuleType):
    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.datasets, self.flows, self.expectations = {}, {}, {}

    def _decorator(self, kind):
        def deco(name=None, comment=None, **_):
            def wrap(fn):
                self.datasets[name] = (kind, fn)
                return fn
            return wrap
        return deco

    def __getattr__(self, item):
        if item in ("table", "materialized_view"):
            return self._decorator(item)
        if item.startswith("expect"):
            def deco(name, constraint):
                def wrap(fn):
                    self.expectations.setdefault(fn.__name__, []).append((item, name, constraint))
                    return fn
                return wrap
            return deco
        raise AttributeError(item)

    def create_streaming_table(self, name, comment=None, **_):
        self.datasets[name] = ("streaming_table", None)

    def create_auto_cdc_from_snapshot_flow(self, target, source, keys, stored_as_scd_type=1, **_):
        self.flows[target] = (source, keys, stored_as_scd_type)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    wh = tmp_path_factory.mktemp("wh")
    s = (SparkSession.builder.master("local[1]").appName("rq-tests")
         .config("spark.sql.warehouse.dir", str(wh)).config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    for k, v in {"catalog": "spark_catalog", "landing_schema": "landing", "bronze_schema": "bronze",
                 "silver_schema": "silver", "gold_schema": "gold", "raw_volume_path": "/tmp/none",
                 "gold_impl": "pyspark", "bls_data_file": "pr.data.1.AllData"}.items():
        s.conf.set(f"rq.{k}", v)
    for db in ("landing", "bronze", "silver"):
        s.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    yield s
    s.stop()


@pytest.fixture
def dp(monkeypatch, spark):
    fake = FakeDP()
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", fake)
    monkeypatch.setattr(pyspark, "pipelines", fake, raising=False)
    monkeypatch.syspath_prepend(str(PIPELINE))
    for mod in [m for m in sys.modules if m.split(".")[0] in ("_config", "transforms", "snapshots", "bronze_bls",
                                                              "bronze_datausa", "silver_bls", "silver_population")]:
        del sys.modules[mod]
    return fake


def load(path: str):
    spec = importlib.util.spec_from_file_location(Path(path).stem, PIPELINE / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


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


def test_headers_normalized(dp, spark, tmp_path):
    p = write(tmp_path, "pr.seasonal", "20261218T000000Z", "Seasonal_code \tSeasonal_text\nS \tSeasonally Adjusted\n")
    from snapshots import read_bls_file
    from transforms import typed_dimension
    df, _ = typed_dimension(read_bls_file(spark, p), "pr.seasonal", "seasonal_code")
    assert df.columns == ["seasonal_code", "seasonal_text"]
    assert [tuple(r) for r in df.collect()] == [("S", "Seasonally Adjusted")]
