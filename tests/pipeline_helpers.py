"""Shared helpers for the local pipeline tests (plain PySpark, needs Java).

`pyspark.pipelines` on Databricks has decorators that OSS PySpark lacks (expect, AUTO CDC from
snapshot), so FakeDP records what the pipeline sources define instead.
"""
from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pyspark
import pytest
from pyspark.sql import SparkSession

PIPELINE = Path(__file__).resolve().parents[1] / "src" / "pipeline"
PIPELINE_MODULES = ("_config", "transforms", "snapshots")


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


@pytest.fixture(scope="session")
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
    for mod in [m for m in list(sys.modules) if m in PIPELINE_MODULES]:
        del sys.modules[mod]
    return fake


def load(path: str):
    spec = importlib.util.spec_from_file_location(Path(path).stem, PIPELINE / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


