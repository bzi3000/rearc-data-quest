"""Parity test (D3c): PySpark and Spark SQL Gold answers must return identical results.

Runs in CI before a prod deploy. Plan: run the pipeline once per gold_impl into separate
schemas (or compute both from the same Silver fixtures locally) and compare with
DataFrame exceptAll in both directions.
"""
import pytest


@pytest.mark.skip(reason="TODO (Sat 19 Dec)")
def test_gold_answers_match():
    ...
