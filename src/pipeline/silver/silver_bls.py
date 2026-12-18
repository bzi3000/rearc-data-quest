"""Silver BLS (D3b, D3f, D3g, D3h).

- AUTO CDC FROM SNAPSHOT into SCD2 tables (each BLS file is a full snapshot).
- Split by grain: silver.bls_pr_quarterly (Q01-Q04) and silver.bls_pr_annual (Q05).
- silver.bls_series and lookup tables are SCD2 too.
- A missing expected column fails the update. Null/malformed keys are dropped and routed
  to silver.bls_pr_quarantine (which also feeds an alert).
"""
from pyspark import pipelines as dp  # noqa: F401

EXPECTED_DATA_COLUMNS = ["series_id", "year", "period", "value", "footnote_codes"]

# TODO (Fri 18 Dec): dp.create_streaming_table + dp.create_auto_cdc_from_snapshot_flow(
#     target=..., source=<snapshot fn>, keys=["series_id", "year", "period"], stored_as_scd_type=2)
