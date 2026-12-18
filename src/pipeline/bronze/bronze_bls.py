"""Bronze BLS tables (D3a): Auto Loader over bls/pr/**, every column as text.

Adds _source_file and _ingested_at. Expectations warn only; typing happens in Silver.
Tables (planned): bronze.bls_pr_data, bronze.bls_pr_series, bronze.bls_pr_<lookup> for each
lookup file (sector, measure, class, duration, footnote, period, seasonal).
"""
from pyspark import pipelines as dp  # noqa: F401

# TODO (Fri 18 Dec): one @dp.table per file family, reading the 'current' versions from the
# manifest-driven landing layout with cloudFiles (format=csv, sep=\t, header=true, all strings).
