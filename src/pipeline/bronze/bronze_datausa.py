"""Bronze DataUSA population (D3a): Auto Loader over datausa/population/**, raw JSON records."""
from pyspark import pipelines as dp  # noqa: F401

# TODO (Fri 18 Dec): @dp.table bronze.datausa_population with _source_file, _ingested_at.
