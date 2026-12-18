"""Ingestion: land BLS pr/ files and the DataUSA population JSON in the raw Volume.

Runs OUTSIDE Databricks, on a GitHub Actions runner (decision D8). Databricks Free Edition
serverless compute cannot resolve download.bls.gov, api.bls.gov or honolulu-api.datausa.io
(outbound DNS is limited to an allow-list; verified 2026-12-17). The runner fetches the
sources over the public internet and writes into Unity Catalog through the Databricks SDK:
files via the Files API, manifest rows via the SQL Statement Execution API, then triggers
the `bls_population_refresh` job. On a paid workspace with open egress, these same modules
move back into job tasks.
"""
