"""Fetch the DataUSA population API and save it as JSON in the raw Volume.

Called by ingestion.run on the GitHub runner (D8). Fetched every run; written to
datausa/population/ingested_at=<ts>/population.json only when the SHA-256 changes.
Returns 1 when a new version was landed, else 0.
"""
from __future__ import annotations


DATAUSA_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1&drilldowns=Year%2CNation&locale=en&measures=Population"
)


def ingest(w, target, session, url: str = DATAUSA_URL) -> int:
    """Fetch, hash, and land the population JSON if it changed. Returns files landed."""
    raise NotImplementedError("TODO (Fri 18 Dec)")
