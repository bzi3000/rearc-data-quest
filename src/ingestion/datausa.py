"""Fetch the DataUSA population API and save it as JSON in the raw Volume.

Called by ingestion.run on the GitHub runner (D8). Fetched every run; written to
datausa/population/ingested_at=<ts>/population.json only when the SHA-256 changes.
Returns 1 when a new version was landed, else 0.
"""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime

from ingestion import manifest, workspace

DATAUSA_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1&drilldowns=Year%2CNation&locale=en&measures=Population"
)
SOURCE = "datausa"
SOURCE_PATH = "population.json"
log = logging.getLogger(__name__)


def ingest(w, target: workspace.Target, session, ingested_at: datetime, url: str = DATAUSA_URL) -> int:
    resp = session.get(url, timeout=60)
    resp.raise_for_status()
    content = resp.content
    records = json.loads(content).get("data")
    if not records:
        raise RuntimeError("DataUSA response has no 'data' records")

    sha = hashlib.sha256(content).hexdigest()
    prev = manifest.latest_entries(w, target, SOURCE).get(SOURCE_PATH)
    if prev and prev.sha256 == sha:
        log.info("DataUSA unchanged")
        return 0

    ts = ingested_at.strftime("%Y%m%dT%H%M%SZ")
    landed_path = f"{target.volume_root}/datausa/population/ingested_at={ts}/{SOURCE_PATH}"
    workspace.upload(w, landed_path, content)
    log.info("landed %s (%d records)", landed_path, len(records))
    manifest.record(w, target, [{
        "source": SOURCE, "source_path": SOURCE_PATH, "landed_path": landed_path,
        "ingested_at": ingested_at.isoformat(), "content_length": len(content), "sha256": sha,
        "row_count": len(records), "status": "current",
    }])
    return 1
