"""Land every file in https://download.bls.gov/pub/time.series/pr/ into the raw Volume.

Called by ingestion.run on the GitHub runner (D8). Steps:
1. Parse the directory listing (no hardcoded filenames).
2. HEAD each file and diff against the manifest (or rehash with --full-rehash=true).
3. Download changed or new files to bls/pr/<file>/ingested_at=<ts>/<file> (immutable, D2b).
4. Row-drop guard (D4d): if a new data file version has more than --row-drop-threshold fewer
   rows than the previous version, land it with status 'held' instead of 'current'.
5. Mark files missing from the listing as 'removed' (D2c, alerting TBD).
6. Return how many files were landed as current, so run.py can pass has_new to the job.
"""
from __future__ import annotations


BLS_BASE_URL = "https://download.bls.gov/pub/time.series/pr/"


def list_remote_files(session, base_url: str) -> list[str]:
    """Return file names from the BLS directory listing HTML (skip parent/dir links)."""
    raise NotImplementedError("TODO (Fri 18 Dec)")


def exceeds_row_drop(previous_rows: int | None, new_rows: int, threshold: float) -> bool:
    """True when new_rows fell by more than `threshold` (fraction) versus previous_rows."""
    raise NotImplementedError


def ingest(w, target, session, row_drop_threshold: float, full_rehash: bool,
           base_url: str = BLS_BASE_URL) -> int:
    """Land new/changed BLS files under target.volume_root and return the count landed as current."""
    raise NotImplementedError("TODO (Fri 18 Dec)")
