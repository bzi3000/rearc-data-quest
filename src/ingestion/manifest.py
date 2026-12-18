"""Ingest manifest: the Delta table `<catalog>.landing.ingest_manifest` (D2a).

Written from the GitHub runner through the SQL Statement Execution API (D8).
One row per landed file version. Change detection compares a fresh HEAD (Last-Modified,
Content-Length, ETag when offered) against the latest row for that source path. With
`full_rehash`, the file is downloaded and its SHA-256 compared instead.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

MANIFEST_TABLE = "ingest_manifest"

MANIFEST_DDL = """
CREATE TABLE IF NOT EXISTS {fqn} (
  source          STRING    NOT NULL,  -- 'bls' | 'datausa'
  source_path     STRING    NOT NULL,  -- e.g. pr.data.0.Current
  landed_path     STRING    NOT NULL,  -- /Volumes/.../ingested_at=<ts>/<file>
  ingested_at     TIMESTAMP NOT NULL,
  last_modified   STRING,
  content_length  BIGINT,
  etag            STRING,
  sha256          STRING,
  row_count       BIGINT,
  status          STRING    NOT NULL,  -- 'current' | 'held' | 'superseded' | 'removed'
  status_reason   STRING
) USING DELTA
"""


@dataclass(frozen=True)
class RemoteFileInfo:
    """What a HEAD request tells us about a remote file."""

    source_path: str
    last_modified: str | None
    content_length: int | None
    etag: str | None


def ensure_manifest(w, target) -> str:
    """Create the manifest table if missing (via workspace.run_sql) and return its name."""
    raise NotImplementedError("TODO (Fri 18 Dec): create table from MANIFEST_DDL")


def latest_versions(w, target, source: str) -> dict[str, RemoteFileInfo]:
    """Return the latest non-removed version per source_path for one source."""
    raise NotImplementedError


def has_changed(previous: RemoteFileInfo | None, current: RemoteFileInfo) -> bool:
    """True when the file is new or any HEAD attribute differs from the last landed version."""
    raise NotImplementedError


def record(w, target, rows: list[dict], ingested_at: datetime) -> None:
    """Append manifest rows for files landed (or held) in this run."""
    raise NotImplementedError
