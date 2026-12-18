"""Ingest manifest: the Delta table `<catalog>.<landing>.ingest_manifest` (D2a).

Written from the GitHub runner through the SQL Statement Execution API (D8).
One row per event (append-only): a file version landed ('current'), landed but held by the
row-drop guard ('held', D4d), or gone from the source listing ('removed', D2c). The latest row
per (source, source_path) is that file's state. Change detection compares a fresh HEAD
(Last-Modified, Content-Length, ETag) with the latest row; `full_rehash` compares SHA-256.
"""
from __future__ import annotations

from dataclasses import dataclass

from ingestion import workspace

MANIFEST_DDL = """
CREATE TABLE IF NOT EXISTS {fqn} (
  source          STRING    NOT NULL COMMENT 'bls | datausa',
  source_path     STRING    NOT NULL COMMENT 'file name at the source, e.g. pr.data.0.Current',
  landed_path     STRING             COMMENT '/Volumes/... path of this version (null when removed)',
  ingested_at     TIMESTAMP NOT NULL,
  last_modified   STRING,
  content_length  BIGINT,
  etag            STRING,
  sha256          STRING,
  row_count       BIGINT,
  status          STRING    NOT NULL COMMENT 'current | held | removed',
  status_reason   STRING
) USING DELTA
COMMENT 'Append-only log of landed source file versions. Latest row per source_path is its state.'
"""

COLUMNS = ["source", "source_path", "landed_path", "ingested_at", "last_modified", "content_length",
           "etag", "sha256", "row_count", "status", "status_reason"]
TYPES = {"ingested_at": "TIMESTAMP", "content_length": "BIGINT", "row_count": "BIGINT"}


@dataclass(frozen=True)
class RemoteFileInfo:
    """What a HEAD request tells us about a remote file."""

    source_path: str
    last_modified: str | None
    content_length: int | None
    etag: str | None

    @property
    def has_validators(self) -> bool:
        return any([self.last_modified, self.content_length is not None, self.etag])


@dataclass(frozen=True)
class ManifestEntry:
    source_path: str
    status: str
    last_modified: str | None
    content_length: int | None
    etag: str | None
    sha256: str | None
    row_count: int | None
    current_row_count: int | None  # row_count of the latest 'current' version (row-drop baseline)


def ensure_manifest(w, target: workspace.Target) -> str:
    workspace.run_sql(w, target, MANIFEST_DDL.format(fqn=target.manifest_fqn))
    return target.manifest_fqn


def latest_entries(w, target: workspace.Target, source: str) -> dict[str, ManifestEntry]:
    """Latest row per source_path for one source, plus the last 'current' row count."""
    rows = workspace.run_sql(
        w, target,
        f"""
        WITH ranked AS (
          SELECT *, row_number() OVER (PARTITION BY source_path ORDER BY ingested_at DESC) AS rn,
                 last_value(CASE WHEN status = 'current' THEN row_count END, true)
                   OVER (PARTITION BY source_path ORDER BY ingested_at
                         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS current_rows
          FROM {target.manifest_fqn} WHERE source = :source
        )
        SELECT source_path, status, last_modified, content_length, etag, sha256, row_count, current_rows
        FROM ranked WHERE rn = 1
        """,
        {"source": source},
    )

    def to_int(v):
        return int(v) if v is not None else None

    return {
        r[0]: ManifestEntry(r[0], r[1], r[2], to_int(r[3]), r[4], r[5], to_int(r[6]), to_int(r[7]))
        for r in rows
    }


def has_changed(previous: ManifestEntry | None, current: RemoteFileInfo) -> bool:
    """True when the file is new, was removed, or any HEAD validator differs."""
    if previous is None or previous.status == "removed":
        return True
    if not current.has_validators:
        return True  # nothing to compare, caller must hash
    return (
        previous.last_modified != current.last_modified
        or previous.content_length != current.content_length
        or (current.etag is not None and previous.etag != current.etag)
    )


def record(w, target: workspace.Target, rows: list[dict]) -> None:
    """Append manifest rows in one INSERT with named parameters."""
    if not rows:
        return
    params: dict[str, tuple] = {}
    values = []
    for i, row in enumerate(rows):
        names = []
        for col in COLUMNS:
            key = f"{col}_{i}"
            params[key] = (row.get(col), TYPES.get(col, "STRING"))
            names.append(f":{key}")
        values.append("(" + ", ".join(names) + ")")
    workspace.run_sql(
        w, target,
        f"INSERT INTO {target.manifest_fqn} ({', '.join(COLUMNS)}) VALUES " + ",\n".join(values),
        params,
    )
