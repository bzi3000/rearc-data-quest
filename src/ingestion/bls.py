"""Land every file in https://download.bls.gov/pub/time.series/pr/ into the raw Volume.

Called by ingestion.run on the GitHub runner (D8). Steps:
1. Parse the directory listing (no hardcoded filenames).
2. HEAD each file and diff against the manifest (or rehash everything with full_rehash).
3. Download changed or new files to bls/pr/<file>/ingested_at=<ts>/<file> (immutable, D2b).
   If the bytes match the last landed version (same SHA-256), nothing is landed.
4. Row-drop guard (D4d): a new version with more than `row_drop_threshold` fewer rows than the
   last current version is landed with status 'held' instead of 'current'.
5. Files gone from the listing get a 'removed' manifest row (D2c, D23). Landed copies are never
   deleted; downstream keeps the last good version and the removed_files alert fires.
Returns how many files were landed as current.
"""
from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse

from ingestion import manifest, workspace

BLS_BASE_URL = "https://download.bls.gov/pub/time.series/pr/"
SOURCE = "bls"
log = logging.getLogger(__name__)


class _LinkParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "a":
            href = dict(attrs).get("href")
            if href:
                self.hrefs.append(href)


def parse_listing(html: str, base_url: str = BLS_BASE_URL) -> list[str]:
    """File names linked directly inside base_url (skips the parent link and subfolders)."""
    parser = _LinkParser()
    parser.feed(html)
    base_path = urlparse(base_url).path
    names = []
    for href in parser.hrefs:
        path = urlparse(urljoin(base_url, href)).path
        if not path.startswith(base_path) or path.endswith("/"):
            continue
        name = path[len(base_path):]
        if name and "/" not in name and name not in names:
            names.append(name)
    return sorted(names)


def list_remote_files(session, base_url: str = BLS_BASE_URL) -> list[str]:
    resp = session.get(base_url, timeout=60)
    resp.raise_for_status()
    names = parse_listing(resp.text, base_url)
    if not names:
        raise RuntimeError(f"no files found in {base_url}; listing format may have changed")
    return names


def head(session, base_url: str, name: str) -> manifest.RemoteFileInfo:
    resp = session.head(urljoin(base_url, name), timeout=60, allow_redirects=True)
    resp.raise_for_status()
    length = resp.headers.get("Content-Length")
    return manifest.RemoteFileInfo(
        source_path=name,
        last_modified=resp.headers.get("Last-Modified"),
        content_length=int(length) if length is not None else None,
        etag=resp.headers.get("ETag"),
    )


def count_rows(content: bytes) -> int:
    """Data rows in a BLS tab-delimited file (lines minus header, ignoring blank lines)."""
    lines = [ln for ln in content.splitlines() if ln.strip()]
    return max(len(lines) - 1, 0)


def exceeds_row_drop(previous_rows: int | None, new_rows: int, threshold: float) -> bool:
    """True when new_rows fell by more than `threshold` (fraction) versus previous_rows."""
    if not previous_rows:
        return False
    return (previous_rows - new_rows) / previous_rows > threshold


def ingest(w, target: workspace.Target, session, ingested_at: datetime, row_drop_threshold: float,
           full_rehash: bool, base_url: str = BLS_BASE_URL,
           simulate_removed: frozenset[str] = frozenset()) -> int:
    ts = ingested_at.strftime("%Y%m%dT%H%M%SZ")
    known = manifest.latest_entries(w, target, SOURCE)
    remote = list_remote_files(session, base_url)
    if simulate_removed:  # dev-only test switch (D24): pretend BLS dropped these files
        log.warning("SIMULATION: hiding %s from the BLS listing", ", ".join(sorted(simulate_removed)))
        remote = [n for n in remote if n not in simulate_removed]
    log.info("BLS listing: %d files", len(remote))

    rows, landed_current = [], 0
    for name in remote:
        info = head(session, base_url, name)
        prev = known.get(name)
        if not full_rehash and not manifest.has_changed(prev, info):
            log.info("unchanged %s", name)
            continue

        resp = session.get(urljoin(base_url, name), timeout=300)
        resp.raise_for_status()
        content = resp.content
        sha = hashlib.sha256(content).hexdigest()
        if prev and prev.status != "removed" and prev.sha256 == sha:
            log.info("same bytes %s (headers changed only)", name)
            continue

        row_count = count_rows(content)
        status, reason = "current", None
        if name.startswith("pr.data.") and exceeds_row_drop(prev.current_row_count if prev else None,
                                                            row_count, row_drop_threshold):
            status = "held"
            reason = f"row count {row_count} vs {prev.current_row_count} exceeds drop threshold {row_drop_threshold}"
            log.warning("HELD %s: %s", name, reason)

        landed_path = f"{target.volume_root}/bls/pr/{name}/ingested_at={ts}/{name}"
        workspace.upload(w, landed_path, content)
        log.info("landed %s (%s, %d rows)", landed_path, status, row_count)
        rows.append({
            "source": SOURCE, "source_path": name, "landed_path": landed_path,
            "ingested_at": ingested_at.isoformat(), "last_modified": info.last_modified,
            "content_length": info.content_length if info.content_length is not None else len(content),
            "etag": info.etag, "sha256": sha, "row_count": row_count, "status": status,
            "status_reason": reason,
        })
        landed_current += status == "current"

    for name, prev in known.items():
        if name not in remote and prev.status != "removed":
            log.warning("REMOVED from source: %s", name)
            rows.append({"source": SOURCE, "source_path": name, "landed_path": None,
                         "ingested_at": ingested_at.isoformat(), "status": "removed",
                         "status_reason": "not in BLS listing"})

    manifest.record(w, target, rows)
    return landed_current
