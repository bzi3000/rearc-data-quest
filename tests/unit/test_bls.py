from datetime import UTC, datetime

import pytest

from ingestion import bls, manifest

# Shape of the real BLS IIS listing.
LISTING = """<html><head><title>download.bls.gov - /pub/time.series/pr/</title></head><body><H1>download.bls.gov - /pub/time.series/pr/</H1><hr>
<pre><A HREF="/pub/time.series/">[To Parent Directory]</A><br><br>
 1/29/2026 10:30 AM        443 <A HREF="/pub/time.series/pr/pr.class">pr.class</A><br>
 2/5/2026  8:30 AM    2441298 <A HREF="/pub/time.series/pr/pr.data.0.Current">pr.data.0.Current</A><br>
 2/5/2026  8:30 AM    2441298 <A HREF="/pub/time.series/pr/pr.data.1.AllData">pr.data.1.AllData</A><br>
 1/29/2026 10:30 AM      &lt;dir&gt; <A HREF="/pub/time.series/pr/old/">old</A><br>
</pre><hr></body></html>"""


def test_parse_listing():
    assert bls.parse_listing(LISTING) == ["pr.class", "pr.data.0.Current", "pr.data.1.AllData"]


@pytest.mark.parametrize("prev,new,expected", [(100, 95, False), (100, 90, False), (100, 89, True), (None, 10, False)])
def test_row_drop_guard(prev, new, expected):
    assert bls.exceeds_row_drop(prev, new, 0.10) is expected


def test_count_rows():
    assert bls.count_rows(b"series_id\tyear\nA\t1\nB\t2\n\n") == 2


# ---- end-to-end with fakes -------------------------------------------------------------

class FakeResp:
    def __init__(self, text="", content=b"", headers=None):
        self.text, self.content, self.headers = text, content, headers or {}

    def raise_for_status(self):
        pass


class FakeSession:
    def __init__(self, files):
        self.files = files  # name -> (bytes, last_modified)

    def get(self, url, timeout=None):
        if url.endswith("/pr/"):
            links = "".join(f'<A HREF="/pub/time.series/pr/{n}">{n}</A>' for n in self.files)
            return FakeResp(text=f"<pre>{links}</pre>")
        return FakeResp(content=self.files[url.rsplit("/", 1)[1]][0])

    def head(self, url, timeout=None, allow_redirects=True):
        data, lm = self.files[url.rsplit("/", 1)[1]]
        return FakeResp(headers={"Last-Modified": lm, "Content-Length": str(len(data))})


@pytest.fixture
def fake_ws(monkeypatch):
    uploads, manifest_rows = {}, []

    def latest_entries(w, target, source):
        out = {}
        for r in manifest_rows:
            if r["source"] != source:
                continue
            prev = out.get(r["source_path"])
            cur_rows = r.get("row_count") if r["status"] == "current" else (prev.current_row_count if prev else None)
            out[r["source_path"]] = manifest.ManifestEntry(
                r["source_path"], r["status"], r.get("last_modified"), r.get("content_length"), r.get("etag"),
                r.get("sha256"), r.get("row_count"), cur_rows)
        return out

    monkeypatch.setattr(manifest, "latest_entries", latest_entries)
    monkeypatch.setattr(manifest, "record", lambda w, t, rows: manifest_rows.extend(rows))
    monkeypatch.setattr(bls.workspace, "upload", lambda w, path, content: uploads.__setitem__(path, content))
    return uploads, manifest_rows


def _data(n):
    return ("series_id\tyear\tperiod\tvalue\n" + "".join(f"S{i}\t2020\tQ01\t1.0\n" for i in range(n))).encode()


def test_ingest_is_incremental_and_guards(fake_ws):
    from ingestion.workspace import Target
    uploads, rows = fake_ws
    t = Target("c", "landing", "raw", "w")
    t1 = datetime(2026, 12, 18, tzinfo=UTC)
    t2 = datetime(2026, 12, 19, tzinfo=UTC)
    t3 = datetime(2026, 12, 20, tzinfo=UTC)

    files = {"pr.class": (b"class_code\tclass_text\n6\tAll\n", "Mon"), "pr.data.0.Current": (_data(100), "Mon")}
    assert bls.ingest(None, t, FakeSession(files), t1, 0.10, False) == 2
    assert "/Volumes/c/landing/raw/bls/pr/pr.class/ingested_at=20261218T000000Z/pr.class" in uploads

    # re-run, nothing changed: nothing landed
    assert bls.ingest(None, t, FakeSession(files), t2, 0.10, False) == 0
    assert len(uploads) == 2

    # data file shrinks 50% -> held; class file removed from source
    files2 = {"pr.data.0.Current": (_data(50), "Tue")}
    assert bls.ingest(None, t, FakeSession(files2), t3, 0.10, False) == 0
    statuses = {(r["source_path"], r["status"]) for r in rows if r["ingested_at"].startswith("2026-12-20")}
    assert statuses == {("pr.data.0.Current", "held"), ("pr.class", "removed")}


def test_removed_file_keeps_landed_copy_and_can_return(fake_ws, monkeypatch):
    """D23: a file gone from BLS gets a 'removed' tombstone; nothing landed is deleted, and the
    file lands again as 'current' if BLS brings it back (even with the same bytes)."""
    from ingestion.workspace import Target
    uploads, rows = fake_ws
    assert not hasattr(bls.workspace, "delete"), "ingestion must never delete landed files"
    t = Target("c", "landing", "raw", "w")
    cls = b"class_code\tclass_text\n6\tAll\n"
    files = {"pr.class": (cls, "Mon"), "pr.series": (b"series_id\nS1\n", "Mon")}
    bls.ingest(None, t, FakeSession(files), datetime(2026, 12, 18, tzinfo=UTC), 0.10, False)
    landed = dict(uploads)

    gone = {"pr.series": files["pr.series"]}
    assert bls.ingest(None, t, FakeSession(gone), datetime(2026, 12, 19, tzinfo=UTC), 0.10, False) == 0
    assert uploads == landed  # landed copies untouched
    tomb = [r for r in rows if r["status"] == "removed"]
    assert [(r["source_path"], r["landed_path"], r["status_reason"]) for r in tomb] == [
        ("pr.class", None, "not in BLS listing")]

    # still gone next run: no second tombstone
    bls.ingest(None, t, FakeSession(gone), datetime(2026, 12, 20, tzinfo=UTC), 0.10, False)
    assert sum(r["status"] == "removed" for r in rows) == 1

    # back with the same bytes: lands again as current
    assert bls.ingest(None, t, FakeSession(files), datetime(2026, 12, 21, tzinfo=UTC), 0.10, False) == 1
    assert rows[-1]["source_path"] == "pr.class" and rows[-1]["status"] == "current"


def test_simulate_removed_hides_files(fake_ws):
    """D24: hidden files take the real removed path, then return when the switch is cleared."""
    from ingestion.workspace import Target
    _, rows = fake_ws
    t = Target("c", "landing", "raw", "w")
    files = {"pr.class": (b"class_code\tclass_text\n6\tAll\n", "Mon"),
             "pr.footnote": (b"footnote_code\tfootnote_text\nP\tPreliminary\n", "Mon")}
    bls.ingest(None, t, FakeSession(files), datetime(2026, 12, 18, tzinfo=UTC), 0.10, False)
    bls.ingest(None, t, FakeSession(files), datetime(2026, 12, 19, tzinfo=UTC), 0.10, False,
               simulate_removed=frozenset({"pr.footnote"}))
    assert (rows[-1]["source_path"], rows[-1]["status"]) == ("pr.footnote", "removed")
    assert bls.ingest(None, t, FakeSession(files), datetime(2026, 12, 20, tzinfo=UTC), 0.10, False) == 1
    assert (rows[-1]["source_path"], rows[-1]["status"]) == ("pr.footnote", "current")
