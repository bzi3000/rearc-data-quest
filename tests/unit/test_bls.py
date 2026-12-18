from datetime import datetime, timezone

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
    t1 = datetime(2026, 12, 18, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 19, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 20, tzinfo=timezone.utc)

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
