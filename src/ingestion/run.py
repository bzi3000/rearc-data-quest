"""Entry point for the GitHub Actions ingest workflow (D8).

    python -m ingestion.run --catalog rearc_quest --warehouse-id <id>

Lands BLS and DataUSA independently (one failing doesn't block the other), then triggers the
Databricks job with has_new=true|false unless --skip-trigger. Exits 1 if either source failed,
after triggering the job for whatever did land.
"""
from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime

from ingestion import bls, datausa, manifest, workspace
from ingestion.http import build_session

log = logging.getLogger("ingestion")


def _bool(v: str) -> bool:
    return str(v).strip().lower() in ("1", "true", "yes")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    def env(key: str, default: str | None = None) -> str | None:
        # GitHub passes unset repo variables as empty strings, so treat "" as unset.
        return os.environ.get(key) or default

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", default=env("RQ_CATALOG"), required=env("RQ_CATALOG") is None)
    p.add_argument("--landing-schema", default=env("RQ_LANDING_SCHEMA", "landing"))
    p.add_argument("--volume", default=env("RQ_VOLUME", "raw"))
    p.add_argument("--warehouse-id", default=env("RQ_WAREHOUSE_ID"), required=env("RQ_WAREHOUSE_ID") is None)
    p.add_argument("--job-name", default=env("RQ_JOB_NAME", "bls_population_refresh"))
    p.add_argument("--user-agent", default=env("BLS_USER_AGENT"), required=env("BLS_USER_AGENT") is None)
    p.add_argument("--row-drop-threshold", type=float, default=float(env("RQ_ROW_DROP_THRESHOLD", "0.10")))
    p.add_argument("--full-rehash", type=_bool, default=False)
    p.add_argument("--skip-trigger", type=_bool, nargs="?", const=True,
                   default=_bool(env("RQ_SKIP_TRIGGER", "false")),
                   help="land files only, don't start the Databricks job")
    p.add_argument("--simulate-removed", type=_names, default=_names(env("RQ_SIMULATE_REMOVED", "")),
                   help="dev only (D24): comma-separated BLS files to hide from the listing, to test "
                        "removed-file handling end to end")
    args = p.parse_args(argv)
    if args.simulate_removed and not args.catalog.endswith("_dev"):
        p.error(f"--simulate-removed is dev-only; refusing for catalog {args.catalog!r}")
    return args


def _names(v: str) -> frozenset[str]:
    return frozenset(n.strip() for n in (v or "").split(",") if n.strip())


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    target = workspace.Target(args.catalog, args.landing_schema, args.volume, args.warehouse_id)
    w = workspace.client()
    session = build_session(args.user_agent)
    ingested_at = datetime.now(UTC).replace(microsecond=0)

    log.info("target %s, manifest %s", target.volume_root, target.manifest_fqn)
    manifest.ensure_manifest(w, target)

    landed, failed = 0, []
    for name, fn in [
        ("bls", lambda: bls.ingest(w, target, session, ingested_at, args.row_drop_threshold, args.full_rehash,
                                       simulate_removed=args.simulate_removed)),
        ("datausa", lambda: datausa.ingest(w, target, session, ingested_at)),
    ]:
        try:
            n = fn()
            log.info("%s: %d new file(s) landed", name, n)
            landed += n
        except Exception:
            log.exception("%s ingestion failed", name)
            failed.append(name)

    if args.skip_trigger:
        log.info("skip-trigger set; not starting %s", args.job_name)
    else:
        run_id = workspace.trigger_job(w, args.job_name, has_new=landed > 0)
        log.info("started %s run %s (has_new=%s)", args.job_name, run_id, landed > 0)

    if failed:
        log.error("failed sources: %s", ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
