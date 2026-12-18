"""Entry point for the GitHub Actions ingest workflow (D8).

    python -m ingestion.run --catalog rearc_quest --warehouse-id <id> --job-name bls_population_refresh

Lands BLS and DataUSA (independently, so one source failing doesn't block the other),
then triggers the Databricks job with has_new=true|false. Exits non-zero if either source
failed, after the job has been triggered for whatever did land.
"""
from __future__ import annotations

import argparse
import os

from ingestion import bls, datausa, workspace
from ingestion.http import build_session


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
    p.add_argument("--full-rehash", type=lambda v: v.lower() == "true", default=False)
    p.add_argument("--skip-trigger", action="store_true", help="land files only, don't start the job")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    target = workspace.Target(args.catalog, args.landing_schema, args.volume, args.warehouse_id)
    raise NotImplementedError(
        f"TODO (Fri 18 Dec): build_session, bls.ingest, datausa.ingest into {target.volume_root}, "
        "then workspace.trigger_job unless --skip-trigger"
    )


if __name__ == "__main__":
    raise SystemExit(main())
