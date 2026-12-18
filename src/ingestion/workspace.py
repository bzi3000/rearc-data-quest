"""Databricks side of ingestion, used from the GitHub runner (D8).

Auth comes from the environment through databricks-sdk unified auth:
DATABRICKS_HOST plus DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET (service principal
OAuth M2M, D6c). Locally, a CLI profile works too (DATABRICKS_CONFIG_PROFILE).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import BinaryIO


@dataclass(frozen=True)
class Target:
    """Where ingestion writes. Names come from CLI args so dev prefixes are respected."""

    catalog: str
    landing_schema: str
    volume: str
    warehouse_id: str

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.landing_schema}/{self.volume}"

    @property
    def manifest_fqn(self) -> str:
        return f"{self.catalog}.{self.landing_schema}.ingest_manifest"


def client():
    """Return a WorkspaceClient using unified auth from the environment."""
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def upload(w, path: str, content: BinaryIO) -> None:
    """Write one file to the Volume with the Files API. Never overwrites (immutable landing, D2b)."""
    w.files.upload(path, content, overwrite=False)


def run_sql(w, target: Target, statement: str, parameters: list | None = None) -> list[list]:
    """Run a statement on the SQL warehouse and return its rows (manifest reads/writes)."""
    raise NotImplementedError("TODO (Fri 18 Dec): w.statement_execution.execute_statement(..., wait_timeout='30s')")


def trigger_job(w, job_name: str, has_new: bool) -> int:
    """Find the job by name and start it with job parameter has_new. Returns the run id."""
    raise NotImplementedError("TODO (Fri 18 Dec): w.jobs.list(name=job_name) then w.jobs.run_now(...)")
