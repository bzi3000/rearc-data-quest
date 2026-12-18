"""Databricks side of ingestion, used from the GitHub runner (D8).

Auth comes from the environment through databricks-sdk unified auth:
DATABRICKS_HOST plus DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET (service principal
OAuth M2M, D6c/D9). Locally, a CLI profile works too (DATABRICKS_CONFIG_PROFILE).
"""
from __future__ import annotations

import io
import posixpath
import time
from dataclasses import dataclass

SQL_TIMEOUT_S = 600  # a cold 2X-Small warehouse can take a few minutes to start


@dataclass(frozen=True)
class Target:
    """Where ingestion writes. Names come from args so dev prefixes are respected."""

    catalog: str
    landing_schema: str
    volume: str
    warehouse_id: str

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.landing_schema}/{self.volume}"

    @property
    def manifest_fqn(self) -> str:
        return f"`{self.catalog}`.`{self.landing_schema}`.ingest_manifest"


def client():
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def upload(w, path: str, content: bytes) -> None:
    """Write one file to the Volume. Never overwrites (immutable landing, D2b)."""
    w.files.create_directory(posixpath.dirname(path))
    w.files.upload(path, io.BytesIO(content), overwrite=False)


def run_sql(w, target: Target, statement: str, parameters: dict | None = None) -> list[list]:
    """Run a statement on the warehouse, wait for it, and return rows as lists of strings.

    parameters: {name: value} (STRING) or {name: (value, "TYPE")}.
    """
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    items = []
    for name, value in (parameters or {}).items():
        value, typ = value if isinstance(value, tuple) else (value, "STRING")
        items.append(StatementParameterListItem(name=name, value=None if value is None else str(value), type=typ))

    resp = w.statement_execution.execute_statement(
        statement=statement, warehouse_id=target.warehouse_id, parameters=items or None, wait_timeout="50s"
    )
    deadline = time.monotonic() + SQL_TIMEOUT_S
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            w.statement_execution.cancel_execution(resp.statement_id)
            raise TimeoutError(f"SQL statement {resp.statement_id} still running after {SQL_TIMEOUT_S}s")
        time.sleep(5)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        err = resp.status.error.message if resp.status.error else resp.status.state
        raise RuntimeError(f"SQL failed: {err}")
    return (resp.result.data_array or []) if resp.result else []


def trigger_job(w, job_name: str, has_new: bool) -> int:
    """Find the job by exact name and start it with job parameter has_new. Returns the run id."""
    matches = [j for j in w.jobs.list(name=job_name)]
    if len(matches) != 1:
        raise RuntimeError(f"expected exactly one job named {job_name!r}, found {len(matches)}")
    run = w.jobs.run_now(matches[0].job_id, job_parameters={"has_new": str(has_new).lower()})
    return run.response.run_id
