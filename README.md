# Rearc Data Quest (Databricks Edition)

Daily pipeline that lands the BLS productivity time series (`download.bls.gov/pub/time.series/pr/`)
and the DataUSA population API in a Unity Catalog Volume, models them Bronze → Silver → Gold in a
Spark Declarative Pipeline, and answers three analytical questions in both PySpark and Spark SQL.
It ships as a Declarative Automation Bundle with `dev` and `prod` targets.

**Where ingestion runs:** on a GitHub Actions runner, not in Databricks. Free Edition serverless
compute can't resolve the BLS or DataUSA hosts, so `.github/workflows/ingest.yml` fetches the
sources daily, writes them into the Volume through the Databricks SDK, and then triggers the
Databricks job. See decision D8 in [PROCESS.md](PROCESS.md).

See [PROCESS.md](PROCESS.md) for architecture, decisions, trade-offs, and AI usage.

> Status: scaffold. Structure and configuration are in place; pipeline logic is still TODO.

## Layout

```
databricks.yml                 bundle, variables, targets (dev default, prod)
resources/
  catalog.yml                  schemas landing/bronze/silver/gold + Volume landing.raw
  bls_population.pipeline.yml  Spark Declarative Pipeline (gold_impl selects Gold source)
  bls_population_refresh.job.yml  job: anything new? → pipeline → alerts (started by ingest.yml)
  alerts.yml                   SQL Alerts, daily 09:00 America/Denver, email var.alert_email
src/
  ingestion/                   runs on GitHub Actions: run.py (entry), bls.py, datausa.py,
                               manifest.py, workspace.py (Files/SQL/Jobs APIs), http.py
  pipeline/bronze|silver/      PySpark pipeline sources
  pipeline/gold/pyspark/       Gold, primary implementation
  pipeline/gold/sql/           Gold, Spark SQL alternative
  alerts/                      alert queries
tests/unit, tests/parity       pytest
docs/                          how-tos (testing-removed-files.md: simulate a BLS removal on dev)
.github/workflows/ingest.yml   daily ingestion → triggers the Databricks job
.github/workflows/deploy.yml   CI/CD (placeholder)
```

## Bundle variables

| Variable | Default | Purpose |
|---|---|---|
| `catalog` | dev `rearc_quest_dev`, prod `rearc_quest` | Target catalog |
| `bls_user_agent` | `John Buchanan <bls@buchanan.wtf>` | Contact User-Agent BLS requires |
| `row_drop_threshold` | `0.10` | Hold a BLS file version that drops more than this share of rows |
| `gold_impl` | `pyspark` | `pyspark` or `sql`: which implementation feeds Gold |
| `alert_email` | `databricks@buchanan.wtf` | Workspace user email SQL Alerts notify (no notification destinations on Free Edition) |
| `service_principal_id` | (set once) | SP application id: prod `run_as`, and `CAN_MANAGE_RUN` on the dev job for the ingest workflow |
| `warehouse_id` | lookup `Serverless Starter Warehouse` | Warehouse for alerts and dashboard |

## Getting started

1. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and run
   `databricks auth login --host <workspace-url>`.
2. Set `workspace.host` in `databricks.yml`.
3. One time, as an admin: `CREATE CATALOG IF NOT EXISTS rearc_quest_dev;` (and `rearc_quest` for prod).
4. `databricks bundle validate` then `databricks bundle deploy` (dev is the default target).
5. Land data locally (uses your CLI profile):
   `pip install -e . && DATABRICKS_CONFIG_PROFILE=<profile> python -m ingestion.run --catalog rearc_quest_dev --landing-schema dev_<user>_landing --warehouse-id <id> --job-name "[dev <user>] bls_population_refresh" --user-agent "Name <email>"`
6. For scheduled ingestion, add the secrets and variables listed at the top of
   `.github/workflows/ingest.yml` to a GitHub environment (`prod`, optionally `dev`).

Switch Gold to the SQL implementation: `databricks bundle deploy --var="gold_impl=sql"`.

## Local tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```
