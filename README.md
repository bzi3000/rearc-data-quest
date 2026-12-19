# Rearc Data Quest (Databricks Edition)

Daily pipeline that lands the BLS productivity time series (`download.bls.gov/pub/time.series/pr/`)
and the DataUSA population API in a Unity Catalog Volume, models them Bronze → Silver → Gold in a
Spark Declarative Pipeline, and answers three analytical questions in both PySpark and Spark SQL.
It ships as a Declarative Automation Bundle with `dev` and `prod` targets.

**Where ingestion runs:** on a GitHub Actions runner, not in Databricks. Free Edition serverless
compute can't resolve the BLS or DataUSA hosts, so `.github/workflows/ingest.yml` fetches the
sources daily, writes them into the Volume through the Databricks SDK, and then triggers the
Databricks job. See decision D8 in [docs/decisions.md](docs/decisions.md).

See [PROCESS.md](PROCESS.md) for architecture, trade-offs, AI usage and the retrospective, and [docs/decisions.md](docs/decisions.md) for every decision.

> Status: complete. Deployed to dev (developer CLI) and prod (GitHub Actions CI/CD), with daily ingestion.

## Layout

```
databricks.yml                 bundle, variables, targets (dev default, prod)
resources/
  catalog.yml                  schemas landing/bronze/silver/gold + Volume landing.raw
  bls_population.pipeline.yml  Spark Declarative Pipeline (gold_impl selects Gold source)
  bls_population_refresh.job.yml  job: anything new? → pipeline refresh (started by ingest.yml)
  alerts.yml                   SQL Alerts, daily 09:00 America/Denver, email var.alert_email
  analytics.yml                AI/BI dashboard + Genie space over gold (rq_analysts can view/ask)
src/
  ingestion/                   runs on GitHub Actions: run.py (entry), bls.py, datausa.py,
                               manifest.py, workspace.py (Files/SQL/Jobs APIs), http.py
  pipeline/bronze|silver/      PySpark pipeline sources
  pipeline/gold/pyspark/       Gold, primary implementation
  pipeline/gold/sql/           Gold, Spark SQL alternative
  alerts/                      alert queries
  dashboards/                  dashboard definition (.lvdash.json)
tests/unit, tests/parity       pytest
docs/                          decisions.md (decision log), testing-removed-files.md, screenshots/
.github/workflows/ingest.yml   daily ingestion → triggers the Databricks job
.github/workflows/deploy.yml   CI/CD: tests + validate on PRs, approved prod deploy from main
```

## Bundle variables

| Variable | Default | Purpose |
|---|---|---|
| `catalog` | dev `rearc_quest_dev`, prod `rearc_quest` | Target catalog |
| `bls_user_agent` | `John Buchanan <bls@buchanan.wtf>` | Contact User-Agent BLS requires |
| `row_drop_threshold` | `0.10` | Hold a BLS file version that drops more than this share of rows |
| `gold_impl` | `pyspark` | `pyspark` or `sql`: which implementation feeds Gold |
| `alert_email` | `databricks@buchanan.wtf` | Workspace user email SQL Alerts notify (no notification destinations on Free Edition) |
| `service_principal_id` | per target | This environment's SP application id (D28): `bls-deploy-dev` in dev, `bls-deploy-prod` in prod (`run_as`) |
| `analyst_group` | `rq_analysts` | Group with read-only access to the gold schema (D25) |
| `warehouse_id` | lookup `Serverless Starter Warehouse` | Warehouse for alerts and dashboard |

## Getting started

1. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and run
   `databricks auth login --host <workspace-url>`.
2. Set `workspace.host` in `databricks.yml`.
3. Do the [one-time setup](#one-time-setup-admin) below.
4. `databricks bundle validate` then `databricks bundle deploy` (dev is the default target).
5. Land data locally (uses your CLI profile):
   `pip install -e . && DATABRICKS_CONFIG_PROFILE=<profile> python -m ingestion.run --catalog rearc_quest_dev --landing-schema dev_<user>_landing --warehouse-id <id> --job-name "[dev <user>] bls_population_refresh" --user-agent "Name <email>"`
6. For scheduled ingestion, add the secrets and variables listed at the top of
   `.github/workflows/ingest.yml` to a GitHub environment (`prod`, optionally `dev`).

## CI/CD (D27)

`.github/workflows/deploy.yml`: pull requests run lint, tests (including the PySpark/SQL Gold
parity test) and `bundle validate` for dev and prod. A push to `main` runs the same checks, then
deploys prod after approval in the `prod` GitHub environment. dev is deployed from your own CLI.
Branch flow (D29): work lands on the long-lived `dev` branch by PR, then `dev` is PR'd into `main`;
only `main` deploys prod.

> **High privilege (D30):** `bls-deploy-prod`'s secret needs the `access-management` scope so the
> deploy can apply the bundle's ACLs. See D30 in [docs/decisions.md](docs/decisions.md) for why and the manual alternative.

Setup (Settings > Environments in GitHub):
- `dev` and `prod` environments, each with secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`,
  `DATABRICKS_CLIENT_SECRET`: `bls-deploy-dev`'s secret in `dev`, `bls-deploy-prod`'s in `prod` (D28).
- `prod`: add yourself as a required reviewer, and the ingest variables: `RQ_CATALOG=rearc_quest`,
  `RQ_LANDING_SCHEMA=landing`, `RQ_WAREHOUSE_ID`, `RQ_JOB_NAME=bls_population_refresh`,
  `BLS_USER_AGENT`.
- Do the prod part of the one-time setup below before the first prod deploy.

## One-time setup (admin)

The bundle manages schemas, the Volume and schema/volume grants, but not the catalogs, the group or
the warehouse ACL (Free Edition has one warehouse, so the bundle can't own it). Do these once.

1. Create the analyst group: Settings > Identity and access > Groups > Add group, name
   `rq_analysts` (bundle variable `analyst_group`). Add analysts to it. Create it before the first
   deploy, because the gold schema grant fails if the group doesn't exist.
2. Catalogs and catalog-level grants. Run in a SQL editor; `<dev-sp-app-id>` and `<prod-sp-app-id>`
   are the `service_principal_id` values of the two targets in `databricks.yml` (D28):
   ```sql
   -- dev: the developer deploys and owns the dev schemas; the SP only ingests
   CREATE CATALOG IF NOT EXISTS rearc_quest_dev;
   GRANT USE CATALOG ON CATALOG rearc_quest_dev TO `<dev-sp-app-id>`;
   GRANT USE CATALOG ON CATALOG rearc_quest_dev TO `rq_analysts`;

   -- prod: the SP deploys, so it also creates the schemas
   CREATE CATALOG IF NOT EXISTS rearc_quest;
   GRANT USE CATALOG, CREATE SCHEMA ON CATALOG rearc_quest TO `<prod-sp-app-id>`;
   GRANT USE CATALOG ON CATALOG rearc_quest TO `rq_analysts`;
   ```
   Schema access comes from the bundle: analysts get `USE SCHEMA` + `SELECT` on gold only (D25).
3. Warehouse: SQL Warehouses > Serverless Starter Warehouse > Permissions: `rq_analysts` and both SPs
   get **Can use**. Or with the CLI:
   ```bash
   databricks warehouses update-permissions <warehouse-id> --json '{"access_control_list": [
     {"group_name": "rq_analysts", "permission_level": "CAN_USE"},
     {"service_principal_name": "<dev-sp-app-id>", "permission_level": "CAN_USE"},
     {"service_principal_name": "<prod-sp-app-id>", "permission_level": "CAN_USE"}]}'
   ```

Switch Gold to the SQL implementation: `databricks bundle deploy --var="gold_impl=sql"`.

## Local tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```
