# Decision log

Every design decision, in the order it was made. PROCESS.md summarizes them; this file has the
detail. Each was discussed and approved by the developer (the planning conversation log records
the discussion verbatim). "Client question" marks items we would confirm with a client.

## Summary

| # | Topic | Decision | Status |
|---|-------|----------|--------|
| D0 | Planning files location | `/planning/` in the project's shared folder | Decided |
| D1 | Unity Catalog layout | One schema per layer (`bronze`, `silver`, `gold`) plus a separate `landing` schema holding the raw-files Volume | Decided |
| D2a | Change detection | Manifest Delta table `landing.ingest_manifest`. Per-file HEAD request: Last-Modified (to the second), exact Content-Length, ETag if offered. Optional `full_rehash` job parameter for periodic hash reconciliation. | Decided (verify BLS headers in build) |
| D2b | Landing layout | Versioned immutable paths `bls/pr/<file>/ingested_at=<ts>/`. Enables our own backfill/history. Footnote projected storage growth (files are under ~4 MB each). | Decided |
| D2c | Removed files | Covered by versioned folders. Revisit once downstream use is understood; likely add an alert. Resolved by D23. | Resolved (D23) |
| D2d | User-Agent contact | `John Buchanan <bls@buchanan.wtf>`, set as a bundle variable so the client can change it | Decided |
| D3a | Bronze | Maximally robust: every column as text (string/variant), plus `_source_file`, `_ingested_at`. Typing happens in Silver. Expectations warn only. | Decided |
| D3b | Q05 (annual average) | Split Silver by grain: `bls_pr_quarterly` and `bls_pr_annual`. Must be called out in documentation. Reversible because Silver rebuilds from immutable raw files. | Decided |
| D3c | Primary language | Both implemented as code. PySpark primary, Spark SQL alternative as `.sql` files, parity test. Bundle variable toggles which implementation feeds Gold. | Decided |
| D3d | Gold modeling | Thin star (`fact_productivity_quarterly`, `dim_series`, population by year) with the three answers as materialized views | Decided |
| D3e | Missing quarters / best year | No imputation or averaging. The current year is expected to be short until Q4 publishes. Any gap in a past year triggers an alert. | Decided (alert mechanism in Resource 4) |
| D3f | Silver build method | AUTO CDC FROM SNAPSHOT into SCD2 tables (full history of BLS revisions and removals). Documented as a decision; revert to current-state if there is pushback or the merge becomes a performance problem. | Decided |
| D3g | Silver expectations | Schema mismatch (missing expected column) fails the update. Null or malformed keys are dropped and routed to `silver.bls_pr_quarantine`, which also feeds an alert. | Decided |
| D3h | Dimension history | Silver series and lookup tables are SCD2. Gold `dim_series` exposes current labels only. | Decided |
| D4a | Job shape | One job `bls_population_refresh` runs `ingest_bls` and `ingest_datausa` in parallel, then a condition task (skip if nothing new), then `pipeline_refresh` (triggered), then a SQL alert evaluation. Daily schedule. | Decided |
| D4b | Alert mechanism | Databricks SQL Alerts (documented decision). Notification destination created by a workspace admin (Free Edition has no account console). | Decided (verified on Free Edition; recipient revised by D22) |
| D4c | Alert recipient | `databricks@buchanan.wtf` through a notification destination, as a per-target variable. Revised by D22: user email, because Free Edition has no notification destinations. | Revised (D22) |
| D4d | Fail vs. alert severity | Do not fail on gaps or individual removals: publish Gold with completeness flags and alert. Guard: a new BLS file version whose row count drops more than `row_drop_threshold` (bundle variable, default 10%) vs. the previous version is landed but held (not promoted) and alerts. | Decided |
| D5 | Bonus scope | All four: UC grants for read-only analysts on `gold`, AI/BI dashboard, CI/CD (GitHub Actions), Genie space. Genie is tried as a bundle resource first; if that fails, remove it or do it manually with a how-to in the docs. | Decided |
| D6a | Target set | `dev` (default, `mode: development`, deployed manually with `databricks bundle deploy`) and `prod` (`mode: production`, deployed only from a GitHub Action). Both are in one Free Edition workspace, separated by catalog. Staging is documented as a real-client recommendation. | Decided |
| D6b | Prod run identity | Service principal (user confirmed one can be created on Free Edition, with a Secrets tab) | Decided |
| D6c | CI auth | SP OAuth M2M secret in GitHub Secrets (PAT fallback). GitHub OIDC is not possible on Free Edition (federation policies are account-level). Documented in both the Strong Recommendations and Free Edition Limitations sections. | Decided |
| D7 | Period of performance | Wed 16 Dec (planning) to Sun 20 Dec 2026, submission by end of day 20 Dec. Phases: planning (16th evening), feasibility (17th afternoon), ingestion and Silver (18th), Gold and consumption (19th), deploy and document (20th). | Decided (draft SOW) |
| R1 | RISK: Free Edition outbound internet limited to trusted domains | Serverless may not reach download.bls.gov or the DataUSA API. Test first; fallback is landing via an external runner and the Files API. | Confirmed 2026-12-17; resolved by D8 |
| D8 | Ingestion location | Ingestion runs on a GitHub Actions runner (daily schedule), not in Databricks. It writes files to `landing.raw` via the Files API and manifest rows via the SQL Statement Execution API as the service principal, then triggers `bls_population_refresh` with `has_new`. The job keeps the new-data check, the pipeline and the alerts. Reason: Free Edition serverless DNS allow-list blocks download.bls.gov, api.bls.gov and honolulu-api.datausa.io (verified 2026-12-17). On a paid workspace ingestion moves back into the job. Documented in PROCESS.md and Free Edition limitations. | Decided |
| D9 | SP OAuth secret scoping | One OAuth secret for the service principal, used by both deploy and ingest workflows. Amended 2026-12-17: includes `all-apis` (security-significant: full API access within the SP's permissions), because the SDK requests it by default. Open item: request explicit scopes instead. Original scopes: workspace, jobs, pipelines, unity-catalog, sql, alerts, dashboards, genie, bundle-deployments, files. Two least-privilege secrets (deploy vs. ingest) were proposed and declined: most clients prefer one set of credentials to manage and rotate. Documented as a decision and trade-off. Revised 2026-12-19: `all-apis` removed. The secret has explicit scopes (alerts, bundle-deployments, dashboards, files, jobs, pipelines, sql, unity-catalog, workspace). Ingestion requests `files jobs sql` via `WorkspaceClient(scopes=...)` (override `RQ_OAUTH_SCOPES`); deploy.yml writes a CLI profile with `scopes`. Neither reads scopes from env vars. No authentication scope added. | Revised |
| D10 | Silver data file | Silver value tables are built from `pr.data.1.AllData` (bundle variable `bls_data_file`), because Q2 asks for every series_id and AllData is the superset. Silver = cleaned, conformed tables with SCD2 history; all dimensional modeling (thin star) stays in Gold. | Decided |
| D11 | SP access to the dev job | Bundle variable `service_principal_id` (SP application id) grants the SP `CAN_MANAGE_RUN` on the dev job, so the ingest workflow can find and start it (`jobs.list` hides jobs the caller can't view). The same variable sets prod `run_as`. Managed in the bundle, not the UI, per the user. | Decided |
| D12 | Manifest and landing grants | Bundle-managed grants: the SP gets USE SCHEMA, CREATE TABLE, SELECT and MODIFY on `landing`, plus READ and WRITE on the `raw` volume. In dev, the developer gets SELECT on `landing`, because the SP owns the manifest the pipeline reads. USE CATALOG for the SP stays a one-time manual grant (the bundle doesn't manage catalogs). | Decided |
| D13 | BLS header normalization | All BLS headers are trimmed and lowercased when read (Bronze and Silver), because BLS header case varies (`pr.seasonal` uses `Seasonal_code`). | Decided |
| D14 | Q1 standard deviation | `population_stddev` is the sample standard deviation. The population standard deviation is shown next to it as `population_stddev_pop`. | Decided (reviewed 2026-12-19) |
| D15 | Q2 tie-break | When two years have the same summed value, the earlier year is the best year. Sums cover Q01-Q04 only, and `quarter_count` / `is_complete_year` flag partial years. | Decided (reviewed 2026-12-19) |
| D16 | Series label columns | `dim_series.series_label` = sector_name, class_text, measure_text, duration_text joined with " \| ". These lookup column names are assumed from the BLS pr layout, and verified on the first Gold run (2026-12-18). | Decided (reviewed 2026-12-19) |
| D17 | Null population handling | Proposal: a null population after parsing fails the update instead of dropping the row. A float-cast bug (`316128839.0` read as "3.16128839E8", cast to null) silently emptied `silver.population_by_year` while the pipeline stayed green. The parser is fixed. Superseded by D20 (quarantine). | Resolved by D20 |
| D18 | Q3 population gaps | Q3 population nulls are expected: DataUSA ACS 1-year starts in 2013, has no 2020 release, and 2025+ isn't published yet. Resolved by D21 (flag in Gold, plus documentation). | Resolved by D21 |
| D19 | Partial-year winners in Q2 | A year with fewer than 4 quarters can be a series' best year (the brief's definition), and Q2 logic stays unchanged. A SQL Alert (`partial_year_best`) fires when any best year is partial, because partial years can mean missing or misreported data. 2026-12-18 data: one case, PRS32006212 1987 (3 quarters; the series starts in 1987). The brief's sample values (1996/2000) don't match the full-data result (2022). | Decided |
| D20 | Unparseable population rows | Rows whose year or population can't be parsed go to `silver.population_quarantine` (reason, source file, ingestion time), the same pattern as the BLS quarantine. Rows are not dropped quietly. Whether the quarantine fails the update or only alerts is still to discuss. | Decided (fail vs alert open) |
| D21 | Q3 `population_available` | Gold Q3 has a `population_available` boolean (PySpark and SQL). Nulls are expected: ACS 1-year starts in 2013, has no 2020 release, and 2025-2026 aren't published yet. Q3 starts in 1988 (% change series, no 1987 Q01). The ~5.2M jump in 2024 is real ACS data. | Decided |
| D22 | Alert notifications | SQL Alerts subscribe the workspace user email `databricks@buchanan.wtf` (bundle variable `alert_email`) instead of a notification destination. Free Edition has no notification destinations (confirmed in Settings > Notifications; there's no account console). On a paid workspace, switch to `destination_id`. Listed under Free Edition limitations. | Decided |
| D23 | Files removed from BLS | Tombstone and alert. Ingestion appends a `removed` manifest row; landed copies stay (immutable landing). Every downstream table fed by the file keeps its last good version, not only core files. Alert `removed_files` fires daily while a file's latest status is `removed`. A returning file lands again as `current`. Rejected: deleting from the Volume to mirror BLS. | Decided |
| D24 | Removed-file test switch | Dev-only `simulate_removed` input on the ingest workflow (env `RQ_SIMULATE_REMOVED`, `--simulate-removed`) hides named files from the BLS listing so the real removed path runs end to end. Default empty. Refused outside dev by the workflow and by `ingestion.run` (catalog must end in `_dev`). Steps in docs/testing-removed-files.md; one line in PROCESS.md to keep it short. | Decided |
| D25 | Analyst grants | Read-only group `rq_analysts` (variable `analyst_group`): `USE SCHEMA` + `SELECT` on gold only, via bundle schema grants. `USE CATALOG` and warehouse CAN USE granted by hand (README one-time setup, dev and prod). Silver (e.g. quarantine) only with the client's approval. Prod SP also needs `USE CATALOG, CREATE SCHEMA` on `rearc_quest`. | Decided |
| D26 | Dashboard and Genie | Both as bundle resources in `resources/analytics.yml`, over gold only. Genie spaces are supported by the current CLI (v1.32, direct engine default), so no fallback needed. `embed_credentials: false` so viewers' UC grants apply. `rq_analysts`: CAN_READ on the dashboard, CAN_RUN on Genie. Genie has curated instructions, sample questions and example SQL. SP secret and deploy.yml scopes add `genie`. | Decided |
| D27 | CI/CD | deploy.yml: PR = ruff + pytest (incl. Gold parity) + `bundle validate` dev and prod; push to main = same, then `bundle deploy -t prod` gated by the `prod` GitHub environment's required reviewer; manual dispatch too. dev stays manual per developer (development mode would create an SP-owned dev copy). CLI auth = generated profile with explicit scopes incl. `genie`. Prod target grants workspace `admins` CAN_MANAGE on SP-owned resources. | Decided |
| D28 | One SP per environment | `bls-deploy-dev` (dev ingest, CI validate) and `bls-deploy-prod` (prod deploy, run_as, prod ingest), each with its own explicit-scope secret in its GitHub environment. `service_principal_id` set per target. Supersedes the single-SP part of D9; each SP still does both deploy and ingest in its environment. | Decided |
| D29 | Branching | Long-lived `dev` branch: changes PR'd into `dev`, then `dev` into `main`. deploy.yml checks run on PRs into `dev` and `main`; prod deploys only from `main` (manual runs on other branches skip the deploy). | Decided |
| D30 | access-management scope (HIGH PRIVILEGE) | `bls-deploy-prod`'s secret adds `access-management`, required by the Permissions API to apply the bundle's ACLs (admins CAN_MANAGE, analyst access to dashboard/Genie). Only the prod deploy requests it. Called out prominently in PROCESS.md and README as high privilege. Rejected: dropping permission blocks for manual ACLs (drift). | Decided |

## Details

### D8: Ingestion runs on GitHub Actions, not in Databricks (2026-12-17)
- **Finding:** a reachability test from a Free Edition serverless notebook got DNS failures
  ("Temporary failure in name resolution") for `download.bls.gov`, `api.bls.gov` and
  `honolulu-api.datausa.io`, while PyPI and GitHub resolved. Free Edition limits outbound
  traffic to an allow-list of trusted domains. This was risk R1 in the SOW.
- **Decision:** the ingestion module runs on a GitHub-hosted runner on a daily schedule. It
  keeps the planned logic (listing parse, HEAD diff against the manifest, contact User-Agent,
  retries, row-drop guard, DataUSA hash) and writes into Unity Catalog through the Databricks
  SDK: files via the Files API into `landing.raw`, manifest rows via the SQL Statement
  Execution API, authenticated as the service principal (OAuth M2M). It then triggers
  `bls_population_refresh` with `has_new`, and the job runs the new-data check, the pipeline
  and the alerts.
- **Alternatives considered:** a 14-day paid trial workspace (open egress, and GitHub OIDC
  federation via the account console), rejected because evaluation may fall outside the trial
  window over the holidays.
- **Paid workspace:** ingestion moves back into the job as `ingest_bls` / `ingest_datausa`
  serverless tasks with the same modules, and the schedule moves from the workflow to the job.

### D9: One service principal OAuth secret for deploy and ingest (2026-12-17)
- One secret, used by both `deploy.yml` and `ingest.yml`, with explicit scopes (listed below).
- **Security-significant, revised 2026-12-19: no `all-apis`.** The Databricks SDK and CLI request
  `all-apis` for OAuth M2M unless told otherwise, so the first ingest failed with `Scopes 'all-apis'
  are not assigned to the client`. We briefly added `all-apis` to the secret (2026-12-17), which let
  the credential call every API the SP is authorized for. It is now gone: the secret carries
  explicit scopes (alerts, bundle-deployments, dashboards, files, jobs, pipelines, sql,
  unity-catalog, workspace; no provisioning, notifications or environments), and each client asks
  for only what it uses:
  - Ingestion: `WorkspaceClient(scopes=...)`, default `files jobs sql` (repo variable
    `RQ_OAUTH_SCOPES` overrides). The SDK can't read scopes from an environment variable.
  - CLI (deploy.yml): a generated `~/.databrickscfg` profile with `scopes = ...`; the CLI also can't
    read scopes from the environment.
  - No authentication-level scope was added. A missing scope fails with an error naming it; add
    only that one, to the secret and the client's list.
  Remaining boundary is still the SP's own permissions. Rotate the secret on a schedule; on a paid
  account, replace it with GitHub OIDC federation.
- **Trade-off:** two least-privilege secrets (deploy vs. ingest) were considered. Most clients
  prefer one set of credentials to manage and rotate, so we chose one. The cost is that the daily
  ingest workflow carries deploy rights. A client with stricter controls can clone the secret
  into two with narrower scopes without code changes (only GitHub secrets change).
- **Superseded in part by D28:** one SP per environment instead of one for both.

### D10: Silver is built from `pr.data.1.AllData` (2026-12-18)
- Silver's cleaned, conformed BLS value tables (`bls_pr_quarterly`, `bls_pr_annual`) take their
  snapshots from `pr.data.1.AllData`, set by the bundle variable `bls_data_file`.
- Why: Q2 asks for every `series_id`, and AllData is the superset (it also includes series
  `pr.data.0.Current` may leave out). Bronze still loads every `pr.data.*` file.
- Medallion roles: Silver holds cleaned, typed, conformed tables with history (SCD2). All dimensional
  modeling (the thin star) happens in Gold.
- Reversible: change the variable and full-refresh the two Silver tables.

### D11-D13: Access and robustness fixes found on the first dev runs (2026-12-18)
- **D11:** the bundle variable `service_principal_id` grants the SP `CAN_MANAGE_RUN` on the dev
  job, because `jobs.list` hides jobs the caller can't view. The same variable sets prod `run_as`.
- **D12:** landing grants are managed by the bundle. The SP gets schema and volume write. In dev,
  the developer gets SELECT on `landing`, because the SP owns the manifest the pipeline reads.
  USE CATALOG stays a one-time admin grant.
- **D13:** BLS headers are trimmed and lowercased on read, because their case varies
  (`pr.seasonal` uses `Seasonal_code`).

### D14-D16: Gold answer choices (pending review)
- **D14:** Q1 reports the sample standard deviation, with the population standard deviation next to it.
- **D15:** Q2 sums Q01-Q04 only, and ties go to the earlier year. `quarter_count` and
  `is_complete_year` flag partial years. No imputation (D3e).
- **D16:** `series_label` = sector | class | measure | duration, from the current Silver lookups.

### D17/D20: Unparseable population rows go to quarantine (2026-12-19)
- A float-cast bug once emptied `silver.population_by_year` while the pipeline stayed green, because
  `expect_or_drop` dropped every row. Rows must not be dropped quietly, and a bad record shouldn't
  fail the whole update either.
- **Decision:** rows whose year or population can't be parsed go to `silver.population_quarantine`
  (with reason, source file and ingestion time), the same pattern as `silver.bls_pr_quarantine`.
  Whether this quarantine fails the update or only alerts is still open for discussion.

### D18/D21: `population_available` flag on Q3 (2026-12-19)
- Gold `q3_prs30006032_q01_with_population` has `population_available` (true when the year has a
  population). The flag lives in Gold, where the answer is modeled.
- Nulls are expected: DataUSA ACS 1-year starts in 2013, has no 2020 release (COVID), and 2025-2026
  aren't published yet. On dev (2026-12-19), Q3 has 39 rows for 1988-2026 and population on 11 years.
- Q3 starts in 1988 because PRS30006032 is a "% change" series: its first observation needs a prior
  quarter, so there is no 1987 Q01.
- The jump of about 5.2M people in 2024 is real in the ACS data, not a pipeline artifact.

### D19: Partial years may win Q2, and they raise an alert (2026-12-19)
- By the brief's definition (largest sum of `value` across a year's quarters), a year with fewer
  than 4 quarters can still be a series' best year, and we keep it. No imputation (D3e).
- Partial years can mean missing or misreported data, so a SQL Alert (`partial_year_best`,
  `src/alerts/partial_year_best.sql`) fires when any Q2 best year has `is_complete_year = false`.
- On the 2026-12-18 data: 283 series, all labeled. Exactly one partial winner: PRS32006212 in 1987
  (3 quarters, 18.7). The series is "% change from previous quarter" and starts in 1987, so Q01
  doesn't exist.
- The brief's sample values (best years 1996/2000) are illustrative and don't match the full-data
  result (2022). Our answer comes from the full `pr.data.1.AllData` file (D10).

### D22: SQL Alerts notify a user email, not a notification destination (2026-12-19)
- Free Edition has no notification destinations: Settings > Notifications doesn't offer them, and
  there's no account console. Alerts subscribe the workspace user `databricks@buchanan.wtf`
  directly (bundle variable `alert_email`). This is why that address was chosen in planning (D4c).
- On a paid workspace, create a notification destination (for example, a team email list or Slack)
  and switch each alert's subscription from `user_email` to `destination_id`.

### D23: Files removed from BLS: tombstone, keep last good, alert (2026-12-19; resolves D2c)
- When a file disappears from the BLS listing, ingestion appends a `removed` row to the manifest
  with the run's timestamp (no landed path). Nothing in the Volume is deleted: landing is versioned
  and immutable (D2b), so history and replays still work.
- A tombstone is not a snapshot. AUTO CDC FROM SNAPSHOT only sees `current` versions, so every
  Silver table fed by that file (data, series and each lookup, not only core files) keeps its last
  good version instead of closing all its rows. Gold builds on Silver, so it keeps those rows too.
- The `removed_files` alert (`src/alerts/removed_files.sql`) fires daily while any file's latest
  manifest row is `removed`. If BLS brings the file back, it lands again as `current` (even with
  identical bytes) and flows downstream as a normal new snapshot.
- Rejected: mirroring BLS exactly by deleting from the Volume. It matches byte for byte but loses
  the audit trail and the ability to replay from landing.
- Tests: `test_removed_file_keeps_landed_copy_and_can_return` (ingestion) and
  `test_removed_file_keeps_last_good_version` (Silver, a lookup table and the data table).
- D24: a dev-only `simulate_removed` workflow input tests this end to end
  ([testing-removed-files.md](testing-removed-files.md)).

### D25: Read-only analysts see Gold only (2026-12-19; bonus D5)
- Group `rq_analysts` (variable `analyst_group`) gets `USE SCHEMA` + `SELECT` on gold through the
  bundle's schema grants, plus `USE CATALOG` and warehouse **Can use** by hand (README, one-time
  setup). Bronze, Silver and landing stay invisible: Gold is the published product.
- Silver access (for example, the quarantine tables) is the client's call, so we'd ask first.
- Catalogs, catalog grants and the warehouse ACL stay manual: the bundle doesn't own the catalog,
  and Free Edition's single warehouse can't be a bundle resource.

### D26: Dashboard and Genie space as bundle resources (2026-12-19; bonus D5)
- `resources/analytics.yml` deploys an AI/BI dashboard (Q1 counters, population and Q3 lines, Q2
  and Q3 tables) and a Genie space, both over gold only. Genie spaces are a bundle resource in the
  current CLI (direct engine, the default), so no manual setup or API script was needed.
- Both run with the viewer's credentials (`embed_credentials: false`), so UC grants decide what
  anyone sees. `rq_analysts` get **Can view** on the dashboard and **Can run** on the Genie space.
- The Genie space has curated instructions (joins, best-year rule, sample stddev), sample
  questions and example SQL. The deploy secret gained the `genie` scope.

### D27: CI/CD to dev and prod (2026-12-19; bonus D5)
- `deploy.yml`: PRs run lint, tests and `bundle validate -t dev/-t prod`. Pushes to `main` run
  the same, then `bundle deploy -t prod` behind the `prod` GitHub environment's required reviewer.
- dev stays a per-developer manual deploy: development mode prefixes resources with the deploying
  identity, so a CI deploy to dev would create a second, SP-owned copy.
- The CLI uses a generated profile with explicit scopes (D9), never `all-apis`.
- Prod is owned by the SP; workspace `admins` get CAN_MANAGE on prod resources to monitor and rerun.

### D28: One service principal per environment (2026-12-19; supersedes D9's single SP)
- `bls-deploy-dev` (GitHub environment `dev`: dev ingest, CI validate) and `bls-deploy-prod`
  (`prod`: prod deploy, `run_as`, prod ingest). Each has its own secret with the explicit scopes.
- A leaked dev secret can't touch prod data or deployments, and each one is rotated on its own.
  Each SP still does deploy and ingest within its environment (D9's one-credential-per-environment
  trade-off stands).
- `service_principal_id` is set per target, so the grants in `catalog.yml`, the dev job ACL and
  prod `run_as` follow automatically.

### D29: Long-lived dev branch (2026-12-19)
- Changes are PR'd into `dev`, then `dev` into `main`. PRs into either run the checks; only `main`
  deploys prod (a manual run from another branch only runs the checks).

### D30: HIGH PRIVILEGE: `access-management` scope for the prod deploy SP (2026-12-19)
> **High-privilege grant.** `bls-deploy-prod`'s secret includes `access-management`.
- **Why:** the bundle manages ACLs as code (workspace `admins` CAN_MANAGE on prod, `rq_analysts`
  view/run on the dashboard and Genie). Applying them calls the Permissions API, which requires
  this scope; the first CI prod deploy failed on it (the dev deploy passed only because it ran as
  the developer's own login).
- **What it allows:** calling the Permissions API with the SP's own rights, so it can change ACLs
  on objects it can manage (what it deployed), not workspace or account admin settings. A leaked
  prod secret could still re-share those prod objects, so treat it like an admin credential.
- **Limits:** only the prod deploy token requests it; `bls-deploy-dev`, CI validate and ingestion
  don't. Rotate the secret on a schedule.
- **Alternative (rejected):** remove the bundle's permission blocks and set the ACLs by hand in the
  one-time setup. Narrower SP, but ACLs leave code and can drift.
