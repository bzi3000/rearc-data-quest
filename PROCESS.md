# PROCESS

> Stub. Filled in from `planning/conversation-log.md` as the build progresses.

## Architecture
<!-- Bronze/Silver/Gold choices; why PySpark is primary and SQL the alternative; safe re-runs
     (manifest, HEAD diff, versioned immutable landing, full_rehash). -->

## Decision log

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
<!-- D0-D7 table, including: Silver split by grain (Q05, reversible by full refresh); SCD2 and
     when to revisit; SQL Alerts + notification destination; row_drop_threshold; gold_impl toggle;
     prod run_as service principal. -->

## Deployment
<!-- Bundle targets, CI/CD, run identities, approvals. -->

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
  ([docs/testing-removed-files.md](docs/testing-removed-files.md)).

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

## Free Edition limitations
- No notification destinations, so SQL Alerts email a workspace user directly (D22).
- Outbound internet from serverless is limited to an allow-list; BLS and DataUSA are not on it
  (verified 2026-12-17). Ingestion therefore runs on GitHub Actions (D8).
<!-- No account console; GitHub OIDC federation not possible; one warehouse; one active
     pipeline per type; limited outbound internet. -->

## Trade-offs and next steps
<!-- Schema drift, volume, cost, access control, monitoring. Strong recommendation: OIDC
     federation on a real account. Footnote: storage growth from versioned landing. -->

## AI usage
<!-- Planning in Claude Opus 5.5 (medium effort) with the brief in project context; what AI
     drafted, what was corrected, how it was validated. -->

## Retrospective
<!-- What was hardest to get right. -->
