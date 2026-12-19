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
- One secret, used by both `deploy.yml` and `ingest.yml`, scoped to: workspace, jobs, pipelines,
  unity-catalog, sql, alerts, dashboards, genie, bundle-deployments, files.
- **Amended, security-significant:** the secret must also include `all-apis`, because the
  Databricks SDK and CLI request that scope by default for OAuth M2M (the first ingest run failed
  with `Scopes 'all-apis' are not assigned to the client`). `all-apis` lets the credential call
  every workspace API the service principal is authorized for, so the scope list no longer limits
  anything. The only real boundary is the SP's own permissions (UC grants, warehouse and job ACLs),
  and a leaked secret carries all of them. Mitigations in place: the secret lives only in GitHub
  environment secrets, and the SP is granted only what this project needs. **Open item:**
  check whether the SDK/CLI can request explicit scopes so `all-apis` can be dropped. Rotate the
  secret on a schedule. On a paid account, replace the secret entirely with GitHub OIDC federation.
- **Trade-off:** two least-privilege secrets (deploy vs. ingest) were considered. Most clients
  prefer one set of credentials to manage and rotate, so we chose one. The cost is that the daily
  ingest workflow carries deploy rights. A client with stricter controls can clone the secret
  into two with narrower scopes without code changes (only GitHub secrets change).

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

### D17-D18: Population handling (pending review)
- **D17:** proposal: a null population fails the update instead of dropping the row. A float-cast
  bug once emptied `silver.population_by_year` while the pipeline stayed green.
- **D18:** Q3 population nulls are expected (DataUSA ACS 1-year starts in 2013, has no 2020 release,
  and 2025+ isn't published yet). Document this and/or add a `population_available` flag.

## Free Edition limitations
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
