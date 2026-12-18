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
- **Trade-off:** two least-privilege secrets (deploy vs. ingest) were considered. Most clients
  prefer one set of credentials to manage and rotate, so we chose one. The cost is that the daily
  ingest workflow carries deploy rights. A client with stricter controls can clone the secret
  into two with narrower scopes without code changes (only GitHub secrets change).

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
