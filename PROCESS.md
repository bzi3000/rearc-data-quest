# PROCESS

How this project was designed, built and deployed, and what we'd do differently. Every decision
(D0-D30) is in [docs/decisions.md](docs/decisions.md). This page only summarizes them.

## Answers

| Question | Result (Dec 2026 data) | Gold table |
|---|---|---|
| Q1: US population mean and standard deviation, 2013-2018 | Mean **322,069,808**, sample std dev **4,158,441** (population std dev shown too) | `q1_population_stats` |
| Q2: best year per `series_id`, with a readable label | 283 series, one row each. Ties go to the earlier year | `q2_best_year_by_series` |
| Q3: PRS30006032 Q01 by year, with population | 39 years (1988-2026). Population exists for 11 of them | `q3_prs30006032_q01_with_population` |

Each answer is built twice: PySpark is the primary implementation and Spark SQL is the alternative.
A parity test proves the two match, and the bundle variable `gold_impl` chooses which one feeds Gold.

### Screenshots (prod, `rearc_quest.gold`)

**Pipeline**

![Pipeline graph](docs/screenshots/pipeline.png)

<hr>

**Q1: population mean and standard deviation**

![Q1 query](docs/screenshots/q1-query.png)

<hr>

![Q1 on the dashboard](docs/screenshots/q1-dashboard.png)

<hr>

**Q2: best year per series**

![Q2 query](docs/screenshots/q2-query.png)

<hr>

![Q2 on the dashboard](docs/screenshots/q2-dashboard.png)

<hr>

**Q3: PRS30006032 Q01 with population**

![Q3 query](docs/screenshots/q3-query.png)

<hr>

![Q3 on the dashboard](docs/screenshots/q3-dashboard.png)

<hr>

**Dashboard and Genie**

![AI/BI dashboard](docs/screenshots/dashboard.png)

<hr>

![Genie space](docs/screenshots/genie.png)

## Architecture

```
BLS pr/ folder + DataUSA API
        │  GitHub Actions, daily (Free Edition serverless can't reach either site)
        ▼
landing.raw Volume ── versioned, immutable: bls/pr/<file>/ingested_at=<ts>/
landing.ingest_manifest ── one row per landed version: HEAD headers, SHA-256, status
        │  the job starts only if something new landed
        ▼
Spark Declarative Pipeline
  Bronze  every column as text, warn-only expectations
  Silver  cleaned and conformed: SCD2 from snapshots, quarterly vs annual split, quarantine tables
  Gold    thin star + the three answers as materialized views, plus data-quality views
        ▼
SQL Alerts (email) · AI/BI dashboard · Genie space · rq_analysts read Gold only
```

- **Incremental and safe to re-run.** Ingestion lists the BLS folder rather than hardcoding file
  names. It compares each file's HEAD headers with the manifest and downloads only what changed,
  falling back to a SHA-256 check. A file whose row count drops by more than 10% is landed but
  held, not promoted. A file that disappears from BLS gets a tombstone: the landed copies stay,
  Silver keeps the last good version, and an alert fires.
- **History.** Each BLS file is treated as a full snapshot, and Silver applies them with AUTO CDC
  FROM SNAPSHOT (SCD2). BLS revisions and removals are therefore kept rather than overwritten.
- **Data quality.** Bronze only warns. In Silver, a missing column fails the update, and bad keys
  or unparseable population rows go to quarantine tables instead of being dropped silently. Gold
  flags partial years and missing population (`is_complete_year`, `population_available`).
  Five SQL Alerts cover missing quarters, quarantined rows, removed series, removed or held files,
  and partial-year winners.
- **Deployment.** One Declarative Automation Bundle defines everything: schemas, the Volume,
  grants, the pipeline, the job, alerts, the dashboard and the Genie space.
  - `dev` is deployed by each developer from their own CLI.
  - `prod` is deployed only by GitHub Actions: tests, then validate, then an approved deploy from
    `main`. Work reaches `main` through a long-lived `dev` branch.
  - Each environment has its own service principal (`bls-deploy-dev`, `bls-deploy-prod`), using
    OAuth secrets with explicit scopes.

> **High privilege (D30).** `bls-deploy-prod`'s secret includes the `access-management` scope.
> The Permissions API needs it to apply the bundle's ACLs: admins can manage prod, and analysts
> can view the dashboard and Genie. The scope lets the SP change ACLs only on objects it manages,
> but a leaked prod secret could still re-share those objects, so treat it like an admin
> credential. Only the prod deploy requests this scope. The alternative is to set ACLs by hand,
> which keeps the scope narrower but lets the ACLs drift from code.

## Trade-offs

- **Ingestion outside Databricks (D8).** Serverless on Free Edition can't resolve BLS or DataUSA,
  so a GitHub runner lands the files through the Databricks SDK. On a paid workspace this would
  move back into the job as serverless tasks.
- **Credentials (D9, D28, D30).** There's one secret per environment, and each one handles both
  deploy and ingest in its environment. That's simpler to run than splitting deploy and ingest,
  but it's broader. We dropped `all-apis` by having the SDK and CLI request explicit scopes.
  GitHub OIDC federation would remove the secrets entirely, but it needs an account console,
  which Free Edition doesn't have.
- **SCD2 and versioned landing.** Full history costs storage, and the landing folder grows with
  every change. The files are small (under about 4 MB each), but a client would want a retention
  policy.
- **Silver split by grain (D3b).** Q05 annual averages go in their own table, so the quarterly
  sums aren't polluted by them. A full refresh can reverse this.
- **Alert, don't fail (D4d).** Gaps and removals publish Gold with flags plus an alert, rather
  than stopping the refresh. Structural problems still fail the update: a missing column, or a
  row count that collapses.

**Free Edition limitations:** no account console (so no OIDC and no notification destinations;
alerts email a workspace user instead), one 2X-Small warehouse, outbound internet limited to an
allow-list, and serverless only.

**Open items and client questions:** should unparseable population rows fail the update or only
alert (D20)? Should analysts get any Silver access, for example the quarantine tables (D25)? What
retention should landing versions have? Should the removed-file alert repeat daily or fire once?
What alert recipients should prod use (a team list rather than one person)?

## AI usage

The project was planned and built with Claude (Claude Opus 5.5, medium effort) in a Claude
project, with the challenge `README.md` added to the project context. The first prompt was:

> What folder are you saving this project to and let's have a discussion before we build anything. I want to establish a statement of work with deliverables and timelines in a word doc. I want you to create an architecture diagram also in a word doc. We are going to want to show our dialog and thought process, so I also want you to create a log of our conversation. We will put this into the PROCESS.md file the requirements ask for. Include everything including this first prompt and how we started the project in Claude Opus 5.5 Medium with the README.md found at https://github.com/rearc/data-quest/blob/main/README.md added to the project context. Now, pretty please, with sugar on top, let's walk through every architectural decisions. The way that I will understand it probably the easiest would be to go through this discussion as though we were reviewing a DABs project. Resources then targets. Then deeper into each resource.

**How we worked:** we discussed the design first and wrote no code until the architecture was
agreed. The review was run like a bundle review: resources, then targets, then each resource in
depth.

**Claude:**
- drafted the statement of work, the architecture document and the decision log
- wrote the code, tests and docs
- researched platform limits, including reading the Databricks SDK and CLI source to find how
  OAuth scopes are requested

**The developer:**
- made every decision
- ran every deploy and pipeline run
- verified results in the workspace
- pushed back where it mattered, for example on `all-apis` being treated too lightly, on
  partial-year winners, and on marking high-privilege scopes clearly

**Validation:**
- 29 local tests run on PySpark: ingestion with fake BLS listings, pipeline transforms, and the
  PySpark/SQL Gold parity test
- dev runs of each layer
- Q1 cross-checked by hand against the DataUSA values

## Retrospective

- **Hardest part: the platform, not the data.** Free Edition's egress allow-list moved ingestion
  out of Databricks. OAuth scopes took three rounds: the SDK requests `all-apis` by default, the
  CLI can't read scopes from an environment variable, and ACLs need `access-management`. Doing the
  feasibility spike first (Phase 1) paid off. A scope check belonged in that spike too.
- **Real data broke assumptions that tests didn't.** BLS header case varies between files. The
  DataUSA population value is a JSON float, which once silently nulled every Q1 row. That's why
  rows now go to quarantine instead of being dropped.
- **Worth it:** immutable landing plus a manifest made every fix safe to replay, and the parity
  test kept the SQL alternative honest.
- **Next time:** test OAuth scopes and every bundle resource type against the real workspace on
  day one. Write PROCESS.md as you go rather than at the end.
