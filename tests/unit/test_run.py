from ingestion import run
from ingestion.workspace import Target


def test_parse_args_defaults(monkeypatch):
    monkeypatch.delenv("RQ_SKIP_TRIGGER", raising=False)
    a = run.parse_args(["--catalog=c", "--warehouse-id=w", "--user-agent=x <a@b.c>"])
    assert (a.landing_schema, a.volume, a.job_name) == ("landing", "raw", "bls_population_refresh")
    assert a.row_drop_threshold == 0.10
    assert a.full_rehash is False and a.skip_trigger is False


def test_skip_trigger_from_env_and_flag(monkeypatch):
    monkeypatch.setenv("RQ_SKIP_TRIGGER", "true")
    assert run.parse_args(["--catalog=c", "--warehouse-id=w", "--user-agent=x <a@b.c>"]).skip_trigger
    monkeypatch.setenv("RQ_SKIP_TRIGGER", "")
    assert run.parse_args(["--catalog=c", "--warehouse-id=w", "--user-agent=x <a@b.c>", "--skip-trigger"]).skip_trigger


def test_target_paths():
    t = Target("rearc_quest_dev", "dev_bzi_landing", "raw", "w")
    assert t.volume_root == "/Volumes/rearc_quest_dev/dev_bzi_landing/raw"
    assert t.manifest_fqn == "`rearc_quest_dev`.`dev_bzi_landing`.ingest_manifest"


def test_simulate_removed_parses_and_is_dev_only(monkeypatch):
    import pytest
    monkeypatch.delenv("RQ_SIMULATE_REMOVED", raising=False)
    base = ["--warehouse-id=w", "--user-agent=x <a@b.c>"]
    assert run.parse_args(["--catalog=c_dev", *base]).simulate_removed == frozenset()
    monkeypatch.setenv("RQ_SIMULATE_REMOVED", " pr.footnote, pr.class ,")
    assert run.parse_args(["--catalog=rearc_quest_dev", *base]).simulate_removed == {"pr.footnote", "pr.class"}
    with pytest.raises(SystemExit):
        run.parse_args(["--catalog=rearc_quest", *base])


def test_oauth_scopes_explicit_never_all_apis(monkeypatch):
    """D9: the ingest client asks for explicit scopes, so the SDK never falls back to all-apis."""
    import databricks.sdk

    from ingestion import workspace
    monkeypatch.delenv("RQ_OAUTH_SCOPES", raising=False)
    assert workspace.scopes() == ["files", "jobs", "sql"]
    monkeypatch.setenv("RQ_OAUTH_SCOPES", "sql, files jobs unity-catalog")
    assert workspace.scopes() == ["files", "jobs", "sql", "unity-catalog"]

    seen = {}
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda **kw: seen.update(kw))
    workspace.client()
    assert seen["scopes"] == ["files", "jobs", "sql", "unity-catalog"] and "all-apis" not in seen["scopes"]

