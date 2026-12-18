from ingestion import run
from ingestion.workspace import Target


def test_parse_args_defaults():
    a = run.parse_args(["--catalog=c", "--warehouse-id=w", "--user-agent=x <a@b.c>"])
    assert (a.landing_schema, a.volume, a.job_name) == ("landing", "raw", "bls_population_refresh")
    assert a.row_drop_threshold == 0.10
    assert a.full_rehash is False


def test_target_paths():
    t = Target("rearc_quest_dev", "dev_bzi_landing", "raw", "w")
    assert t.volume_root == "/Volumes/rearc_quest_dev/dev_bzi_landing/raw"
    assert t.manifest_fqn == "rearc_quest_dev.dev_bzi_landing.ingest_manifest"
