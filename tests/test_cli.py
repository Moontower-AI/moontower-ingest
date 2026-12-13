import json
import sys

import pytest

import worker
from conftest import OUT, SRC
from ingest.config import ConfigError, Tenant, load_s3_sources
from ingest.sources import S3Source
from ingest.uploader import SpacesUploader

TEXT = "a document with enough text to be extracted"
TENANTS = {"acme": Tenant("acme", "acme/", None)}


def write(tmp_path, monkeypatch, sources):
    p = tmp_path / "sources.json"
    p.write_text(sources if isinstance(sources, str) else json.dumps(sources))
    monkeypatch.setenv("SOURCES_FILE", str(p))


def test_no_file_means_drive_only(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert load_s3_sources(TENANTS) == {}


def test_prefix_is_normalised(tmp_path, monkeypatch):
    write(tmp_path, monkeypatch, {"acme": [
        {"name": "m", "type": "s3", "bucket": "b", "prefix": "shared"}]})
    cfg = load_s3_sources(TENANTS)["acme"][0]
    assert (cfg.prefix, cfg.id) == ("shared/", "s3:m")


def test_spaces_endpoint_comes_from_region(tmp_path, monkeypatch):
    write(tmp_path, monkeypatch, {"acme": [
        {"name": "m", "type": "spaces", "bucket": "b", "region": "sfo3"}]})
    cfg = load_s3_sources(TENANTS)["acme"][0]
    client = S3Source(TENANTS["acme"], cfg).s3
    assert client.meta.endpoint_url == "https://sfo3.digitaloceanspaces.com"


OK = {"name": "m", "type": "s3", "bucket": "b"}


@pytest.mark.parametrize("bad", [
    "{not json",
    {"nobody": [OK]},
    {"acme": [OK, OK]},
    {"acme": [{**OK, "bucket": OUT}]},
    {"acme": [{**OK, "excludes": ["x"]}]},
    {"acme": [{**OK, "exclude": "logs/**"}]},
    {"acme": [{**OK, "types": ["movies"]}]},
    {"acme": [{**OK, "max_file_mb": 0}]},
    {"acme": [{"name": "m", "type": "s3"}]},
    {"acme": [{**OK, "type": "spaces"}]},
    {"acme": [{**OK, "type": "spaces", "region": "nyc3", "endpoint_url": "https://x"}]},
])
def test_bad_config_is_rejected(tmp_path, monkeypatch, bad):
    monkeypatch.setenv("SPACES_BUCKET", OUT)
    write(tmp_path, monkeypatch, bad)
    with pytest.raises(ConfigError):
        load_s3_sources(TENANTS)


@pytest.fixture
def cli(env, tmp_path, monkeypatch):
    (tmp_path / "tenants.json").write_text(json.dumps(
        {"client": {"slug": "acme", "spaces_prefix": "acme/", "kb_id": "kb"}}))
    monkeypatch.setenv("TENANTS_FILE", str(tmp_path / "tenants.json"))
    write(tmp_path, monkeypatch, {"acme": [
        {"name": "main", "type": "s3", "bucket": SRC, "prefix": "docs"}]})

    def uploader(dry_run=False):
        up = SpacesUploader(OUT, "nyc3", "k", "s", dry_run=dry_run)
        up.s3 = env.s3
        return up
    monkeypatch.setattr(worker.SpacesUploader, "from_env", uploader)
    triggers = []
    monkeypatch.setattr(worker, "trigger_indexing", triggers.append)

    def call(*argv):
        monkeypatch.setattr(sys, "argv", ["worker.py", *argv])
        return worker.main()
    call.triggers = triggers
    return call


def test_plan_changes_nothing_then_run_ingests_both(env, cli, capsys):
    env.put("a.txt", TEXT)
    env.put("clip.mp4", "x")
    (env.inbox / "d.txt").write_text(TEXT + " drive")
    assert cli("plan") == 0
    out = capsys.readouterr().out
    assert "acme / s3:main" in out and ".mp4" in out and "new=1 changed=0" in out
    assert env.rows() == [] and env.objects() == {} and cli.triggers == []

    assert cli("run") == 0
    assert len(env.live()) == 2
    assert cli.triggers == ["kb"]       # once per tenant, not per source
    assert cli("run") == 0
    assert cli.triggers == ["kb"]       # nothing changed

    capsys.readouterr()
    cli("status")
    out = capsys.readouterr().out
    assert "acme/drive" in out and "acme/s3:main" in out


def test_broken_sources_file_does_not_stop_drive(env, cli, tmp_path, monkeypatch):
    write(tmp_path, monkeypatch, "{oops")
    (env.inbox / "d.txt").write_text(TEXT)
    assert cli("run") == 1
    assert env.live() == [TEXT]


def test_missing_aws_profile_does_not_stop_drive(env, cli, tmp_path, monkeypatch):
    write(tmp_path, monkeypatch, {"acme": [{**OK, "profile": "does-not-exist"}]})
    (env.inbox / "d.txt").write_text(TEXT)
    cli("run")
    assert env.live() == [TEXT]
