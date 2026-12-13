"""One-off folder runs: the parts that don't need rclone or Drive."""

import io

import pytest

from ingest.config import Tenant
from ingest.oneoff import Dest, OneoffError, OneoffSource, S3Settings, check_collision, safe_dir_name
from ingest.progress import Progress
from tests.conftest import OUT


def test_dest_parse():
    assert Dest.parse("s3://b") == Dest("b", "")
    assert Dest.parse("s3://b/a/c/") == Dest("b", "a/c")
    assert Dest.parse("s3://b/a").prefix_for("Q4 Reports") == "a/Q4 Reports/"
    assert Dest.parse("s3://b").prefix_for("X") == "X/"
    with pytest.raises(OneoffError):
        Dest.parse("b/a")


def test_safe_dir_name():
    assert safe_dir_name("Q4 / Reports") == "Q4 - Reports"
    assert safe_dir_name("  Peyton Healey Files ") == "Peyton Healey Files"
    with pytest.raises(OneoffError):
        safe_dir_name("//")


def test_s3_credentials_must_be_a_pair(monkeypatch):
    monkeypatch.setenv("SPACES_KEY", "sk")
    monkeypatch.setenv("SPACES_SECRET", "ss")
    monkeypatch.setenv("ONEOFF_S3_KEY", "ok")
    monkeypatch.delenv("ONEOFF_S3_SECRET", raising=False)
    with pytest.raises(OneoffError, match="ONEOFF_S3_KEY"):
        S3Settings.from_env(None)
    monkeypatch.setenv("ONEOFF_S3_SECRET", "os")
    assert (S3Settings.from_env(None).key, S3Settings.from_env(None).secret) == ("ok", "os")
    monkeypatch.delenv("ONEOFF_S3_KEY")
    monkeypatch.delenv("ONEOFF_S3_SECRET")
    assert S3Settings.from_env(None).key == "sk"


def test_collision_with_other_folder_is_refused(env):
    env.s3.put_object(Bucket=OUT, Key="x/Name/.oneoff.json",
                      Body=b'{"drive_folder_id": "AAAAAAAAAAAA"}')
    assert check_collision(env.s3, OUT, "x/Name/", "AAAAAAAAAAAA", False)
    with pytest.raises(OneoffError, match="already holds"):
        check_collision(env.s3, OUT, "x/Name/", "BBBBBBBBBBBB", False)
    env.s3.put_object(Bucket=OUT, Key="x/Other/file.txt", Body=b"x")
    with pytest.raises(OneoffError, match="wasn't made by a one-off"):
        check_collision(env.s3, OUT, "x/Other/", "AAAAAAAAAAAA", False)
    assert check_collision(env.s3, OUT, "x/New/", "AAAAAAAAAAAA", False) is None


def _oneoff(env, tmp_path, **kw):
    staging = tmp_path / "staging"
    tenant = Tenant("oneoff-AAAAAAAAAAAA", "out/Name/", None, inbox_dir=staging)
    progress = Progress(tmp_path / "progress.json", stream=io.StringIO())
    env.tenant = tenant
    return staging, lambda: env.run(OneoffSource(tenant), progress=progress, **kw)


def test_oneoff_run_keep_and_mirror(env, tmp_path):
    staging, run = _oneoff(env, tmp_path, keep_missing=True)
    staging.mkdir()
    (staging / "a.md").write_text("Alpha document with enough text to extract.")
    (staging / "b.md").write_text("Bravo document with enough text to extract.")
    stats = run()
    assert stats["new"] == 2 and stats["uploaded"] == 2
    keys = sorted(env.objects())
    assert all(k.startswith("out/Name/docs/") for k in keys)
    assert {m["source"] for _, m in env.objects().values()} == {"oneoff"}
    assert (tmp_path / "progress.json").exists()

    (staging / "b.md").unlink()
    assert run()["tombstoned"] == 0          # keep: nothing removed
    assert len(env.live()) == 2

    staging2, run_mirror = _oneoff(env, tmp_path, keep_missing=False)
    assert run_mirror()["tombstoned"] == 1   # mirror: b.md tombstoned
    assert len(env.live()) == 1


def test_deleted_docs_are_restored_from_cache(env, tmp_path):
    from ingest.oneoff import reconcile_docs
    staging, run = _oneoff(env, tmp_path, keep_missing=True)
    staging.mkdir()
    (staging / "a.md").write_text("Alpha document with enough text to extract.")
    run()
    for key in list(env.objects()):
        env.s3.delete_object(Bucket=OUT, Key=key)
    assert reconcile_docs(env.table, env.tenant, env.s3, OUT, dry_run=False) == 1
    assert run()["new"] == 0                 # nothing re-extracted
    assert len(env.live()) == 1              # but the doc is back
    assert reconcile_docs(env.table, env.tenant, env.s3, OUT, dry_run=False) == 0
