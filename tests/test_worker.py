import os
import time

import pixeltable as pxt
import pytest

import worker
from conftest import OUT, SRC
from ingest import pipeline
from ingest.config import S3SourceConfig
from ingest.sources import S3Source

A = "alpha document with enough text to be extracted"
B = "bravo document with enough text to be extracted"
C = "charlie document with enough text to be extracted"


def test_s3_lifecycle(env, tmp_path):
    env.put("Legal/a.txt", A)
    env.put("b.txt", B)
    s = env.run()
    assert (s["new"], s["uploaded"]) == (2, 2)
    assert env.live() == [A, B]
    meta = next(m for b, m in env.objects().values() if b == A)
    assert meta["source"] == "s3-sync"
    assert meta["source-path"] == f"s3://{SRC}/docs/Legal/a.txt"
    assert meta["tags"] == "s3,legal"
    assert os.listdir(tmp_path / "work") == []

    # unchanged: no downloads at all
    env.s3_source.fetch = lambda *a: pytest.fail("downloaded an unchanged object")
    s = env.run()
    assert not any(s.values())
    del env.s3_source.fetch

    # changed: new version live, old tombstoned, one row
    env.put("b.txt", C)
    s = env.run()
    assert (s["new"], s["changed"], s["tombstoned"]) == (0, 1, 1)
    assert env.live() == [A, C]
    assert [r["prev_key"] for r in env.rows()] == [None, None]

    env.rm("b.txt")
    assert env.run()["tombstoned"] == 1
    assert env.live() == [A]
    assert len(env.rows()) == 1


def test_sources_do_not_touch_each_other_and_share_identical_files(env):
    env.put("a.txt", A)
    env.put("only-s3.txt", B)
    (env.inbox / "a.txt").write_text(A)
    (env.inbox / "only-drive.txt").write_text(C)
    env.run(env.drive)
    env.run()
    env.run(env.drive)
    assert env.live() == [A, B, C]
    assert len(env.rows()) == 4

    env.rm("a.txt")
    env.run()
    assert env.live() == [A, B, C]      # Drive still has it
    (env.inbox / "a.txt").unlink()
    env.run(env.drive)
    assert env.live() == [B, C]


def test_listing_error_deletes_nothing(env):
    env.put("a.txt", A)
    env.run()
    env.s3.delete_object(Bucket=SRC, Key="docs/a.txt")
    env.s3.delete_bucket(Bucket=SRC)
    with pytest.raises(Exception):
        env.run()
    assert env.live() == [A]


@pytest.mark.parametrize("kind", ["s3", "drive"])
def test_empty_listing_is_refused_unless_allowed(env, kind):
    if kind == "s3":
        source = env.s3_source
        env.put("a.txt", A)
        env.run(source)
        env.rm("a.txt")
    else:
        source = env.drive
        (env.inbox / "a.txt").write_text(A)
        env.run(source)
        (env.inbox / "a.txt").unlink()
        env.inbox.rmdir()
    env.run(source)
    assert env.live() == [A] and len(env.rows()) == 1
    env.run(source, allow_mass_delete=True)
    assert env.live() == [] and env.rows() == []


def test_mass_delete_threshold(env, monkeypatch):
    monkeypatch.setattr(worker, "MASS_DELETE_COUNT", 2)
    for i in range(6):
        env.put(f"{i}.txt", f"{A} {i}")
    env.run()
    for i in range(3):
        env.rm(f"{i}.txt")
    env.run()
    assert len(env.live()) == 6
    env.put("0.txt", f"{A} 0"); env.put("1.txt", f"{A} 1")   # only one missing now
    env.run()
    assert len(env.live()) == 5


def test_archived_object_is_held_not_deleted(env):
    env.put("a.txt", A)
    env.put("b.txt", B)
    env.run()
    env.s3.put_object(Bucket=SRC, Key="docs/b.txt", Body=B.encode(), StorageClass="GLACIER")
    env.run()
    assert env.live() == [A, B]


def test_crash_between_insert_and_old_row_delete_resumes(env, monkeypatch):
    env.put("a.txt", A)
    env.run()
    env.put("a.txt", B)
    with monkeypatch.context() as m:
        def boom(*a):
            raise RuntimeError("crash")
        m.setattr(worker._SourceRun, "_delete_version", boom)
        with pytest.raises(RuntimeError):
            env.run()
    assert len(env.rows()) == 2
    env.run()
    assert env.live() == [B]
    assert len(env.rows()) == 1


def test_crash_then_changed_again_retires_every_old_key(env, monkeypatch):
    env.put("a.txt", A)
    env.run()
    env.put("a.txt", B)
    with monkeypatch.context() as m:
        def boom(*a):
            raise RuntimeError("crash")
        m.setattr(worker._SourceRun, "_retire_previous", boom)  # after B is uploaded
        with pytest.raises(RuntimeError):
            env.run()
    assert env.live() == [A, B]
    env.put("a.txt", C)
    env.run()
    assert env.live() == [C]
    assert len(env.rows()) == 1


def test_changed_back_to_identical_content_stays_live(env):
    f = env.inbox / "a.txt"
    f.write_text(A)
    env.run(env.drive)
    os.utime(f, (1, 1))
    s = env.run(env.drive)
    assert (s["changed"], s["tombstoned"]) == (1, 0)
    assert env.live() == [A]


def test_dry_run_leaves_changes_pending(env):
    env.put("a.txt", A)
    env.put("b.txt", B)
    env.put("keep.txt", f"{A} keep")
    env.run()
    before = env.rows(), env.objects()
    env.put("a.txt", C)
    env.rm("b.txt")
    s = env.run(dry_run=True)
    assert s["changed"] == 1
    assert (env.rows(), env.objects()) == before
    env.run()
    assert env.live() == sorted([f"{A} keep", C])


def test_one_bad_file_does_not_block_its_batch(env):
    for n, text in (("a.txt", A), ("bad.txt", B), ("c.txt", C)):
        env.put(n, text)
    real = env.s3_source.fetch
    def fetch(rel, state, d):
        if rel == "bad.txt":
            raise OSError("nope")
        return real(rel, state, d)
    env.s3_source.fetch = fetch
    assert env.run()["fetch_failed"] == 1
    assert env.live() == [A, C]
    env.s3_source.fetch = real
    env.run()
    assert env.live() == [A, B, C]


def test_batch_insert_failure_falls_back_to_single_files(env, monkeypatch):
    env.put("a.txt", A)
    env.put("bad.txt", B)
    env.put("c.txt", C)
    # NUL in a computed value is a genuine Postgres rejection of the batch.
    real = pipeline._extract
    monkeypatch.setattr(pipeline, "_extract",
                        lambda p: "x\x00" if B in open(p).read() else real(p))
    env.run()
    assert env.live() == [A, C]


def test_nul_bytes_in_content_are_stripped(env):
    env.put("a.txt", A + "\x00")
    env.run()
    assert env.live() == [A]


def test_object_changed_after_listing_waits_for_next_run(env):
    env.put("a.txt", A)
    listing = env.s3_source.scan()
    env.put("a.txt", B)
    real, env.s3_source.scan = env.s3_source.scan, lambda: listing
    assert env.run()["fetch_failed"] == 1
    assert env.rows() == []
    env.s3_source.scan = real
    env.run()
    assert env.live() == [B]


def test_deadline_defers_and_resumes(env, monkeypatch):
    monkeypatch.setattr(worker, "BATCH_FILES", 1)
    for i in range(3):
        env.put(f"{i}.txt", f"{A} {i}")
    assert env.run(deadline=time.monotonic() - 1)["deferred"] == 3
    assert env.live() == []
    assert env.run()["uploaded"] == 3


def test_hostile_key_stays_in_workdir(env, tmp_path):
    key = "../../../escape.txt"
    state = type("S", (), {"version": ""})
    env.put(key, A)
    etag = env.s3.head_object(Bucket=SRC, Key=f"docs/{key}")["ETag"]
    state.version = f"etag:{etag}"
    path = env.s3_source.fetch(key, state, tmp_path / "work")
    assert path.resolve().parent == (tmp_path / "work").resolve()


def test_scan_filters(env):
    src = S3Source(env.tenant, S3SourceConfig(
        name="f", bucket=SRC, prefix="docs/", exclude=("logs/**", "**/draft.txt"),
        max_file_bytes=100), client=env.s3)
    for k in ("ok.txt", "x/ok2.md", "logs/a/b.txt", "draft.txt", "x/draft.txt",
              "movie.mp4", ".hidden.txt", "folder/"):
        env.put(k, A)
    env.put("big.txt", "x" * 101)
    env.s3.put_object(Bucket=SRC, Key="docs-old/z.txt", Body=b"outside prefix")
    out = src.scan()
    assert set(out.files) == {"ok.txt", "x/ok2.md"}
    assert out.skipped == {"excluded": 3, "type not enabled": 1, "over size cap": 1}
    assert out.inventory[".mp4"][0] == 1


def test_widening_include_is_additive(env):
    env.put("a/1.txt", A)
    env.put("b/2.txt", B)
    def source(*include):
        return S3Source(env.tenant, S3SourceConfig(
            name="main", bucket=SRC, prefix="docs/", include=include), client=env.s3)
    env.run(source("a/**"))
    assert env.live() == [A]
    s = env.run(source("a/**", "b/**"))
    assert (s["new"], s["changed"], s["tombstoned"]) == (1, 0, 0)
    assert env.live() == [A, B]


def test_old_schema_upgrades_without_recompute(env):
    """A table written by v1 keeps its rows, and they count as unchanged."""
    pxt.drop_table(pipeline.TABLE, force=True)
    f = env.inbox / "a.txt"
    f.write_text(A)
    old = pxt.create_table(pipeline.TABLE, {
        "tenant": pxt.String, "rel_path": pxt.String, "abs_path": pxt.String,
        "mtime": pxt.Float, "title": pxt.String, "uploaded_key": pxt.String | None})
    old.add_computed_column(raw_text=pipeline.extract_text_udf(old.abs_path))
    old.add_computed_column(enriched=pipeline.enrich_udf(old.title, old.raw_text))
    mtime = f.stat().st_mtime
    old.insert([{"tenant": "acme", "rel_path": "a.txt", "abs_path": str(f),
                 "mtime": mtime, "title": "a", "uploaded_key": None}])
    f.write_text(B)                  # would show up if anything recomputed
    os.utime(f, (mtime, mtime))

    env.table = pipeline.get_table()
    assert env.table.select(env.table.enriched).collect()[0]["enriched"] == A
    s = env.run(env.drive)
    assert (s["new"], s["changed"], s["uploaded"]) == (0, 0, 1)
    assert env.live() == [A]
    os.utime(f, (5, 5))              # a real change replaces the legacy row
    assert env.run(env.drive)["changed"] == 1
    assert env.live() == [B]
    assert len(env.rows()) == 1
