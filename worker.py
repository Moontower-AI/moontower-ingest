#!/usr/bin/env python3
"""
Moontower ingestion worker — arch doc §2.3, build-order step 4.

    rclone (systemd timer) syncs Drive -> INBOX_ROOT/<tenant-slug>/...
    this worker (systemd timer) then, per tenant:
      1. scans the inbox for new/changed/deleted supported files
      2. inserts rows into Pixeltable -> extraction + blurbs run as
         computed columns (incremental: only new/changed rows compute)
      3. uploads enriched docs to the tenant's Spaces prefix
         (Hub-compatible keys + metadata, source=drive-sync)
      4. tombstones docs whose source file disappeared from Drive
      5. triggers a KB indexing job (best-effort; else daily auto-index)

Usage:
    python worker.py run [--tenant SLUG] [--dry-run]
    python worker.py status
    python worker.py oneoff --drive-folder ID --dest s3://bucket[/path] [...]
    python worker.py oneoff-status ID

`oneoff` ingests one Drive folder into <dest>/<folder name>/{source,docs}/
outside the tenant setup; see ingest/oneoff.py and the README.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from ingest.config import MAX_FILE_BYTES, SUPPORTED_SUFFIXES, Tenant, load_tenants
from ingest.extract import title_from_path
from ingest.kb_index import trigger_indexing
from ingest.uploader import SpacesUploader

def load_dotenv(path: str | None = None) -> None:
    """Load KEY=VALUE lines from .env (or $ENV_FILE) for manual runs.
    systemd passes the same file as EnvironmentFile; values already in the
    environment win, so this never overrides it. Same rules as systemd:
    whole-line # comments, optional quotes, no inline comments."""
    path = path or os.environ.get("ENV_FILE") or os.path.join(
        os.path.dirname(os.path.abspath(__file__)), ".env")
    try:
        lines = open(path).read().splitlines()
    except OSError:
        return
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):]
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        os.environ.setdefault(key, value)


load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("ingest.worker")


def scan_inbox(tenant: Tenant) -> dict[str, float]:
    """rel_path -> mtime for every supported file in the tenant inbox."""
    if not tenant.inbox.is_dir():
        log.info("[%s] no inbox at %s (rclone not synced yet?)", tenant.slug, tenant.inbox)
        return {}
    found: dict[str, float] = {}
    for p in tenant.inbox.rglob("*"):
        if not p.is_file() or p.name.startswith("."):
            continue
        if p.suffix.lower() not in SUPPORTED_SUFFIXES:
            continue
        if p.stat().st_size > MAX_FILE_BYTES:
            log.warning("[%s] over size cap, skipping: %s", tenant.slug, p.name)
            continue
        found[str(p.relative_to(tenant.inbox))] = p.stat().st_mtime
    return found


def run_tenant(table, uploader: SpacesUploader, tenant: Tenant, *,
               delete_missing: bool = True, progress=None) -> dict:
    """One incremental pass over a tenant inbox.

    delete_missing=False keeps docs whose source file is gone (one-off
    runs with --on-delete keep). progress, if given, is an
    ingest.progress.Progress: files are then inserted one at a time so it
    can report per-file, which costs nothing extra (each row computes
    alone either way)."""
    stats = {"new": 0, "changed": 0, "uploaded": 0, "unchanged": 0,
             "tombstoned": 0, "skipped": 0}
    on_disk = scan_inbox(tenant)

    rows = table.where(table.tenant == tenant.slug).select(
        table.rel_path, table.mtime, table.uploaded_key
    ).collect()
    known = {r["rel_path"]: r for r in rows}

    # -- deletions: file gone from Drive -> tombstone in Spaces ------------
    for rel_path, row in known.items():
        if rel_path not in on_disk and delete_missing:
            if row["uploaded_key"]:
                uploader.tombstone(row["uploaded_key"])
                stats["tombstoned"] += 1
            table.where(
                (table.tenant == tenant.slug) & (table.rel_path == rel_path)
            ).delete()
            log.info("[%s] removed from source: %s", tenant.slug, rel_path)

    # -- new / changed files ------------------------------------------------
    to_insert = []
    old_keys: dict[str, str] = {}   # rel_path -> previously uploaded key
    for rel_path, mtime in sorted(on_disk.items()):
        row = known.get(rel_path)
        if row is not None and abs(row["mtime"] - mtime) < 1e-6:
            continue  # unchanged — Pixeltable already holds the result
        if row is not None:
            if row["uploaded_key"]:
                old_keys[rel_path] = row["uploaded_key"]
            table.where(
                (table.tenant == tenant.slug) & (table.rel_path == rel_path)
            ).delete()
            stats["changed"] += 1
        else:
            stats["new"] += 1
        to_insert.append({
            "tenant": tenant.slug,
            "rel_path": rel_path,
            "abs_path": str(tenant.inbox / rel_path),
            "mtime": mtime,
            "title": title_from_path(rel_path),
            "uploaded_key": None,
        })

    if to_insert:
        log.info("[%s] processing %d new/changed file(s) "
                 "(extraction + blurbs run now — this is the slow part)",
                 tenant.slug, len(to_insert))
        if progress is None:
            table.insert(to_insert)   # computed columns run here
        else:
            progress.ingest_start(len(to_insert), cached=len(on_disk) - len(to_insert))
            for i, row in enumerate(to_insert):
                progress.ingest_file(i, row["rel_path"])
                table.insert([row])
            progress.ingest_done()

    # -- upload anything enriched but not yet uploaded ----------------------
    pending = table.where(
        (table.tenant == tenant.slug) & (table.uploaded_key == None)  # noqa: E711
    ).select(table.rel_path, table.title, table.enriched).collect()

    if progress is not None:
        progress.upload_start(len(pending))
    for i, r in enumerate(pending):
        if progress is not None:
            progress.upload_doc(i, r["rel_path"])
        if r["enriched"] is None:
            stats["skipped"] += 1   # unsupported/empty/failed extraction
            if progress is not None:
                progress.note_skipped(r["rel_path"])
            continue
        tags = _tags_for(r["rel_path"])
        key = uploader.upload(
            tenant,
            title=r["title"],
            body=r["enriched"],
            rel_path=r["rel_path"],
            tags=tags,
        )
        # Changed content -> new hash-based key; tombstone the superseded
        # object or stale duplicates accumulate in search. (Same-key case
        # — mtime-only touch or re-enrichment producing identical bytes —
        # must NOT tombstone, or we'd kill the doc we just deduped onto.)
        old = old_keys.get(r["rel_path"])
        if old and old != key:
            uploader.tombstone(old)
        if not uploader.dry_run:   # dry-run must not mark rows uploaded
            table.where(
                (table.tenant == tenant.slug) & (table.rel_path == r["rel_path"])
            ).update({"uploaded_key": key})
        if uploader.last_unchanged:
            stats["unchanged"] += 1
        else:
            stats["uploaded"] += 1

    if progress is not None:
        progress.upload_done()
    if stats["uploaded"] or stats["tombstoned"]:
        if not uploader.dry_run:
            trigger_indexing(tenant.kb_id)

    log.info("[%s] done: %s", tenant.slug, stats)
    return stats


def _tags_for(rel_path: str) -> list[str]:
    """Tag with the top-level Drive folder (free, useful filter) + 'drive'."""
    tags = ["drive"]
    parts = rel_path.replace("\\", "/").split("/")
    if len(parts) > 1 and parts[0]:
        tags.append(parts[0].lower().replace(" ", "-")[:40])
    return tags


def cmd_run(args) -> int:
    # Import here so `worker.py status` stays fast and dependency-light.
    from ingest.pipeline import get_table

    tenants = load_tenants()
    if args.tenant:
        if args.tenant not in tenants:
            log.error("unknown tenant %r (have: %s)", args.tenant, ", ".join(tenants))
            return 2
        tenants = {args.tenant: tenants[args.tenant]}

    table = get_table()
    uploader = SpacesUploader.from_env(dry_run=args.dry_run)
    t0 = time.time()
    for tenant in tenants.values():
        try:
            run_tenant(table, uploader, tenant)
        except Exception:
            log.exception("[%s] tenant run failed — continuing with others",
                          tenant.slug)
    log.info("all tenants done in %.1fs", time.time() - t0)
    return 0


def cmd_status(args) -> int:
    from ingest.pipeline import get_table

    table = get_table()
    rows = table.select(
        table.tenant, table.rel_path, table.uploaded_key, table.enriched
    ).collect()
    by_tenant: dict[str, dict] = {}
    for r in rows:
        s = by_tenant.setdefault(r["tenant"], {"tracked": 0, "uploaded": 0, "failed": 0})
        s["tracked"] += 1
        if r["uploaded_key"]:
            s["uploaded"] += 1
        elif r["enriched"] is None:
            s["failed"] += 1
    if not by_tenant:
        print("no documents tracked yet")
    for slug, s in sorted(by_tenant.items()):
        print(f"{slug:20s} tracked={s['tracked']:4d} uploaded={s['uploaded']:4d} "
              f"no-text/failed={s['failed']:4d}")
    return 0


def cmd_oneoff(args) -> int:
    from ingest.oneoff import OneoffError, run

    try:
        return run(args, run_tenant)
    except OneoffError as e:
        log.error("%s", e)
        return 2


def cmd_oneoff_status(args) -> int:
    from ingest.oneoff import staging_dir
    from ingest.progress import print_status

    return print_status(staging_dir(args.drive_folder) / "progress.json")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="scan inboxes, extract, enrich, upload")
    p_run.add_argument("--tenant", help="only this tenant slug")
    p_run.add_argument("--dry-run", action="store_true",
                       help="everything except Spaces writes + KB trigger")
    p_run.set_defaults(fn=cmd_run)
    p_status = sub.add_parser("status", help="per-tenant pipeline counters")
    p_status.set_defaults(fn=cmd_status)

    p_one = sub.add_parser(
        "oneoff", help="ingest one Drive folder into s3://bucket/path/<folder name>/")
    p_one.add_argument("--drive-folder", required=True,
                       help="Drive folder id (the part after /folders/ in the URL)")
    p_one.add_argument("--dest", required=True,
                       help="s3://bucket or s3://bucket/path/prefix")
    p_one.add_argument("--source-files", choices=["ingested", "all"], default="ingested",
                       help="what goes to source/: only the types we ingest, under the "
                            "size cap (default), or every file in the folder")
    p_one.add_argument("--on-delete", choices=["keep", "mirror"], default="keep",
                       help="files deleted from Drive since the last run: keep them "
                            "(default) or remove from source/ and tombstone in docs/")
    p_one.add_argument("--kb-id", default=None,
                       help="trigger indexing on this DO KB after upload so the docs show "
                            "up in Hub search (default: not indexed)")
    p_one.add_argument("--remote", default=None,
                       help="rclone Drive remote that can see the folder "
                            "(default: $ONEOFF_DRIVE_REMOTE)")
    p_one.add_argument("--name", default=None,
                       help="output directory name (default: the Drive folder's name)")
    p_one.add_argument("--endpoint", default=None,
                       help="S3 endpoint URL (default: $S3_ENDPOINT_URL, else DO Spaces "
                            "in $SPACES_REGION)")
    p_one.add_argument("--force", action="store_true",
                       help="write even if the directory belongs to another folder")
    p_one.add_argument("--dry-run", action="store_true",
                       help="pull and process locally, but write nothing to S3")
    p_one.add_argument("--clean", action="store_true",
                       help="delete the local staging copy afterwards (next run "
                            "re-downloads everything)")
    p_one.add_argument("--quiet", action="store_true",
                       help="only stage headers and the final summary")
    p_one.set_defaults(fn=cmd_oneoff)

    p_ost = sub.add_parser("oneoff-status",
                           help="show progress of a one-off run (from another shell)")
    p_ost.add_argument("drive_folder", help="the Drive folder id of the run")
    p_ost.set_defaults(fn=cmd_oneoff_status)
    args = ap.parse_args()
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
