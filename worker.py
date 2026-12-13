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
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from dataclasses import dataclass, field

from ingest.config import (MAX_FILE_BYTES, MAX_MBOX_BYTES, SUPPORTED_SUFFIXES, Tenant,
                           load_tenants)
from ingest.extract import title_from_path
from ingest import mbox
from ingest.kb_index import trigger_indexing
from ingest.uploader import SpacesUploader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("ingest.worker")


@dataclass(frozen=True)
class SourceFile:
    abs_path: str
    mtime: float
    title: str
    tags: list[str] = field(default_factory=list)
    doc_type: str = "document"


def scan_inbox(tenant: Tenant) -> dict[str, SourceFile]:
    """rel_path -> SourceFile for every supported file in the tenant inbox.

    An .mbox (Gmail Takeout backup) is exploded into one document per
    thread; each gets a virtual rel_path "<mbox rel path>/<thread>.md"
    pointing at the rendered file in MBOX_CACHE_ROOT."""
    if not tenant.inbox.is_dir():
        log.info("[%s] no inbox at %s (rclone not synced yet?)", tenant.slug, tenant.inbox)
        return {}
    found: dict[str, SourceFile] = {}
    for p in tenant.inbox.rglob("*"):
        if not p.is_file() or p.name.startswith("."):
            continue
        suffix = p.suffix.lower()
        rel = str(p.relative_to(tenant.inbox))
        if suffix in mbox.MBOX_SUFFIXES:
            found.update(_scan_mbox(tenant, p, rel))
            continue
        if suffix not in SUPPORTED_SUFFIXES:
            continue
        if p.stat().st_size > MAX_FILE_BYTES:
            log.warning("[%s] over size cap, skipping: %s", tenant.slug, p.name)
            continue
        found[rel] = SourceFile(str(p), p.stat().st_mtime, title_from_path(rel),
                                _tags_for(rel))
    return found


def _scan_mbox(tenant: Tenant, p, rel: str) -> dict[str, SourceFile]:
    if p.stat().st_size > MAX_MBOX_BYTES:
        log.warning("[%s] mbox over MAX_MBOX_BYTES, skipping: %s", tenant.slug, p.name)
        return {}
    out_dir = mbox.cache_root() / tenant.slug / rel
    try:
        threads = mbox.explode_mbox(p, out_dir)
    except Exception:
        # A broken mailbox logs and never blocks the batch. Fall back to the
        # last good explode so its threads don't look deleted (tombstoned).
        log.exception("[%s] mbox extraction failed, keeping last good state: %s",
                      tenant.slug, rel)
        threads = mbox.cached_threads(out_dir)
    return {
        f"{rel}/{t.path.name}": SourceFile(
            str(t.path), t.path.stat().st_mtime, t.title,
            mbox.tags_for_thread(t.labels), doc_type="email-thread",
        )
        for t in threads
    }


def run_tenant(table, uploader: SpacesUploader, tenant: Tenant) -> dict:
    stats = {"new": 0, "changed": 0, "uploaded": 0, "tombstoned": 0, "skipped": 0}
    on_disk = scan_inbox(tenant)

    rows = table.where(table.tenant == tenant.slug).select(
        table.rel_path, table.mtime, table.uploaded_key
    ).collect()
    known = {r["rel_path"]: r for r in rows}

    # -- deletions: file gone from Drive -> tombstone in Spaces ------------
    for rel_path, row in known.items():
        if rel_path not in on_disk:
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
    for rel_path, src in sorted(on_disk.items()):
        row = known.get(rel_path)
        if row is not None and abs(row["mtime"] - src.mtime) < 1e-6:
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
            "abs_path": src.abs_path,
            "mtime": src.mtime,
            "title": src.title,
            "uploaded_key": None,
        })

    if to_insert:
        log.info("[%s] processing %d new/changed file(s) "
                 "(extraction + blurbs run now — this is the slow part)",
                 tenant.slug, len(to_insert))
        table.insert(to_insert)   # computed columns run here

    # -- upload anything enriched but not yet uploaded ----------------------
    pending = table.where(
        (table.tenant == tenant.slug) & (table.uploaded_key == None)  # noqa: E711
    ).select(table.rel_path, table.title, table.enriched).collect()

    for r in pending:
        if r["enriched"] is None:
            stats["skipped"] += 1   # unsupported/empty/failed extraction
            continue
        src = on_disk.get(r["rel_path"])
        key = uploader.upload(
            tenant,
            title=r["title"],
            body=r["enriched"],
            rel_path=r["rel_path"],
            tags=src.tags if src else _tags_for(r["rel_path"]),
            doc_type=src.doc_type if src else "document",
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
        stats["uploaded"] += 1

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
    args = ap.parse_args()
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
