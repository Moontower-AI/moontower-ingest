#!/usr/bin/env python3
"""
Moontower ingestion worker — arch doc §2.3, build-order step 4.

    rclone (systemd timer) syncs Drive -> INBOX_ROOT/<tenant-slug>/...
    S3 buckets (sources.json) are listed directly, never mirrored
    this worker (systemd timer) then, per tenant and source:
      1. lists the source for new/changed/deleted supported files
      2. inserts rows into Pixeltable, batch by batch -> extraction + blurbs
         run as computed columns (incremental: only new/changed rows compute)
      3. uploads enriched docs to the tenant's Spaces prefix
         (Hub-compatible keys + metadata, source=drive-sync | s3-sync)
      4. tombstones docs whose source file disappeared
      5. triggers a KB indexing job (best-effort; else daily auto-index)

Usage:
    python worker.py plan [--tenant SLUG]
    python worker.py run [--tenant SLUG] [--dry-run] [--allow-mass-delete]
                         [--retry-skipped]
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
import shutil
import sys
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

from ingest.config import ConfigError, Tenant, load_s3_sources, load_tenants
from ingest.extract import title_from_path
from ingest.kb_index import trigger_indexing
from ingest.sources import DRIVE, DriveSource, FileState, Listing, S3Source, mtime_version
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

# Work is committed batch by batch, so an interrupted backfill resumes where
# it stopped and temp downloads stay bounded.
BATCH_FILES = 25
BATCH_BYTES = 1024 ** 3

# A listing that loses more than this is treated as a fault, not as deletions.
MASS_DELETE_COUNT = 20
MASS_DELETE_FRACTION = 0.25

_WORKDIR_PREFIX = "moontower-ingest-"


# -- Pixeltable row helpers --------------------------------------------------

def _scope(table, tenant: Tenant, source_id: str):
    """Rows of one source. Every read/delete goes through this, so one source
    can never touch another's documents."""
    match = table.source == source_id
    if source_id == DRIVE:      # rows written before the source column existed
        match = match | (table.source == None)  # noqa: E711
    return (table.tenant == tenant.slug) & match


def _row_version(row: dict) -> str:
    return row["version"] or mtime_version(row["mtime"])


def _split_keys(joined: str | None) -> list[str]:
    return joined.split("\n") if joined else []


def _live_keys(rows: list[dict]) -> list[str]:
    """Every Spaces key these rows may still have live, deduplicated."""
    keys: dict[str, None] = {}
    for row in rows:
        for key in [row["uploaded_key"], *_split_keys(row["prev_key"])]:
            if key:
                keys[key] = None
    return list(keys)


def _known_rows(table, tenant: Tenant, source_id: str) -> dict[str, list[dict]]:
    """rel_path -> rows. Normally one each; two after a crash mid-replace."""
    known: dict[str, list[dict]] = {}
    for row in table.where(_scope(table, tenant, source_id)).select(
        table.rel_path, table.mtime, table.version, table.uploaded_key, table.prev_key
    ).collect():
        known.setdefault(row["rel_path"], []).append(row)
    return known


# -- diffing -----------------------------------------------------------------

def _diff(listing: Listing, known: dict[str, list[dict]]):
    """-> (new, changed, gone) rel_paths, sorted."""
    new, changed = [], []
    for rel_path, state in sorted(listing.files.items()):
        rows = known.get(rel_path)
        if not rows:
            new.append(rel_path)
        elif all(_row_version(r) != state.version for r in rows):
            changed.append(rel_path)
    gone = sorted(r for r in known if r not in listing.files and r not in listing.held)
    return new, changed, gone


def _is_mass_delete(listing: Listing, known: dict, gone: list[str]) -> bool:
    if not gone:
        return False
    if not listing.files and not listing.held:
        return True
    return len(gone) > MASS_DELETE_COUNT and len(gone) > MASS_DELETE_FRACTION * len(known)


def _batches(rel_paths: list[str], files: dict[str, FileState]) -> Iterator[list[str]]:
    batch, size = [], 0
    for rel_path in rel_paths:
        n = files[rel_path].size
        if batch and (len(batch) >= BATCH_FILES or size + n > BATCH_BYTES):
            yield batch
            batch, size = [], 0
        batch.append(rel_path)
        size += n
    if batch:
        yield batch


# -- one source --------------------------------------------------------------

def run_source(table, uploader: SpacesUploader, tenant: Tenant, source, *,
               deadline: float | None = None, allow_mass_delete: bool = False,
               keep_missing: bool = False, retry_skipped: bool = False,
               progress=None) -> dict:
    """keep_missing: never remove docs whose source file is gone (one-off
    --on-delete keep). retry_skipped: re-extract files that are tracked but
    produced no text (scans from before OCR, failed extractions), without
    touching anything else. progress: an ingest.progress.Progress; files are then
    inserted one at a time so it can report per file (each row computes
    alone either way, so this costs no extra model calls)."""
    return _SourceRun(table, uploader, tenant, source, progress).run(
        deadline, allow_mass_delete, keep_missing, retry_skipped)


class _SourceRun:
    def __init__(self, table, uploader, tenant, source, progress=None):
        self.progress = progress
        self.table, self.uploader = table, uploader
        self.tenant, self.source = tenant, source
        self.dry_run = uploader.dry_run
        self.scope = _scope(table, tenant, source.id)
        self.label = f"{tenant.slug}/{source.id}"
        self.handled: set[str] = set()      # uploaded (or dry-run logged) this run
        self.stats = {"new": 0, "changed": 0, "uploaded": 0, "tombstoned": 0,
                      "skipped": 0, "fetch_failed": 0, "deferred": 0,
                      "unchanged": 0, "retried": 0, "recovered": 0}

    def run(self, deadline: float | None, allow_mass_delete: bool,
            keep_missing: bool = False, retry_skipped: bool = False) -> dict:
        listing = self.source.scan()    # raises on failure: nothing is deleted
        known = _known_rows(self.table, self.tenant, self.source.id)
        new, changed, gone = _diff(listing, known)
        if keep_missing:
            gone = []

        if _is_mass_delete(listing, known, gone) and not allow_mass_delete:
            log.error("[%s] %d of %d tracked documents are missing from the source. "
                      "Refusing to delete them: check the sync, prefix and filters, "
                      "then rerun with --allow-mass-delete if this is intended",
                      self.label, len(gone), len(known))
            gone = []

        if self.dry_run:
            # Row changes would consume the pending work, and the real run
            # would then never tombstone the old objects.
            for rel_path in gone:
                log.info("[dry-run] would remove %s: %s", self.label, rel_path)
            for rel_path in changed:
                log.info("[dry-run] would re-ingest changed %s: %s", self.label, rel_path)
            self.stats["changed"] = len(changed)
            changed = []
        else:
            for rel_path in gone:
                self._remove(rel_path, known[rel_path])
            for rel_path, rows in known.items():
                if rel_path in listing.files:
                    self._repair(rel_path, rows, listing.files[rel_path])

        self._upload_pending()      # left over from an interrupted run

        todo = sorted(new + changed)
        if todo:
            log.info("[%s] processing %d new/changed file(s) "
                     "(extraction + blurbs run now — this is the slow part)",
                     self.label, len(todo))
        changed_set, done = set(changed), 0
        if self.progress is not None and todo:
            self.progress.ingest_start(len(todo), cached=len(listing.files) - len(todo))
        for batch in _batches(todo, listing.files):
            if deadline is not None and time.monotonic() >= deadline:
                self.stats["deferred"] = len(todo) - done
                log.info("[%s] time budget used, %d file(s) left for the next run",
                         self.label, len(todo) - done)
                break
            self._ingest(batch, listing.files, known, changed_set, first=done)
            self._upload_pending()
            done += len(batch)
        if self.progress is not None and todo:
            self.progress.ingest_done()

        if retry_skipped and not self.dry_run:
            self._retry_skipped(listing.files, set(todo), deadline)
        elif retry_skipped:
            log.info("[%s] --retry-skipped is ignored in a dry run", self.label)

        # Unsupported/empty/failed extraction: tracked, but nothing to upload.
        self.stats["skipped"] = len(self.table.where(
            self.scope & (self.table.enriched == None)  # noqa: E711
        ).select(self.table.rel_path).collect())
        log.info("[%s] done: %s", self.label, self.stats)
        return self.stats

    # .. rows ................................................................

    def _row(self, rel_path: str):
        return self.scope & (self.table.rel_path == rel_path)

    def _delete_version(self, rel_path: str, version: str | None) -> None:
        self.table.where(
            self._row(rel_path) & (self.table.version == version)).delete()

    def _remove(self, rel_path: str, rows: list[dict]) -> None:
        # Tombstone first: if we crash in between, the next run retries.
        for key in _live_keys(rows):
            self._tombstone(key, rel_path)
        self.table.where(self._row(rel_path)).delete()
        log.info("[%s] removed from source: %s", self.label, rel_path)

    def _repair(self, rel_path: str, rows: list[dict], state: FileState) -> None:
        """Finish a replace that a previous run did not complete."""
        current = [r for r in rows if _row_version(r) == state.version]
        if not current:
            return      # changed again: _ingest replaces all of these rows
        row = current[0]
        for stale in rows:
            if stale["version"] != row["version"]:
                self._delete_version(rel_path, stale["version"])
        if row["uploaded_key"] and row["prev_key"]:
            self._retire_previous(rel_path, row["uploaded_key"], row["prev_key"])

    # .. Spaces ..............................................................

    def _tombstone(self, key: str, rel_path: str) -> None:
        """Keys are content hashes, so identical files (two folders, or Drive
        and S3) share one object. Keep it while any other file still needs it."""
        t = self.table
        for r in t.where((t.tenant == self.tenant.slug) & (t.uploaded_key == key)).select(
            t.source, t.rel_path
        ).collect():
            if ((r["source"] or DRIVE), r["rel_path"]) != (self.source.id, rel_path):
                log.info("[%s] keeping %s, still used by %s", self.label, key, r["rel_path"])
                return
        self.uploader.tombstone(key)
        self.stats["tombstoned"] += 1

    def _retire_previous(self, rel_path: str, key: str, prev_key: str | None) -> None:
        if not prev_key:
            return
        for old in _split_keys(prev_key):
            # Same key = identical content (e.g. a touched mtime): tombstoning
            # would kill the document we just deduped onto.
            if old != key:
                self._tombstone(old, rel_path)
        self.table.where(self._row(rel_path)).update({"prev_key": None})

    def _upload_pending(self) -> None:
        t = self.table
        pending = t.where(
            self.scope & (t.uploaded_key == None) & (t.enriched != None)  # noqa: E711
        ).select(t.rel_path, t.title, t.enriched, t.prev_key).collect()
        for r in pending:
            rel_path = r["rel_path"]
            if rel_path in self.handled:
                continue
            if self.progress is not None:
                self.progress.upload_doc(rel_path)
            key = self.uploader.upload(
                self.tenant,
                title=r["title"],
                body=r["enriched"],
                source_path=self.source.source_path(rel_path),
                source=self.source.upload_source,
                tags=_tags_for(rel_path, self.source.tag),
            )
            if not self.dry_run:   # dry-run must not mark rows uploaded
                t.where(self._row(rel_path)).update({"uploaded_key": key})
                self._retire_previous(rel_path, key, r["prev_key"])
            self.handled.add(rel_path)
            self.stats["uploaded"] += 1
            if self.uploader.last_unchanged:
                self.stats["unchanged"] += 1

    # .. ingest ..............................................................

    def _ingest(self, batch: list[str], files: dict[str, FileState],
                known: dict[str, list[dict]], changed: set[str], first: int = 0) -> None:
        with tempfile.TemporaryDirectory(prefix=_WORKDIR_PREFIX,
                                         dir=os.environ.get("WORK_DIR") or None) as tmp:
            rows = []
            for rel_path in batch:
                state = files[rel_path]
                try:
                    local = self.source.fetch(rel_path, state, Path(tmp))
                except Exception as e:
                    log.warning("[%s] fetch failed, will retry next run: %s: %s",
                                self.label, rel_path, e)
                    self.stats["fetch_failed"] += 1
                    continue
                rows.append({
                    "tenant": self.tenant.slug,
                    "rel_path": rel_path,
                    "abs_path": str(local),
                    "mtime": state.mtime,
                    "title": title_from_path(rel_path),
                    "uploaded_key": None,
                    "source": self.source.id,
                    "version": state.version,
                    "prev_key": "\n".join(_live_keys(known.get(rel_path, []))) or None,
                })
            if self.progress is None:
                inserted = self._insert(rows)
            else:
                inserted = []
                for i, row in enumerate(rows):
                    self.progress.ingest_file(first + i, row["rel_path"])
                    inserted += self._insert([row])

        for rel_path in inserted:
            # Insert first, delete second: the new row already carries the old
            # keys, so a crash here cannot orphan the old document.
            for version in {r["version"] for r in known.get(rel_path, [])}:
                self._delete_version(rel_path, version)
            self.stats["changed" if rel_path in changed else "new"] += 1

    def _retry_skipped(self, files: dict[str, FileState], fresh: set[str],
                       deadline: float | None) -> None:
        """Re-extract rows that have no text. The file is fetched again and
        its row's abs_path rewritten, which makes Pixeltable recompute
        raw_text and enriched for that row only; version, prev_key and
        everything else on the row stay as they are."""
        t = self.table
        rows = t.where(self.scope & (t.enriched == None)).select(  # noqa: E711
            t.rel_path, t.mtime, t.version).collect()
        targets = sorted({
            r["rel_path"] for r in rows
            if r["rel_path"] in files and r["rel_path"] not in fresh
            and _row_version(r) == files[r["rel_path"]].version
        })
        if not targets:
            log.info("[%s] --retry-skipped: nothing to retry", self.label)
            return
        log.info("[%s] --retry-skipped: re-extracting %d file(s) that had no text",
                 self.label, len(targets))
        if self.progress is not None:
            self.progress.ingest_start(len(targets))
        done = 0
        for batch in _batches(targets, files):
            if deadline is not None and time.monotonic() >= deadline:
                self.stats["deferred"] += len(targets) - done
                log.info("[%s] time budget used, %d skipped file(s) left to retry",
                         self.label, len(targets) - done)
                break
            with tempfile.TemporaryDirectory(prefix=_WORKDIR_PREFIX,
                                             dir=os.environ.get("WORK_DIR") or None) as tmp:
                for i, rel_path in enumerate(batch):
                    if self.progress is not None:
                        self.progress.ingest_file(done + i, rel_path)
                    try:
                        local = self.source.fetch(rel_path, files[rel_path], Path(tmp))
                        t.where(self._row(rel_path)).update({"abs_path": str(local)})
                    except Exception as e:
                        log.warning("[%s] retry failed, will try again next time: %s: %s",
                                    self.label, rel_path, e)
                        continue
                    self.stats["retried"] += 1
            done += len(batch)
            self._upload_pending()
        if self.progress is not None:
            self.progress.ingest_done()
        recovered = t.where(self.scope & (t.enriched != None)).select(  # noqa: E711
            t.rel_path).collect()
        target_set = set(targets)
        self.stats["recovered"] = sum(1 for r in recovered if r["rel_path"] in target_set)
        log.info("[%s] --retry-skipped: %d of %d now have text",
                 self.label, self.stats["recovered"], len(targets))

    def _insert(self, rows: list[dict]) -> list[str]:
        """Insert a batch (computed columns run here); on failure isolate the
        offending file instead of blocking the source forever."""
        if not rows:
            return []
        try:
            self.table.insert(rows)
            return [r["rel_path"] for r in rows]
        except Exception:
            if len(rows) == 1:
                log.exception("[%s] could not process %s", self.label, rows[0]["rel_path"])
                return []
            log.warning("[%s] batch insert failed, retrying files one by one", self.label)
            return [rel for row in rows for rel in self._insert([row])]


def _tags_for(rel_path: str, source_tag: str) -> list[str]:
    """Tag with the source + its top-level folder (free, useful filter)."""
    tags = [source_tag]
    parts = rel_path.replace("\\", "/").split("/")
    if len(parts) > 1 and parts[0]:
        # Tags are stored comma-separated, so a comma would split one in two.
        tags.append(parts[0].lower().replace(" ", "-").replace(",", "-")[:40])
    return tags


# -- commands ----------------------------------------------------------------

def _select_tenants(args) -> tuple[dict[str, Tenant], dict, bool] | None:
    """-> (tenants, S3 sources by slug, S3 config ok), or None if --tenant is
    unknown. A broken sources.json must not stop Drive ingestion."""
    tenants = load_tenants()
    try:
        s3_sources, ok = load_s3_sources(tenants), True
    except ConfigError as e:
        log.error("S3 sources disabled for this run: %s", e)
        s3_sources, ok = {}, False
    if args.tenant:
        if args.tenant not in tenants:
            log.error("unknown tenant %r (have: %s)", args.tenant, ", ".join(tenants))
            return None
        tenants = {args.tenant: tenants[args.tenant]}
    return tenants, {s: c for s, c in s3_sources.items() if s in tenants and c}, ok


def _prepare_workdir() -> None:
    """Create WORK_DIR and drop downloads a killed run left behind."""
    root = os.environ.get("WORK_DIR")
    if not root:
        return
    Path(root).mkdir(parents=True, exist_ok=True)
    for d in Path(root).glob(_WORKDIR_PREFIX + "*"):
        if d.stat().st_mtime < time.time() - 86400:
            shutil.rmtree(d, ignore_errors=True)


def cmd_run(args) -> int:
    # Import here so `worker.py --help` stays fast and dependency-light.
    from ingest.pipeline import get_table

    selected = _select_tenants(args)
    if selected is None:
        return 2
    tenants, s3_sources, config_ok = selected

    _prepare_workdir()
    table = get_table()
    uploader = SpacesUploader.from_env(dry_run=args.dry_run)
    t0 = time.time()
    dirty: set[str] = set()     # tenants whose Spaces content changed

    def run_one(tenant: Tenant, make_source, deadline=None) -> None:
        try:
            stats = run_source(table, uploader, tenant, make_source(), deadline=deadline,
                               allow_mass_delete=args.allow_mass_delete,
                               retry_skipped=args.retry_skipped)
            if stats["uploaded"] or stats["tombstoned"]:
                dirty.add(tenant.slug)
        except Exception:
            # It may have uploaded some batches before failing.
            dirty.add(tenant.slug)
            log.exception("[%s] source run failed — continuing with others", tenant.slug)

    def index(tenant: Tenant) -> None:
        if tenant.slug in dirty and not args.dry_run:
            trigger_indexing(tenant.kb_id)

    # Drive first for everyone, so a long S3 backfill cannot delay it.
    for tenant in tenants.values():
        run_one(tenant, lambda: DriveSource(tenant))
        if tenant.slug not in s3_sources:
            index(tenant)

    # S3 shares one time budget. Each source gets an equal part of what is
    # left, so the first large bucket cannot starve the others.
    end = time.monotonic() + float(os.environ.get("S3_RUN_BUDGET_SECONDS", 1200))
    remaining = sum(len(c) for c in s3_sources.values())
    for slug, configs in s3_sources.items():
        tenant = tenants[slug]
        for cfg in configs:
            now = time.monotonic()
            run_one(tenant, lambda: S3Source(tenant, cfg),
                    deadline=now + max(0.0, end - now) / remaining)
            remaining -= 1
        index(tenant)

    log.info("all tenants done in %.1fs", time.time() - t0)
    return 0 if config_ok else 1


def cmd_plan(args) -> int:
    """Inventory only: lists sources, downloads and writes nothing."""
    from ingest.pipeline import get_table

    selected = _select_tenants(args)
    if selected is None:
        return 2
    tenants, s3_sources, ok = selected
    table = get_table()
    for tenant in tenants.values():
        makers = [(DRIVE, lambda: DriveSource(tenant))]
        makers += [(c.id, lambda c=c: S3Source(tenant, c)) for c in s3_sources.get(tenant.slug, [])]
        for source_id, make in makers:
            print(f"\n{tenant.slug} / {source_id}")
            try:
                listing = make().scan()
            except Exception as e:
                print(f"  cannot list: {e}")
                ok = False
                continue
            _print_plan(listing, _known_rows(table, tenant, source_id))
    return 0 if ok else 1


def _print_plan(listing: Listing, known: dict[str, list[dict]]) -> None:
    for suffix, (count, size) in sorted(listing.inventory.items(), key=lambda kv: -kv[1][1]):
        print(f"  {suffix:12s} {count:8d} files {size / 1024 ** 2:12.1f} MB")
    new, changed, gone = _diff(listing, known)
    size = sum(listing.files[r].size for r in new + changed)
    print(f"  new={len(new)} changed={len(changed)} deleted={len(gone)} "
          f"unchanged={len(listing.files) - len(new) - len(changed)} "
          f"to process: {size / 1024 ** 2:.1f} MB")
    for reason, count in sorted(listing.skipped.items()):
        print(f"  skipped, {reason}: {count}")
    if _is_mass_delete(listing, known, gone):
        print("  WARNING: a run would refuse these deletions without --allow-mass-delete")


def cmd_status(args) -> int:
    from ingest.pipeline import get_table

    table = get_table()
    rows = table.select(
        table.tenant, table.source, table.rel_path, table.uploaded_key, table.enriched
    ).collect()
    by_source: dict[str, dict] = {}
    for r in rows:
        label = f"{r['tenant']}/{r['source'] or DRIVE}"
        s = by_source.setdefault(label, {"tracked": 0, "uploaded": 0, "failed": 0})
        s["tracked"] += 1
        if r["uploaded_key"]:
            s["uploaded"] += 1
        elif r["enriched"] is None:
            s["failed"] += 1
    if not by_source:
        print("no documents tracked yet")
    for label, s in sorted(by_source.items()):
        print(f"{label:30s} tracked={s['tracked']:4d} uploaded={s['uploaded']:4d} "
              f"no-text/failed={s['failed']:4d}")
    return 0


def cmd_oneoff(args) -> int:
    from ingest.oneoff import OneoffError, run

    try:
        return run(args)
    except OneoffError as e:
        log.error("%s", e)
        return 2


def cmd_mbox(args) -> int:
    from ingest.oneoff import OneoffError
    from ingest.mbox import run

    try:
        return run(args)
    except OneoffError as e:
        log.error("%s", e)
        return 2


def cmd_mbox_status(args) -> int:
    from ingest.mbox import staging_dir
    from ingest.progress import print_status

    return print_status(staging_dir(args.name) / "progress.json")


def cmd_oneoff_status(args) -> int:
    from ingest.oneoff import staging_dir
    from ingest.progress import print_status

    return print_status(staging_dir(args.drive_folder) / "progress.json")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="scan sources, extract, enrich, upload")
    p_run.add_argument("--tenant", help="only this tenant slug")
    p_run.add_argument("--dry-run", action="store_true",
                       help="everything except Spaces writes + KB trigger")
    p_run.add_argument("--allow-mass-delete", action="store_true",
                       help="accept a listing that lost most of its documents")
    p_run.add_argument("--retry-skipped", action="store_true",
                       help="also re-extract tracked files that gave no text before "
                            "(e.g. scanned PDFs, once OCR_PROVIDER is set)")
    p_run.set_defaults(fn=cmd_run)
    p_plan = sub.add_parser("plan", help="inventory and pending changes; "
                            "no downloads, model calls or uploads")
    p_plan.add_argument("--tenant", help="only this tenant slug")
    p_plan.set_defaults(fn=cmd_plan)
    p_status = sub.add_parser("status", help="per-source pipeline counters")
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
    p_one.add_argument("--allow-mass-delete", action="store_true",
                       help="with --on-delete mirror: accept losing most documents")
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
    p_one.add_argument("--retry-skipped", action="store_true",
                       help="also re-extract files that gave no text on an earlier run")
    p_one.add_argument("--quiet", action="store_true",
                       help="only stage headers and the final summary")
    p_one.set_defaults(fn=cmd_oneoff)

    p_ost = sub.add_parser("oneoff-status",
                           help="show progress of a one-off run (from another shell)")
    p_ost.add_argument("drive_folder", help="the Drive folder id of the run")
    p_ost.set_defaults(fn=cmd_oneoff_status)

    p_mbox = sub.add_parser(
        "mbox", help="ingest a mailbox export (.mbox) into s3://bucket/path/<name>/")
    p_mbox.add_argument("--mbox", required=True, help="path to the .mbox file")
    p_mbox.add_argument("--dest", required=True, help="s3://bucket or s3://bucket/path")
    p_mbox.add_argument("--name", default=None,
                        help="output directory name (default: the mbox file's stem)")
    p_mbox.add_argument("--include-spam-trash", action="store_true",
                        help="also ingest Gmail Spam and Trash (skipped by default)")
    p_mbox.add_argument("--kb-id", default=None,
                        help="trigger indexing on this DO KB after upload (default: none)")
    p_mbox.add_argument("--endpoint", default=None,
                        help="S3 endpoint URL (default: $S3_ENDPOINT_URL, else DO Spaces "
                             "in $SPACES_REGION)")
    p_mbox.add_argument("--force", action="store_true",
                        help="write even if the directory belongs to another run")
    p_mbox.add_argument("--dry-run", action="store_true",
                        help="explode and process locally, but write nothing to S3")
    p_mbox.add_argument("--clean", action="store_true",
                        help="delete the local exploded copy afterwards")
    p_mbox.add_argument("--retry-skipped", action="store_true",
                        help="also re-extract files that gave no text on an earlier run")
    p_mbox.add_argument("--quiet", action="store_true",
                        help="only stage headers and the final summary")
    p_mbox.set_defaults(fn=cmd_mbox)

    p_mst = sub.add_parser("mbox-status",
                           help="show progress of an mbox run (from another shell)")
    p_mst.add_argument("name", help="the run's --name (default: the mbox file's stem)")
    p_mst.set_defaults(fn=cmd_mbox_status)
    args = ap.parse_args()
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
