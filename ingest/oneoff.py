"""
One-off ingest of a single Google Drive folder into any S3-compatible bucket.

    worker.py oneoff --drive-folder <id> --dest s3://bucket[/path]

Output, under <path>/<Drive folder name>/:
    .oneoff.json   run manifest (folder id, name, options, last summary)
    source/        the Drive files (Google-native ones exported, see below)
    docs/          enriched markdown, same keys/metadata as the tenant runs,
                   so the Hub can serve it later as a tenant with
                   spaces_prefix = "<path>/<name>/"

Flow: resolve name -> rclone pull Drive to local staging -> rclone mirror
staging to source/ -> worker.run_tenant() on a synthetic tenant whose inbox
is the staging dir and whose prefix is the output dir.

Google-native files: --drive-export-formats docx,xlsx,pdf takes the first
format each type supports, so Docs->docx, Sheets->xlsx, Slides and
Drawings->pdf. Forms/Sites can't be exported and are skipped by rclone.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

import boto3
import httpx

from .config import MAX_FILE_BYTES, SUPPORTED_SUFFIXES, Tenant, inbox_root
from .sources import DriveSource

log = logging.getLogger("ingest.oneoff")

EXPORT_FORMATS = "docx,xlsx,pdf"
MANIFEST = ".oneoff.json"


class OneoffError(RuntimeError):
    """A user-facing failure: printed without a traceback."""


@dataclass
class Dest:
    bucket: str
    path: str          # "" or "a/b" (no leading/trailing slash)

    @classmethod
    def parse(cls, url: str) -> "Dest":
        m = re.fullmatch(r"s3://([^/]+)/?(.*)", url.strip())
        if not m:
            raise OneoffError(f"--dest must look like s3://bucket or s3://bucket/path, got {url!r}")
        return cls(bucket=m.group(1), path=m.group(2).strip("/"))

    def prefix_for(self, name: str) -> str:
        return f"{self.path}/{name}/" if self.path else f"{name}/"


@dataclass
class S3Settings:
    endpoint: str
    region: str
    key: str
    secret: str

    @classmethod
    def from_env(cls, endpoint: str | None) -> "S3Settings":
        region = os.environ.get("ONEOFF_S3_REGION") or os.environ.get("SPACES_REGION", "nyc3")
        endpoint = (endpoint or os.environ.get("S3_ENDPOINT_URL")
                    or f"https://{region}.digitaloceanspaces.com")
        # Take key and secret as a pair: mixing ONEOFF_S3_KEY with
        # SPACES_SECRET only surfaces later as SignatureDoesNotMatch.
        ok, osec = os.environ.get("ONEOFF_S3_KEY"), os.environ.get("ONEOFF_S3_SECRET")
        if bool(ok) != bool(osec):
            raise OneoffError("set both ONEOFF_S3_KEY and ONEOFF_S3_SECRET, or neither "
                              f"(only {'ONEOFF_S3_KEY' if ok else 'ONEOFF_S3_SECRET'} is set; "
                              "check .env for a typo)")
        key, secret = (ok, osec) if ok else (os.environ.get("SPACES_KEY"),
                                             os.environ.get("SPACES_SECRET"))
        if not key or not secret:
            raise OneoffError("no S3 credentials: set ONEOFF_S3_KEY/ONEOFF_S3_SECRET "
                              "(or SPACES_KEY/SPACES_SECRET)")
        return cls(endpoint=endpoint, region=region, key=key, secret=secret)

    def client(self):
        return boto3.client("s3", region_name=self.region, endpoint_url=self.endpoint,
                            aws_access_key_id=self.key, aws_secret_access_key=self.secret)

    def rclone_env(self) -> dict[str, str]:
        """On-the-fly ':s3:' remote config for rclone: no rclone.conf entry needed."""
        provider = "DigitalOcean" if "digitaloceanspaces.com" in self.endpoint else "Other"
        return {
            "RCLONE_S3_PROVIDER": provider,
            "RCLONE_S3_ENDPOINT": self.endpoint,
            "RCLONE_S3_REGION": self.region,
            "RCLONE_S3_ACCESS_KEY_ID": self.key,
            "RCLONE_S3_SECRET_ACCESS_KEY": self.secret,
            "RCLONE_S3_NO_CHECK_BUCKET": "true",
            "RCLONE_S3_FORCE_PATH_STYLE": "true",
        }


class OneoffSource(DriveSource):
    """The staging copy of one Drive folder. Same scan as a tenant inbox;
    docs are marked source=oneoff in their metadata."""

    upload_source = "oneoff"


# -- names ----------------------------------------------------------------------

def safe_dir_name(name: str) -> str:
    """Drive folder name -> S3 'directory' name: keep spaces/Unicode, drop
    path separators and control characters, cap at 200 bytes."""
    s = re.sub(r"[/\\\x00-\x1f\x7f]+", "-", name).strip(" .-")
    while len(s.encode()) > 200:
        s = s[:-1]
    if not s:
        raise OneoffError(f"Drive folder name {name!r} is empty after cleanup; pass --name")
    return s


def drive_folder_name(remote: str, folder_id: str, rclone: str) -> str:
    """Look up a folder's name by id with the remote's own OAuth token.

    rclone lists a folder's children but can't name the folder itself, so:
    a cheap lsf first (validates access and refreshes the token, which
    rclone writes back to its config), then Drive files.get with that token."""
    run = subprocess.run(
        [rclone, "lsf", f"{remote}:", "--drive-root-folder-id", folder_id,
         "--max-depth", "1", "--dirs-only"],
        capture_output=True, text=True)
    if run.returncode != 0:
        raise OneoffError(f"rclone can't open Drive folder {folder_id} via remote "
                          f"{remote!r}: {run.stderr.strip()[-400:]}")
    dump = subprocess.run([rclone, "config", "dump"], capture_output=True, text=True)
    try:
        cfg = json.loads(dump.stdout)[remote]
        token = json.loads(cfg["token"])["access_token"]
    except Exception:
        raise OneoffError(f"can't read an OAuth token for remote {remote!r} "
                          "(service account?); pass --name instead")
    resp = httpx.get(
        f"https://www.googleapis.com/drive/v3/files/{folder_id}",
        params={"fields": "name,mimeType", "supportsAllDrives": "true"},
        headers={"Authorization": f"Bearer {token}"}, timeout=30)
    if resp.is_error:
        raise OneoffError(f"Drive files.get failed ({resp.status_code}); pass --name. "
                          f"{resp.text[:200]}")
    meta = resp.json()
    if meta.get("mimeType") != "application/vnd.google-apps.folder":
        raise OneoffError(f"{folder_id} is not a Drive folder ({meta.get('mimeType')})")
    return meta["name"]


# -- manifest / collisions ------------------------------------------------------------

def read_manifest(s3, bucket: str, prefix: str) -> dict | None:
    try:
        obj = s3.get_object(Bucket=bucket, Key=prefix + MANIFEST)
    except s3.exceptions.NoSuchKey:
        return None
    except s3.exceptions.ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
            return None
        raise
    return json.loads(obj["Body"].read())


def check_collision(s3, bucket: str, prefix: str, folder_id: str, force: bool) -> dict | None:
    """Refuse to write into a directory that belongs to another Drive folder
    (or that a one-off didn't create). Same folder id = a re-run: allowed."""
    manifest = read_manifest(s3, bucket, prefix)
    if manifest is not None:
        if manifest.get("drive_folder_id") != folder_id and not force:
            raise OneoffError(
                f"s3://{bucket}/{prefix} already holds Drive folder "
                f"{manifest.get('drive_folder_id')}, not {folder_id}. Use --name to pick "
                "another directory (or --force to share it).")
        return manifest
    listing = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    if listing.get("KeyCount", 0) and not force:
        raise OneoffError(f"s3://{bucket}/{prefix} exists and wasn't made by a one-off run; "
                          "use --name for another directory or --force to write into it")
    return None


def write_manifest(s3, bucket: str, prefix: str, manifest: dict) -> None:
    s3.put_object(Bucket=bucket, Key=prefix + MANIFEST,
                  Body=json.dumps(manifest, indent=2).encode(),
                  ContentType="application/json")


# -- docs/ reconciliation ------------------------------------------------------------

def reconcile_docs(table, tenant: Tenant, s3, bucket: str, *, dry_run: bool) -> int:
    """Pixeltable remembers which docs it uploaded, but the bucket is the
    truth: the output may have been deleted since, or this folder was last
    run into another --dest. Mark every row whose doc is not under this
    run's docs/ as not uploaded, so the run re-uploads it from the cache
    (no new extraction or model calls). Returns how many rows that is."""
    present: set[str] = set()
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=tenant.spaces_prefix + "docs/"):
        present.update(o["Key"] for o in page.get("Contents", []))
    t = table
    rows = t.where((t.tenant == tenant.slug) & (t.uploaded_key != None)).select(  # noqa: E711
        t.rel_path, t.uploaded_key).collect()
    missing = [r["rel_path"] for r in rows if r["uploaded_key"] not in present]
    if missing and not dry_run:
        for rel_path in missing:
            t.where((t.tenant == tenant.slug) & (t.rel_path == rel_path)).update(
                {"uploaded_key": None, "prev_key": None})
    return len(missing)


# -- rclone -----------------------------------------------------------------------

def find_rclone() -> str:
    exe = os.environ.get("RCLONE_BIN") or shutil.which("rclone")
    if not exe:
        raise OneoffError("rclone not found on PATH (or set RCLONE_BIN)")
    return exe


def run_rclone(args: list[str], *, stage: str, progress, env: dict | None = None) -> dict:
    """Run rclone with JSON logs, feed its 2-second stats to progress, and
    return the final stats. Raises OneoffError on failure."""
    cmd = args + ["--use-json-log", "--stats", "2s", "--stats-log-level", "NOTICE",
                  "--log-level", "NOTICE"]
    log.debug("rclone: %s", " ".join(cmd))
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                            text=True, env={**os.environ, **(env or {})})
    last_stats: dict = {}
    errors: list[str] = []
    assert proc.stderr is not None
    for raw in proc.stderr:
        raw = raw.strip()
        if not raw:
            continue
        try:
            entry = json.loads(raw)
        except json.JSONDecodeError:
            errors.append(raw)
            continue
        if isinstance(entry.get("stats"), dict):
            last_stats = entry["stats"]
            progress.transfer(stage, last_stats)
        elif entry.get("level") in ("error", "critical"):
            errors.append(entry.get("msg", raw))
        elif entry.get("level") == "warning" or "Duplicate" in entry.get("msg", ""):
            log.warning("rclone: %s", entry.get("msg"))
    rc = proc.wait()
    if rc != 0:
        raise OneoffError(f"rclone {args[1]} failed (exit {rc}): " + " | ".join(errors[-3:]))
    for e in errors:
        log.warning("rclone: %s", e)
    return last_stats


def ingested_filters() -> list[str]:
    """rclone filter flags so only extractor-supported files under the size
    cap are pulled (--source-files ingested)."""
    flags: list[str] = []
    for suffix in sorted(SUPPORTED_SUFFIXES):
        ext = suffix.lstrip(".")
        flags += ["--include", f"*.{ext}", "--include", f"*.{ext.upper()}"]
    return flags + ["--max-size", str(MAX_FILE_BYTES) + "B"]


def pull_drive(rclone: str, remote: str, folder_id: str, staging: Path, *,
               ingested_only: bool, keep_deleted: bool, progress) -> dict:
    staging.mkdir(parents=True, exist_ok=True)
    verb = "copy" if keep_deleted else "sync"
    args = [rclone, verb, f"{remote}:", str(staging),
            "--drive-root-folder-id", folder_id,
            "--drive-export-formats", EXPORT_FORMATS,
            "--drive-skip-shortcuts",
            "--fast-list", "--transfers", "4"]
    if ingested_only:
        args += ingested_filters()
    return run_rclone(args, stage="Pull", progress=progress)


def mirror_source(rclone: str, staging: Path, s3: S3Settings, bucket: str, prefix: str, *,
                  keep_deleted: bool, dry_run: bool, progress) -> dict:
    verb = "copy" if keep_deleted else "sync"
    args = [rclone, verb, str(staging), f":s3:{bucket}/{prefix}source",
            "--transfers", "8", "--checksum"]
    if dry_run:
        args.append("--dry-run")
    return run_rclone(args, stage="Source", progress=progress, env=s3.rclone_env())


# -- the run -------------------------------------------------------------------------

def staging_dir(folder_id: str) -> Path:
    return inbox_root() / "_oneoff" / folder_id


def run(args) -> int:
    """Entry point for `worker.py oneoff`; args from argparse."""
    from worker import run_source       # worker.py imports us lazily: no cycle
    from . import blurbs
    from .kb_index import trigger_indexing
    from .progress import Progress
    from .uploader import SpacesUploader

    folder_id = args.drive_folder.strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{10,}", folder_id):
        raise OneoffError(f"{folder_id!r} doesn't look like a Drive folder id "
                          "(the part after /folders/ in the URL)")
    remote = args.remote or os.environ.get("ONEOFF_DRIVE_REMOTE")
    if not remote:
        raise OneoffError("no Drive remote: pass --remote or set ONEOFF_DRIVE_REMOTE "
                          "(an rclone remote whose account can see the folder)")
    remote = remote.rstrip(":")
    dest = Dest.parse(args.dest)
    s3cfg = S3Settings.from_env(args.endpoint)
    s3 = s3cfg.client()
    rclone = find_rclone()

    run_dir = staging_dir(folder_id)
    files_dir = run_dir / "files"
    run_dir.mkdir(parents=True, exist_ok=True)
    progress = Progress(run_dir / "progress.json", quiet=args.quiet)
    if progress.tty:
        # The live line replaces INFO logs (ours, pgserver's) and
        # Pixeltable's per-insert console messages; warnings still show.
        logging.getLogger().setLevel(logging.WARNING)
        os.environ.setdefault("PIXELTABLE_VERBOSITY", "0")

    ingested_only = args.source_files == "ingested"
    keep_deleted = args.on_delete == "keep"
    summary: dict = {}
    try:
        # 1. resolve -----------------------------------------------------------
        name = safe_dir_name(args.name or drive_folder_name(remote, folder_id, rclone))
        prefix = dest.prefix_for(name)
        previous = check_collision(s3, dest.bucket, prefix, folder_id, args.force)
        progress.info("Resolve", f'Drive folder "{name}" -> s3://{dest.bucket}/{prefix}'
                      + ("  (re-run)" if previous else ""))

        # 2. pull Drive -> staging -------------------------------------------------
        progress.info("Pull", f"{remote}: folder {folder_id} -> {files_dir}"
                      + ("  (ingestable types only)" if ingested_only else ""))
        pulled = pull_drive(rclone, remote, folder_id, files_dir,
                            ingested_only=ingested_only, keep_deleted=keep_deleted,
                            progress=progress)
        n_files = sum(1 for p in files_dir.rglob("*") if p.is_file())
        progress.info("Pull", f"done: {n_files} file(s) staged, "
                      f"{pulled.get('transfers', 0)} transferred this run")

        # 3. staging -> source/ -------------------------------------------------------
        mirrored = mirror_source(rclone, files_dir, s3cfg, dest.bucket, prefix,
                                 keep_deleted=keep_deleted, dry_run=args.dry_run,
                                 progress=progress)
        progress.info("Source", f"done: {mirrored.get('transfers', 0)} file(s) copied to source/"
                      + ("  (dry run)" if args.dry_run else ""))

        # 4+5. extract, blurb, upload docs/ via the normal tenant pass ----------------------
        from .pipeline import get_table

        tenant = Tenant(slug=f"oneoff-{folder_id}", spaces_prefix=prefix,
                        kb_id=args.kb_id, inbox_dir=files_dir)
        uploader = SpacesUploader(bucket=dest.bucket, region=s3cfg.region, key=s3cfg.key,
                                  secret=s3cfg.secret, dry_run=args.dry_run,
                                  endpoint_url=s3cfg.endpoint)
        table = get_table()
        restored = reconcile_docs(table, tenant, s3, dest.bucket, dry_run=args.dry_run)
        if restored:
            progress.info("Ingest", f"{restored} doc(s) missing from docs/, re-uploading "
                          "from cache (no new model calls)")
        blurbs.set_section_hook(progress.section)
        try:
            stats = run_source(table, uploader, tenant, OneoffSource(tenant),
                               keep_missing=keep_deleted, progress=progress,
                               allow_mass_delete=args.allow_mass_delete,
                               retry_skipped=getattr(args, "retry_skipped", False))
        finally:
            blurbs.set_section_hook(None)
        progress.upload_done()
        if args.kb_id and not args.dry_run and (stats["uploaded"] or stats["tombstoned"]):
            trigger_indexing(args.kb_id)

        summary = {
            "files": n_files,
            "processed": stats["new"] + stats["changed"],
            "docs uploaded": stats["uploaded"] - stats["unchanged"],
            "docs unchanged": stats["unchanged"],
            "docs restored": restored,
            "skipped (no text)": stats["skipped"],
            "recovered by retry": stats["recovered"],
            "fetch failed": stats["fetch_failed"],
            "tombstoned": stats["tombstoned"],
        }
        if not args.dry_run:
            write_manifest(s3, dest.bucket, prefix, {
                "drive_folder_id": folder_id,
                "drive_folder_name": name,
                "drive_remote": remote,
                "created": (previous or {}).get("created") or _now(),
                "last_run": _now(),
                "options": {"source_files": args.source_files, "on_delete": args.on_delete,
                            "kb_id": args.kb_id},
                "last_summary": summary,
            })
        progress.finish(summary)
    except OneoffError as e:
        progress.finish({"error": str(e)}, ok=False)
        raise
    except Exception as e:
        progress.finish({"error": f"{type(e).__name__}: {e}"}, ok=False)
        raise
    finally:
        if args.clean and files_dir.exists():
            shutil.rmtree(files_dir, ignore_errors=True)
    return 0


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
