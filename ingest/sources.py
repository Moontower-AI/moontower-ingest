"""
Document sources: where files come from before extraction.

Every source answers two questions for the worker:

    scan()                       what is there now?  (cheap, no downloads)
    fetch(rel_path, state, dir)  give me one file as a local path

DriveSource reads the inbox rclone already mirrored.  S3Source lists a
bucket and downloads single objects on demand: the bucket is never mirrored,
so its size is not limited by the droplet's disk.  Both are read-only.

A failed scan MUST raise.  Returning a short listing instead would look like
deletions to the worker and tombstone live documents.
"""

from __future__ import annotations

import hashlib
import logging
from collections import Counter
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath

import boto3
from botocore.config import Config

from .config import MAX_FILE_BYTES, SUPPORTED_SUFFIXES, TYPE_GROUPS, S3SourceConfig, Tenant

log = logging.getLogger("ingest.sources")

DRIVE = "drive"

# Objects in these storage classes need a (paid, hours-long) restore first.
_ARCHIVED = {"GLACIER", "DEEP_ARCHIVE"}


@dataclass(frozen=True)
class FileState:
    version: str    # opaque change detector; differs whenever content changed
    mtime: float
    size: int


@dataclass
class Listing:
    files: dict[str, FileState] = field(default_factory=dict)
    # Present at the source but not readable right now.  Never ingested, and
    # never treated as deleted either (e.g. a lifecycle rule archived it).
    held: set[str] = field(default_factory=set)
    skipped: Counter = field(default_factory=Counter)           # reason -> count
    inventory: dict[str, list[int]] = field(default_factory=dict)  # suffix -> [count, bytes]

    def count(self, suffix: str, size: int) -> None:
        entry = self.inventory.setdefault(suffix or "(none)", [0, 0])
        entry[0] += 1
        entry[1] += size


def mtime_version(mtime: float) -> str:
    return f"mtime:{mtime:.6f}"


class DriveSource:
    """The rclone-synced inbox of one tenant."""

    id = DRIVE
    upload_source = "drive-sync"
    tag = "drive"

    def __init__(self, tenant: Tenant):
        self.slug = tenant.slug
        self.inbox = tenant.inbox

    def scan(self) -> Listing:
        out = Listing()
        if not self.inbox.is_dir():
            log.info("[%s] no inbox at %s (rclone not synced yet?)", self.slug, self.inbox)
            return out
        for p in self.inbox.rglob("*"):
            if not p.is_file() or p.name.startswith("."):
                continue
            st = p.stat()
            suffix = p.suffix.lower()
            out.count(suffix, st.st_size)
            if suffix not in SUPPORTED_SUFFIXES:
                out.skipped["type not enabled"] += 1
                continue
            if st.st_size > MAX_FILE_BYTES:
                log.warning("[%s] over size cap, skipping: %s", self.slug, p.name)
                out.skipped["over size cap"] += 1
                continue
            out.files[str(p.relative_to(self.inbox))] = FileState(
                mtime_version(st.st_mtime), st.st_mtime, st.st_size)
        return out

    def fetch(self, rel_path: str, state: FileState, workdir: Path) -> Path:
        return self.inbox / rel_path

    def source_path(self, rel_path: str) -> str:
        return rel_path


class S3Source:
    """One bucket/prefix, listed every run and downloaded file by file."""

    upload_source = "s3-sync"
    tag = "s3"

    def __init__(self, tenant: Tenant, cfg: S3SourceConfig, client=None):
        self.slug = tenant.slug
        self.cfg = cfg
        self.id = cfg.id
        self.suffixes = set().union(*(TYPE_GROUPS[t] for t in cfg.types))
        self.s3 = client or boto3.Session(
            profile_name=cfg.profile, region_name=cfg.region,
        ).client(
            "s3",
            endpoint_url=cfg.endpoint_url,
            config=Config(retries={"max_attempts": 5, "mode": "standard"}),
        )

    def scan(self) -> Listing:
        out = Listing()
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.cfg.bucket, Prefix=self.cfg.prefix)
        for page in pages:
            for obj in page.get("Contents", []):
                self._classify(obj, out)
        return out

    def _classify(self, obj: dict, out: Listing) -> None:
        rel = obj["Key"][len(self.cfg.prefix):]
        if not rel or rel.endswith("/"):
            return      # console-created folder marker
        path = PurePosixPath(rel)
        if path.name.startswith("."):
            return
        if self.cfg.include and not any(_matches(rel, p) for p in self.cfg.include):
            out.skipped["not included"] += 1
            return
        if any(_matches(rel, p) for p in self.cfg.exclude):
            out.skipped["excluded"] += 1
            return
        suffix, size = path.suffix.lower(), obj["Size"]
        out.count(suffix, size)
        if suffix not in self.suffixes:
            out.skipped["type not enabled"] += 1
        elif size > self.cfg.max_file_bytes:
            out.skipped["over size cap"] += 1
        elif obj.get("StorageClass") in _ARCHIVED:
            out.skipped["archived (Glacier)"] += 1
            out.held.add(rel)
        else:
            out.files[rel] = FileState(
                f"etag:{obj['ETag']}", obj["LastModified"].timestamp(), size)

    def fetch(self, rel_path: str, state: FileState, workdir: Path) -> Path:
        # Object keys are untrusted ("../../etc/x" is a legal key), so the
        # local name is a hash.  The suffix is kept: extraction dispatches on it.
        name = hashlib.sha256(rel_path.encode()).hexdigest()[:24]
        dest = workdir / (name + PurePosixPath(rel_path).suffix.lower())
        # IfMatch: if the object changed since the listing, fail now and pick
        # it up next run rather than store new content under the old version.
        resp = self.s3.get_object(
            Bucket=self.cfg.bucket, Key=self.cfg.prefix + rel_path,
            IfMatch=state.version.removeprefix("etag:"))
        with open(dest, "wb") as f:
            for chunk in resp["Body"].iter_chunks(1024 * 1024):
                f.write(chunk)
        return dest

    def source_path(self, rel_path: str) -> str:
        return f"s3://{self.cfg.bucket}/{self.cfg.prefix}{rel_path}"


def _matches(rel: str, pattern: str) -> bool:
    """fnmatch where '*' also crosses '/', and '**/x' matches a top-level x."""
    return fnmatchcase(rel, pattern) or (
        pattern.startswith("**/") and fnmatchcase(rel, pattern[3:]))
