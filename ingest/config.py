"""
Configuration for the ingestion worker.

Reuses the Hub's tenants.json (TENANTS_FILE) as the single source of truth
so the worker and the MCP server can never disagree about prefixes/KB ids.
Hub format:  { "<keycloak-client-id>": {"slug": ..., "spaces_prefix": ..., "kb_id": ...}, ... }
The worker indexes tenants by slug (the client_id is irrelevant here).

S3 sources live in a separate, worker-only file (SOURCES_FILE), keyed by slug.
It holds credential profile NAMES; the keys stay in the file that
AWS_SHARED_CREDENTIALS_FILE points at (boto3 uses it for Spaces too).
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Tenant:
    slug: str
    spaces_prefix: str
    kb_id: str | None
    # One-off runs point the tenant at their own staging dir instead of
    # INBOX_ROOT/<slug> (see ingest/oneoff.py).
    inbox_dir: Path | None = None

    @property
    def inbox(self) -> Path:
        if self.inbox_dir is not None:
            return self.inbox_dir
        return inbox_root() / self.slug


def inbox_root() -> Path:
    return Path(os.environ.get("INBOX_ROOT", "/var/lib/moontower-ingest/inbox"))


def load_tenants() -> dict[str, Tenant]:
    """slug -> Tenant, from the Hub's tenants.json."""
    path = os.environ.get("TENANTS_FILE", "tenants.json")
    with open(path) as f:
        raw = json.load(f)
    out: dict[str, Tenant] = {}
    for _client_id, cfg in raw.items():
        t = Tenant(
            slug=cfg["slug"],
            spaces_prefix=cfg["spaces_prefix"],
            kb_id=cfg.get("kb_id"),
        )
        out[t.slug] = t
    return out


# File types the extractor understands.  Video/audio (Whisper) is the
# planned next pass — see README "Later passes".
SUPPORTED_SUFFIXES = {
    ".pdf", ".docx", ".xlsx", ".md", ".markdown", ".txt", ".text", ".html", ".htm",
}

STRUCTURED_SUFFIXES = {".csv", ".tsv", ".json", ".jsonl", ".ndjson", ".parquet", ".log"}

# Skip anything bigger than this (bytes) — protects the droplet from a
# stray 2 GB video that rclone pulled down before Whisper support lands.
MAX_FILE_BYTES = int(os.environ.get("MAX_FILE_BYTES", 50 * 1024 * 1024))


# Opt-in groups for S3 sources ("types" in sources.json). Drive always uses
# SUPPORTED_SUFFIXES, so adding a group here never changes Drive behaviour.
TYPE_GROUPS: dict[str, set[str]] = {
    "documents": SUPPORTED_SUFFIXES,
    "structured": STRUCTURED_SUFFIXES,
}


class ConfigError(ValueError):
    """sources.json is present but unusable."""


@dataclass(frozen=True)
class S3SourceConfig:
    name: str
    bucket: str
    prefix: str = ""
    region: str | None = None
    profile: str | None = None
    endpoint_url: str | None = None
    types: tuple[str, ...] = ("documents",)
    include: tuple[str, ...] = ()       # empty = everything under prefix
    exclude: tuple[str, ...] = ()
    max_file_bytes: int = MAX_FILE_BYTES

    @property
    def id(self) -> str:
        return f"s3:{self.name}"


_S3_KEYS = {"name", "type", "bucket", "prefix", "region", "profile",
            "endpoint_url", "types", "include", "exclude", "max_file_mb"}


def load_s3_sources(tenants: dict[str, Tenant]) -> dict[str, list[S3SourceConfig]]:
    """slug -> S3 sources, from SOURCES_FILE. No file means Drive only.

    Pass ALL tenants: an unknown slug is an error, not something to skip.
    """
    explicit = os.environ.get("SOURCES_FILE")
    path = Path(explicit or "sources.json")
    if not path.exists():
        if explicit:
            raise ConfigError(f"SOURCES_FILE {path} does not exist")
        return {}
    try:
        raw = json.loads(path.read_text())
    except ValueError as e:
        raise ConfigError(f"{path}: invalid JSON: {e}") from e
    if not isinstance(raw, dict):
        raise ConfigError(f"{path}: expected an object keyed by tenant slug")

    out: dict[str, list[S3SourceConfig]] = {}
    for slug, entries in raw.items():
        if slug not in tenants:
            raise ConfigError(f"{path}: unknown tenant slug {slug!r}")
        if not isinstance(entries, list):
            raise ConfigError(f"{path}: {slug!r} must be a list of sources")
        sources = [_parse_s3(entry, f"{path}: {slug}[{i}]")
                   for i, entry in enumerate(entries)]
        names = [s.name for s in sources]
        if len(set(names)) != len(names):
            raise ConfigError(f"{path}: duplicate source name under {slug!r}")
        out[slug] = sources
    return out


def _parse_s3(entry, where: str) -> S3SourceConfig:
    if not isinstance(entry, dict):
        raise ConfigError(f"{where}: expected an object")
    if entry.get("type") not in ("spaces", "s3"):
        raise ConfigError(f"{where}: type must be 'spaces' or 's3'")
    # A typo such as "excludes" would otherwise silently ingest too much.
    if unknown := set(entry) - _S3_KEYS:
        raise ConfigError(f"{where}: unknown keys {sorted(unknown)}")
    for key in ("name", "bucket"):
        if not isinstance(entry.get(key), str) or not entry[key]:
            raise ConfigError(f"{where}: {key!r} is required")
    if entry["bucket"] == os.environ.get("SPACES_BUCKET"):
        raise ConfigError(f"{where}: bucket is SPACES_BUCKET, the worker would "
                          "ingest its own output")
    region, endpoint_url = entry.get("region"), entry.get("endpoint_url")
    if entry["type"] == "spaces":
        # Derived, so a forgotten endpoint cannot send Spaces keys to AWS.
        if not isinstance(region, str) or not region:
            raise ConfigError(f"{where}: 'region' is required for spaces (e.g. nyc3)")
        if endpoint_url:
            raise ConfigError(f"{where}: endpoint_url is set automatically for spaces")
        endpoint_url = f"https://{region}.digitaloceanspaces.com"
    for key in ("types", "include", "exclude"):
        value = entry.get(key, [])
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise ConfigError(f"{where}: {key!r} must be a list of strings")
    types = tuple(entry.get("types", ["documents"]))
    if not types or (set(types) - set(TYPE_GROUPS)):
        raise ConfigError(f"{where}: types must be chosen from {sorted(TYPE_GROUPS)}")
    max_mb = entry.get("max_file_mb")
    if max_mb is not None and (isinstance(max_mb, bool)
                               or not isinstance(max_mb, (int, float)) or max_mb <= 0):
        raise ConfigError(f"{where}: max_file_mb must be a positive number")
    # Trailing slash matters: prefix "shared" would also match "shared-old/".
    prefix = (entry.get("prefix") or "").strip("/")
    return S3SourceConfig(
        name=entry["name"],
        bucket=entry["bucket"],
        prefix=f"{prefix}/" if prefix else "",
        region=region,
        profile=entry.get("profile"),
        endpoint_url=endpoint_url,
        types=types,
        include=tuple(entry.get("include", [])),
        exclude=tuple(entry.get("exclude", [])),
        max_file_bytes=int(max_mb * 1024 * 1024) if max_mb else MAX_FILE_BYTES,
    )
