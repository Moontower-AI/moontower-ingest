"""
Configuration for the ingestion worker.

Reuses the Hub's tenants.json (TENANTS_FILE) as the single source of truth
so the worker and the MCP server can never disagree about prefixes/KB ids.
Hub format:  { "<keycloak-client-id>": {"slug": ..., "spaces_prefix": ..., "kb_id": ...}, ... }
The worker indexes tenants by slug (the client_id is irrelevant here).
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

# Skip anything bigger than this (bytes) — protects the droplet from a
# stray 2 GB video that rclone pulled down before Whisper support lands.
MAX_FILE_BYTES = int(os.environ.get("MAX_FILE_BYTES", 50 * 1024 * 1024))
