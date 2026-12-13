"""
Spaces upload — byte-compatible with the Hub's SpacesStore conventions
(moontower-hub/storage.py), so get_document / list_documents / search
filters all work on worker-ingested docs with zero Hub changes:

  key       : {tenant.spaces_prefix}docs/{sha256[:8]}-{slug}.md
  metadata  : tenant, title, doc-type, source, tags, deleted
              (+ source-path: Drive-relative path or s3://bucket/key,
               worker-only, for traceability back to the original file)

source is "drive-sync" or "s3-sync" (the Hub writes "agent").
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import unicodedata

import boto3

log = logging.getLogger("ingest.uploader")


def _slugify(s: str, max_len: int = 60) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")
    return s[:max_len] or "untitled"


def _ascii(s: str, max_len: int = 512) -> str:
    """S3 user metadata must be ASCII; normalize rather than crash."""
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()[:max_len]


class SpacesUploader:
    def __init__(self, bucket: str, region: str, key: str, secret: str,
                 dry_run: bool = False, endpoint_url: str | None = None):
        self.bucket = bucket
        self.dry_run = dry_run
        self.last_unchanged = False   # set by upload(): identical object existed
        self.s3 = boto3.client(
            "s3",
            region_name=region,
            endpoint_url=endpoint_url or f"https://{region}.digitaloceanspaces.com",
            aws_access_key_id=key,
            aws_secret_access_key=secret,
        )

    @classmethod
    def from_env(cls, dry_run: bool = False) -> "SpacesUploader":
        return cls(
            bucket=os.environ["SPACES_BUCKET"],
            region=os.environ.get("SPACES_REGION", "nyc3"),
            key=os.environ["SPACES_KEY"],
            secret=os.environ["SPACES_SECRET"],
            dry_run=dry_run,
        )

    def upload(self, tenant, *, title: str, body: str, source_path: str,
               tags: list[str], source: str = "drive-sync",
               doc_type: str = "document") -> str:
        """Upload one enriched document; returns the object key (doc URI)."""
        self.last_unchanged = False
        digest = hashlib.sha256(body.encode()).hexdigest()[:8]
        doc_id = f"{digest}-{_slugify(title)}.md"
        key = f"{tenant.spaces_prefix}docs/{doc_id}"

        if self.dry_run:
            log.info("[dry-run] would upload %s (%d chars, tags=%s)",
                     key, len(body), tags)
            return key

        # Same-content dedupe, same trick as the Hub — but a tombstoned
        # object with identical content means the file came back (or is
        # being re-processed): fall through and re-put to restore it.
        try:
            head = self.s3.head_object(Bucket=self.bucket, Key=key)
            if head.get("Metadata", {}).get("deleted") != "true":
                log.info("unchanged, skipping: %s", key)
                self.last_unchanged = True
                return key
            log.info("restoring previously tombstoned doc: %s", key)
        except self.s3.exceptions.ClientError:
            pass

        self.s3.put_object(
            Bucket=self.bucket, Key=key,
            Body=body.encode(), ContentType="text/markdown",
            Metadata={
                "tenant": tenant.slug,
                "title": _ascii(title),
                "doc-type": doc_type,
                "source": source,
                "tags": _ascii(",".join(tags)),
                "deleted": "false",
                "source-path": _ascii(source_path),
            },
        )
        log.info("uploaded %s", key)
        return key

    def tombstone(self, key: str) -> None:
        """Soft-delete (deleted=true), mirroring the Hub's soft_delete —
        used when a file disappears from its source."""
        if self.dry_run:
            log.info("[dry-run] would tombstone %s", key)
            return
        try:
            old = self.s3.head_object(Bucket=self.bucket, Key=key)
        except self.s3.exceptions.ClientError:
            return  # already gone
        meta = dict(old.get("Metadata", {}))
        meta["deleted"] = "true"
        self.s3.copy_object(
            Bucket=self.bucket, Key=key,
            CopySource={"Bucket": self.bucket, "Key": key},
            Metadata=meta, MetadataDirective="REPLACE",
        )
        log.info("tombstoned %s", key)
