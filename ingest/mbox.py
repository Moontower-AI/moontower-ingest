"""
Ingest a mailbox export (.mbox, e.g. a Gmail Takeout "All mail" file) into
any S3-compatible bucket.

    worker.py mbox --mbox ed-email.mbox --dest s3://bucket[/path]

Output, under <path>/<name>/ (name defaults to the mbox file's stem):
    .mbox.json   run manifest (mbox file, options, last summary)
    source/      the exploded mailbox: one .md per email + its attachments
    docs/        enriched markdown, same keys/metadata as the tenant runs

Flow: explode the mbox into a local staging dir -> rclone copy staging to
source/ -> worker.run_source() on a synthetic tenant whose inbox is the
staging dir. Every email becomes one document (headers + body); attachments
go through the normal extractor (PDF with OCR, DOCX, XLSX, ...), each one a
document of its own next to its email. Other attachment types (images,
calendar invites, ...) land in source/ but are not ingested.

Staging layout, stable across re-runs so nothing is processed twice:
    2023/2023-04-05 Quarterly numbers (a1b2c3d4).md
    2023/2023-04-05 Quarterly numbers (a1b2c3d4)/Q1 report.pdf
The hash comes from the Message-ID (or the raw message when there is none).
A file is only rewritten when its content changed, and its mtime is the
email's date, so the worker's mtime-based change detection stays quiet.
"""

from __future__ import annotations

import email.parser
import email.policy
import email.utils
import hashlib
import logging
import mailbox
import os
import re
import shutil
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from .config import Tenant, inbox_root
from .extract import _html
from .oneoff import (Dest, OneoffError, S3Settings, find_rclone, mirror_source,
                     read_manifest, write_manifest)
from .sources import DriveSource

log = logging.getLogger("ingest.mbox")

MANIFEST = ".mbox.json"
SKIP_LABELS = {"spam", "trash"}
_MAX_SUBJECT = 80


class MboxSource(DriveSource):
    """The exploded mailbox. Same scan as a tenant inbox; docs are marked
    source=mbox in their metadata and tagged email."""

    upload_source = "mbox"
    tag = "email"


# -- names ----------------------------------------------------------------------

def _clean(s: str, max_bytes: int) -> str:
    s = re.sub(r"[/\\\x00-\x1f\x7f:*?\"<>|]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip(" .-")
    while len(s.encode()) > max_bytes:
        s = s[:-1]
    return s.strip(" .-")


def message_id_hash(msg, raw: bytes) -> str:
    mid = (msg.get("Message-ID") or "").strip()
    return hashlib.sha256(mid.encode() if mid else raw).hexdigest()[:8]


def message_date(msg) -> datetime | None:
    try:
        d = email.utils.parsedate_to_datetime(str(msg.get("Date", "")))
    except (TypeError, ValueError, IndexError):
        return None
    if d is None:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d


def message_stem(msg, raw: bytes) -> tuple[str, datetime | None]:
    """'2023/2023-04-05 Subject (a1b2c3d4)', and the email's date."""
    d = message_date(msg)
    subject = _clean(str(msg.get("Subject", "") or ""), _MAX_SUBJECT) or "(no subject)"
    day = d.strftime("%Y-%m-%d") if d else "undated"
    year = d.strftime("%Y") if d else "undated"
    return f"{year}/{day} {subject} ({message_id_hash(msg, raw)})", d


def labels(msg) -> list[str]:
    raw = str(msg.get("X-Gmail-Labels", "") or "")
    return [x.strip() for x in raw.split(",") if x.strip()]


# -- rendering ---------------------------------------------------------------------

def _part_text(part) -> str:
    try:
        return part.get_content()
    except Exception:
        payload = part.get_payload(decode=True) or b""
        return payload.decode(part.get_content_charset() or "utf-8", errors="replace")


def body_text(msg) -> str:
    """Plain-text body; HTML (tags stripped) when there is no text part."""
    plain = html = None
    for part in msg.walk():
        if part.is_multipart() or part.get_content_disposition() == "attachment":
            continue
        ctype = part.get_content_type()
        if ctype == "text/plain" and plain is None:
            plain = _part_text(part)
        elif ctype == "text/html" and html is None:
            html = _part_text(part)
    if plain and plain.strip():
        return plain
    if html:
        return _html(html)
    return plain or ""


def attachments(msg) -> list[tuple[str, bytes]]:
    """(safe file name, bytes) for every named attachment, names deduplicated."""
    out: list[tuple[str, bytes]] = []
    seen: Counter = Counter()
    for part in msg.walk():
        if part.is_multipart():
            continue
        name = part.get_filename()
        if not name:
            continue
        payload = part.get_payload(decode=True)
        if not payload:
            continue
        name = _clean(str(name), 150) or "attachment"
        seen[name.lower()] += 1
        if seen[name.lower()] > 1:
            p = Path(name)
            name = f"{p.stem} ({seen[name.lower()]}){p.suffix}"
        out.append((name, payload))
    return out


def render(msg, atts: list[tuple[str, bytes]]) -> str:
    subject = str(msg.get("Subject", "") or "").strip() or "(no subject)"
    lines = [f"# {subject}", ""]
    for header in ("From", "To", "Cc", "Date"):
        value = str(msg.get(header, "") or "").strip()
        if value:
            lines.append(f"{header}: {value}")
    if lbls := labels(msg):
        lines.append("Labels: " + ", ".join(lbls))
    if atts:
        lines.append("Attachments: " + ", ".join(name for name, _ in atts))
    lines += ["", body_text(msg).strip(), ""]
    return "\n".join(lines)


# -- explode ----------------------------------------------------------------------

def _write(path: Path, data: bytes, mtime: float | None, stats: Counter) -> None:
    """Write only if missing or different, then pin mtime to the email date."""
    if path.exists() and path.stat().st_size == len(data) and path.read_bytes() == data:
        stats["unchanged files"] += 1
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".part")
        tmp.write_bytes(data)
        tmp.replace(path)
        stats["written files"] += 1
    if mtime is not None and abs(path.stat().st_mtime - mtime) > 1:
        os.utime(path, (mtime, mtime))


def explode(mbox_path: Path, out_dir: Path, *, include_spam_trash: bool = False,
            progress=None) -> Counter:
    """Write one .md per email (+ attachments) under out_dir. Returns counts."""
    stats: Counter = Counter()
    box = mailbox.mbox(str(mbox_path), factory=None, create=False)
    seen: set[str] = set()
    parser = email.parser.BytesParser(policy=email.policy.default)
    for i, key in enumerate(box.iterkeys()):
        raw = box.get_bytes(key)
        try:
            msg = parser.parsebytes(raw)
        except Exception as e:
            log.warning("unparseable message #%d skipped: %s", i, e)
            stats["unparseable"] += 1
            continue
        stats["emails"] += 1
        if not include_spam_trash and SKIP_LABELS & {x.lower() for x in labels(msg)}:
            stats["skipped spam/trash"] += 1
            continue
        stem, d = message_stem(msg, raw)
        if stem in seen:
            stats["duplicates"] += 1
            continue
        seen.add(stem)
        mtime = d.timestamp() if d else None
        atts = attachments(msg)
        _write(out_dir / f"{stem}.md", render(msg, atts).encode(), mtime, stats)
        for name, data in atts:
            _write(out_dir / stem / name, data, mtime, stats)
            stats["attachments"] += 1
        if progress is not None and stats["emails"] % 500 == 0:
            progress.info("Explode", f"{stats['emails']} emails read")
    box.close()
    return stats


# -- the run -------------------------------------------------------------------------

def staging_dir(name: str) -> Path:
    return inbox_root() / "_mbox" / name


def run(args) -> int:
    """Entry point for `worker.py mbox`; args from argparse."""
    from worker import run_source       # worker.py imports us lazily: no cycle
    from . import blurbs
    from .kb_index import trigger_indexing
    from .oneoff import safe_dir_name
    from .pipeline import get_table
    from .progress import Progress
    from .uploader import SpacesUploader

    mbox_path = Path(args.mbox).expanduser().resolve()
    if not mbox_path.is_file():
        raise OneoffError(f"no mbox file at {mbox_path}")
    name = safe_dir_name(args.name or mbox_path.stem)
    dest = Dest.parse(args.dest)
    s3cfg = S3Settings.from_env(args.endpoint)
    s3 = s3cfg.client()
    rclone = find_rclone()

    run_dir = staging_dir(name)
    files_dir = run_dir / "files"
    run_dir.mkdir(parents=True, exist_ok=True)
    progress = Progress(run_dir / "progress.json", quiet=args.quiet)
    if progress.tty:
        logging.getLogger().setLevel(logging.WARNING)
        os.environ.setdefault("PIXELTABLE_VERBOSITY", "0")

    try:
        prefix = dest.prefix_for(name)
        previous = read_manifest(s3, dest.bucket, prefix)
        if previous is not None and previous.get("mbox_name") != name and not args.force:
            raise OneoffError(f"s3://{dest.bucket}/{prefix} belongs to another run "
                              f"({previous.get('mbox_name') or previous.get('drive_folder_id')}); "
                              "use --name or --force")
        if previous is None and not args.force and s3.list_objects_v2(
                Bucket=dest.bucket, Prefix=prefix, MaxKeys=1).get("KeyCount", 0):
            raise OneoffError(f"s3://{dest.bucket}/{prefix} exists and wasn't made by an "
                              "mbox run; use --name for another directory or --force")
        progress.info("Resolve", f"{mbox_path.name} -> s3://{dest.bucket}/{prefix}"
                      + ("  (re-run)" if previous else ""))

        progress.info("Explode", f"{mbox_path} -> {files_dir}")
        exploded = explode(mbox_path, files_dir, include_spam_trash=args.include_spam_trash,
                           progress=progress)
        progress.info("Explode", "done: " + ", ".join(f"{v} {k}" for k, v in exploded.items()))

        mirrored = mirror_source(rclone, files_dir, s3cfg, dest.bucket, prefix,
                                 keep_deleted=True, dry_run=args.dry_run, progress=progress)
        progress.info("Source", f"done: {mirrored.get('transfers', 0)} file(s) copied to source/"
                      + ("  (dry run)" if args.dry_run else ""))

        tenant = Tenant(slug=f"mbox-{name}", spaces_prefix=prefix,
                        kb_id=args.kb_id, inbox_dir=files_dir)
        uploader = SpacesUploader(bucket=dest.bucket, region=s3cfg.region, key=s3cfg.key,
                                  secret=s3cfg.secret, dry_run=args.dry_run,
                                  endpoint_url=s3cfg.endpoint)
        table = get_table()
        blurbs.set_section_hook(progress.section)
        try:
            stats = run_source(table, uploader, tenant, MboxSource(tenant),
                               keep_missing=True, progress=progress,
                               retry_skipped=args.retry_skipped)
        finally:
            blurbs.set_section_hook(None)
        progress.upload_done()
        if args.kb_id and not args.dry_run and stats["uploaded"]:
            trigger_indexing(args.kb_id)

        summary = {
            "emails": exploded["emails"],
            "skipped spam/trash": exploded["skipped spam/trash"],
            "attachments": exploded["attachments"],
            "processed": stats["new"] + stats["changed"],
            "docs uploaded": stats["uploaded"] - stats["unchanged"],
            "docs unchanged": stats["unchanged"],
            "skipped (no text)": stats["skipped"],
            "recovered by retry": stats["recovered"],
        }
        if not args.dry_run:
            write_manifest(s3, dest.bucket, prefix, {
                "mbox_name": name,
                "mbox_file": mbox_path.name,
                "created": (previous or {}).get("created") or _now(),
                "last_run": _now(),
                "options": {"include_spam_trash": args.include_spam_trash,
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
