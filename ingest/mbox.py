"""
mbox extractor — Gmail backups (Google Takeout "Mail" export).

A Takeout mailbox is one huge file ("All mail Including Spam and
Trash.mbox", often many GB) holding every message. Uploading it as a
single document would be useless for retrieval and impossible to blurb,
so this extractor *explodes* it into one markdown document per Gmail
conversation (thread):

    inbox/<tenant>/Takeout/Mail/All mail.mbox
        └─ explode_mbox() ─▶ MBOX_CACHE_ROOT/<tenant>/<mbox rel path>/
                                 <thread-id>.md      (one per thread)
                                 manifest.json       (titles, labels, state)

The worker then feeds each thread file through the normal pipeline
(.md -> extraction is a read, blurbs, upload), so incremental state,
tombstones and dedupe all work per thread.

Streaming: the mbox is read line by line in binary; only one message is
held in memory at a time. Messages are spilled to a per-thread JSONL file
and each thread is assembled (sorted by date) at the end, so peak memory
is bounded by the largest single thread, not by the mailbox.

Incremental: re-exploding only happens when the mbox's size/mtime change.
A thread file is rewritten only when its rendered content changed, so its
mtime (what the worker keys change detection on) stays put otherwise —
a new Takeout export re-blurbs only the threads that actually changed.

Gmail specifics:
  X-GM-THRID      thread id (decimal). Fallback for non-Gmail mboxes:
                  the root of References / In-Reply-To / Message-ID.
  X-Gmail-Labels  comma-separated, may be quoted or RFC 2047-encoded.
                  Messages whose labels hit MBOX_SKIP_LABELS (default
                  Spam,Trash) are dropped; the rest become tags.
  From_ lines     "From <id>@xxx <date>"; body lines that were escaped
                  as ">From " (mboxrd) are unescaped.

MIME: text/plain is preferred, text/html is the fallback (tags stripped,
Gmail's quoted-reply block dropped). Quoted reply text is stripped from
plain bodies too — the quoted message is already in the thread. Attachments
are listed; PDF/DOCX/TXT/MD/HTML attachments up to
MBOX_ATTACHMENT_MAX_BYTES also get their text extracted inline.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email import policy
from email.header import decode_header, make_header
from email.message import EmailMessage
from email.parser import BytesParser
from email.utils import getaddresses, parsedate_to_datetime
from pathlib import Path
from typing import BinaryIO, Iterator

log = logging.getLogger("ingest.mbox")

# Bump when the rendered format changes: forces a re-explode (and so a
# re-blurb of every thread whose rendering actually changed).
EXTRACTOR_VERSION = 1

MBOX_SUFFIXES = {".mbox"}


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _skip_labels() -> set[str]:
    raw = os.environ.get("MBOX_SKIP_LABELS", "Spam,Trash")
    return {s.strip().lower() for s in raw.split(",") if s.strip()}


def cache_root() -> Path:
    return Path(os.environ.get("MBOX_CACHE_ROOT", "/var/lib/moontower-ingest/mbox-cache"))


# ---------------------------------------------------------------------------
# 1. Streaming mbox reader
# ---------------------------------------------------------------------------

# "From " separator: "From <sender> <asctime date>". Takeout writes
# "From 1789012345678901234@xxx Mon Jan 01 00:00:00 +0000 2024".
_FROM_LINE = re.compile(rb"^From \S+ .*\d{4}\s*$")
_ESCAPED_FROM = re.compile(rb"^>+From ")


def iter_raw_messages(fh: BinaryIO, max_message_bytes: int | None = None) -> Iterator[bytes]:
    """Yield raw RFC 822 bytes for each message in an mbox stream.

    A "From " line only starts a new message when it follows a blank line
    (or starts the file) and looks like a real From_ line — so an unescaped
    "From here on..." in a body doesn't split a message (mboxo files).

    Messages larger than max_message_bytes keep their headers and as much
    body as fits; the parser then sees a truncated MIME tree, which it
    tolerates (the tail attachment is lost, the text usually survives).
    """
    if max_message_bytes is None:
        max_message_bytes = _env_int("MBOX_MAX_MESSAGE_BYTES", 100 * 1024 * 1024)

    buf: list[bytes] = []
    size = 0
    truncated = False
    prev_blank = True
    started = False

    def flush() -> bytes | None:
        if not buf:
            return None
        data = b"".join(buf)
        # The blank line before the next From_ belongs to the separator.
        if data.endswith(b"\r\n\r\n"):
            data = data[:-2]
        elif data.endswith(b"\n\n"):
            data = data[:-1]
        return data

    for line in fh:
        if prev_blank and line.startswith(b"From ") and _FROM_LINE.match(line):
            if started:
                msg = flush()
                if msg is not None:
                    if truncated:
                        log.warning("message over %d bytes truncated", max_message_bytes)
                    yield msg
            buf, size, truncated, started = [], 0, False, True
            prev_blank = False
            continue
        if not started:
            # Leading garbage before the first From_ line — skip it.
            prev_blank = not line.strip()
            continue
        if _ESCAPED_FROM.match(line):
            line = line[1:]
        prev_blank = not line.strip()
        if size + len(line) > max_message_bytes:
            truncated = True
            continue
        buf.append(line)
        size += len(line)

    if started:
        msg = flush()
        if msg is not None:
            yield msg


# ---------------------------------------------------------------------------
# 2. Per-message parsing
# ---------------------------------------------------------------------------

@dataclass
class Attachment:
    filename: str
    content_type: str
    size: int
    text: str | None = None


@dataclass
class MailMessage:
    thread_id: str
    message_id: str
    subject: str
    sender: str
    to: str
    cc: str
    date: datetime | None
    labels: list[str]
    body: str
    attachments: list[Attachment] = field(default_factory=list)

    def to_json(self) -> str:
        return json.dumps({
            "thread_id": self.thread_id,
            "message_id": self.message_id,
            "subject": self.subject,
            "sender": self.sender,
            "to": self.to,
            "cc": self.cc,
            "date": self.date.isoformat() if self.date else None,
            "labels": self.labels,
            "body": self.body,
            "attachments": [a.__dict__ for a in self.attachments],
        })

    @classmethod
    def from_json(cls, s: str) -> "MailMessage":
        d = json.loads(s)
        d["date"] = datetime.fromisoformat(d["date"]) if d["date"] else None
        d["attachments"] = [Attachment(**a) for a in d["attachments"]]
        return cls(**d)


_PARSER = BytesParser(policy=policy.default)


def parse_message(raw: bytes, *, extract_attachments: bool = True) -> MailMessage | None:
    try:
        msg = _PARSER.parsebytes(raw)
    except Exception:
        log.exception("unparseable message skipped")
        return None

    labels = parse_gmail_labels(_header(msg, "X-Gmail-Labels"))
    message_id = _header(msg, "Message-ID").strip()
    return MailMessage(
        thread_id=_thread_id(msg, message_id),
        message_id=message_id,
        subject=_header(msg, "Subject").strip() or "(no subject)",
        sender=_addresses(msg, "From"),
        to=_addresses(msg, "To"),
        cc=_addresses(msg, "Cc"),
        date=_date(msg),
        labels=labels,
        body=_body(msg),
        attachments=_attachments(msg, extract_attachments),
    )


def _header(msg: EmailMessage, name: str) -> str:
    """Header as a decoded one-line str; never raises on bad encodings."""
    try:
        v = msg.get(name)
        s = "" if v is None else str(v)
    except Exception:
        return ""
    if "=?" in s:  # encoded-word the policy left alone (e.g. some X- headers)
        try:
            s = str(make_header(decode_header(s)))
        except Exception:
            pass
    return re.sub(r"\s*\r?\n\s*", " ", s)


def parse_gmail_labels(value: str) -> list[str]:
    """'Inbox,"Clients, Acme",Opened' -> ['Inbox', 'Clients, Acme', 'Opened']"""
    if not value:
        return []
    out: list[str] = []
    cur: list[str] = []
    in_quote = False
    for ch in value:
        if ch == '"':
            in_quote = not in_quote
        elif ch == "," and not in_quote:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    out.append("".join(cur))
    return [s.strip() for s in out if s.strip()]


def _thread_id(msg: EmailMessage, message_id: str) -> str:
    thrid = _header(msg, "X-GM-THRID").strip()
    if thrid:
        return thrid
    # Non-Gmail mbox: the oldest ancestor in References is the thread root.
    refs = re.findall(r"<[^>]+>", _header(msg, "References"))
    root = refs[0] if refs else _header(msg, "In-Reply-To").strip() or message_id
    if not root:
        root = _header(msg, "Subject") + _header(msg, "Date")
    return "h" + hashlib.sha256(root.encode()).hexdigest()[:16]


def _addresses(msg: EmailMessage, name: str) -> str:
    raw = _header(msg, name)
    if not raw:
        return ""
    try:
        pairs = getaddresses([raw])
    except Exception:
        return raw
    out = []
    for display, addr in pairs:
        if display and addr:
            out.append(f"{display} <{addr}>")
        elif addr or display:
            out.append(addr or display)
    return ", ".join(out)


def _date(msg: EmailMessage) -> datetime | None:
    raw = _header(msg, "Date")
    try:
        d = parsedate_to_datetime(raw)
    except Exception:
        return None
    if d is None:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc)


def _part_text(part: EmailMessage) -> str:
    try:
        return part.get_content()
    except Exception:
        payload = part.get_payload(decode=True) or b""
        charset = part.get_content_charset() or "utf-8"
        try:
            return payload.decode(charset, errors="replace")
        except LookupError:
            return payload.decode("utf-8", errors="replace")


def _body(msg: EmailMessage) -> str:
    try:
        part = msg.get_body(preferencelist=("plain", "html"))
    except Exception:
        part = None
    if part is None:
        return ""
    text = _part_text(part)
    if part.get_content_type() == "text/html":
        from .extract import _html

        text = _html(_strip_html_quote(text))
    else:
        text = strip_quoted_reply(text)
    return _tidy(text)


_GMAIL_QUOTE = re.compile(
    r'<(div|blockquote)[^>]*class="[^"]*gmail_quote[^"]*".*', re.IGNORECASE | re.DOTALL
)


def _strip_html_quote(html: str) -> str:
    return _GMAIL_QUOTE.sub("", html)


_WROTE = re.compile(r"^\s*(On .{4,300}wrote:|-{2,}\s*Original Message\s*-{2,})\s*$",
                    re.IGNORECASE)


def strip_quoted_reply(text: str) -> str:
    """Drop '>'-quoted lines and the 'On <date>, X wrote:' line that
    introduces them; cut at an Outlook '-----Original Message-----'.
    Earlier messages are already in the thread doc."""
    lines = text.replace("\r\n", "\n").split("\n")
    out: list[str] = []
    for i, line in enumerate(lines):
        if line.lstrip().startswith(">"):
            continue
        if _WROTE.match(line):
            if "original message" in line.lower():
                break
            rest = [ln for ln in lines[i + 1:] if ln.strip()]
            if not rest or rest[0].lstrip().startswith(">"):
                continue
        out.append(line)
    return "\n".join(out)


def _tidy(text: str) -> str:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


_ATTACH_TEXT_SUFFIXES = {".pdf", ".docx", ".md", ".markdown", ".txt", ".text", ".html", ".htm"}


def _attachments(msg: EmailMessage, extract: bool) -> list[Attachment]:
    out: list[Attachment] = []
    max_bytes = _env_int("MBOX_ATTACHMENT_MAX_BYTES", 10 * 1024 * 1024)
    try:
        parts = list(msg.iter_attachments())
    except Exception:
        return out
    for part in parts:
        # Nested messages/multiparts (forwarded mail) — recurse once.
        if part.is_multipart() and part.get_content_type() != "message/rfc822":
            out.extend(_attachments(part, extract))
            continue
        filename = part.get_filename()
        ctype = part.get_content_type()
        if not filename:
            # Inline images and calendar blobs without a name are noise.
            continue
        try:
            payload = part.get_payload(decode=True) or b""
        except Exception:
            payload = b""
        att = Attachment(filename=_one_line(filename), content_type=ctype, size=len(payload))
        suffix = Path(filename).suffix.lower()
        if extract and payload and suffix in _ATTACH_TEXT_SUFFIXES and len(payload) <= max_bytes:
            att.text = _attachment_text(payload, suffix)
        out.append(att)
    return out


def _one_line(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip()


def _attachment_text(payload: bytes, suffix: str) -> str | None:
    from .extract import extract_text

    with tempfile.TemporaryDirectory(prefix="mbox-att-") as d:
        p = Path(d) / f"attachment{suffix}"
        p.write_bytes(payload)
        return extract_text(str(p))


# ---------------------------------------------------------------------------
# 3. Thread rendering
# ---------------------------------------------------------------------------

_NOISE_LABELS = {"opened", "unread"}


def thread_labels(messages: list[MailMessage]) -> list[str]:
    seen: dict[str, None] = {}
    for m in messages:
        for lab in m.labels:
            if lab.lower() not in _NOISE_LABELS:
                seen.setdefault(lab, None)
    return list(seen)


def render_thread(messages: list[MailMessage], source_name: str = "") -> str:
    """Markdown for one thread, oldest message first. Each message is a
    '## ' heading so the sectionizer splits long threads per message."""
    messages = sorted(messages, key=_sort_key)
    first = messages[0]
    subject = _clean_subject(first.subject)
    participants: dict[str, None] = {}
    for m in messages:
        if m.sender:
            participants.setdefault(m.sender, None)
    dates = [m.date for m in messages if m.date]

    lines = [f"# {subject}", ""]
    lines.append(f"- Gmail thread: {first.thread_id}")
    labels = thread_labels(messages)
    if labels:
        lines.append(f"- Labels: {', '.join(labels)}")
    if participants:
        lines.append(f"- Participants: {', '.join(participants)}")
    span = ""
    if dates:
        a, b = _fmt_date(min(dates)), _fmt_date(max(dates))
        span = f" ({a})" if a == b else f" ({a} to {b})"
    lines.append(f"- Messages: {len(messages)}{span}")
    if source_name:
        lines.append(f"- Source: {source_name}")
    lines.append("")

    for m in messages:
        lines.append(f"## {_fmt_date(m.date) or 'undated'} — {m.sender or 'unknown sender'}")
        lines.append("")
        if m.to:
            lines.append(f"To: {m.to}  ")
        if m.cc:
            lines.append(f"Cc: {m.cc}  ")
        if _clean_subject(m.subject) != subject:
            lines.append(f"Subject: {m.subject}  ")
        if m.attachments:
            lines.append("Attachments: " + "; ".join(
                f"{a.filename} ({a.content_type}, {_fmt_size(a.size)})" for a in m.attachments
            ))
        lines.append("")
        lines.append(m.body or "(no text body)")
        lines.append("")
        for a in m.attachments:
            if a.text:
                lines.append(f"### Attachment: {a.filename}")
                lines.append("")
                lines.append(a.text)
                lines.append("")
    return "\n".join(lines).strip() + "\n"


_SUBJ_PREFIX = re.compile(r"^\s*((re|fwd?|aw|wg|sv)\s*(\[\d+\])?\s*:\s*)+", re.IGNORECASE)


def _clean_subject(s: str) -> str:
    return _SUBJ_PREFIX.sub("", s).strip() or s.strip() or "(no subject)"


def _sort_key(m: MailMessage):
    return (m.date is None, m.date or datetime.min.replace(tzinfo=timezone.utc), m.message_id)


def _fmt_date(d: datetime | None) -> str:
    return d.strftime("%Y-%m-%d %H:%M UTC") if d else ""


def _fmt_size(n: int) -> str:
    for unit in ("B", "KB", "MB"):
        if n < 1024:
            return f"{n:.0f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


# ---------------------------------------------------------------------------
# 4. Explode: mbox -> one .md per thread, incremental
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ThreadDoc:
    path: Path          # the rendered thread .md in the cache
    thread_id: str
    title: str
    labels: tuple[str, ...]


def _safe_name(thread_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]", "_", thread_id)[:80]


def explode_mbox(mbox_path: Path, out_dir: Path) -> list[ThreadDoc]:
    """Render mbox_path into out_dir/<thread>.md files (one per thread) and
    return them. A no-op (manifest read) when the mbox hasn't changed."""
    out_dir.mkdir(parents=True, exist_ok=True)
    st = mbox_path.stat()
    state = {"size": st.st_size, "mtime_ns": st.st_mtime_ns, "version": EXTRACTOR_VERSION,
             "skip_labels": sorted(_skip_labels())}
    manifest_path = out_dir / "manifest.json"

    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text())
            if manifest.get("state") == state:
                docs = [_doc_from_manifest(out_dir, t) for t in manifest["threads"]]
                if all(d.path.exists() for d in docs):
                    return docs
        except Exception:
            log.warning("unreadable manifest, re-exploding: %s", manifest_path)

    log.info("exploding mbox %s (%.1f MB) — streams once, may take a while",
             mbox_path.name, st.st_size / 1e6)
    spill = Path(tempfile.mkdtemp(prefix=".spill-", dir=out_dir))
    skip = _skip_labels()
    counts = {"messages": 0, "skipped": 0, "unparseable": 0}
    try:
        with mbox_path.open("rb") as fh:
            for raw in iter_raw_messages(fh):
                m = parse_message(raw)
                if m is None:
                    counts["unparseable"] += 1
                    continue
                if skip and any(lab.lower() in skip for lab in m.labels):
                    counts["skipped"] += 1
                    continue
                counts["messages"] += 1
                with (spill / f"{_safe_name(m.thread_id)}.jsonl").open("a") as f:
                    f.write(m.to_json() + "\n")

        docs: list[ThreadDoc] = []
        keep: set[str] = {"manifest.json"}
        for part in sorted(spill.glob("*.jsonl")):
            with part.open() as f:
                msgs = [MailMessage.from_json(line) for line in f if line.strip()]
            if not msgs:
                continue
            text = render_thread(msgs, source_name=mbox_path.name)
            name = part.stem + ".md"
            target = out_dir / name
            # Only rewrite on real change, so the worker's mtime check sees
            # untouched threads as unchanged (no re-blurb).
            if not target.exists() or target.read_text() != text:
                target.write_text(text)
            keep.add(name)
            msgs.sort(key=_sort_key)
            docs.append(ThreadDoc(target, msgs[0].thread_id, _clean_subject(msgs[0].subject),
                                  tuple(thread_labels(msgs))))
    finally:
        shutil.rmtree(spill, ignore_errors=True)

    # Threads that vanished from the export (deleted mail) -> drop the file;
    # the worker then tombstones the uploaded doc.
    for p in out_dir.iterdir():
        if p.is_file() and p.name not in keep:
            p.unlink()

    manifest_path.write_text(json.dumps({
        "state": state,
        "counts": counts,
        "threads": [{"file": d.path.name, "thread_id": d.thread_id, "title": d.title,
                     "labels": list(d.labels)} for d in docs],
    }, indent=1))
    log.info("mbox %s: %d threads from %d messages (%d skipped by label, %d unparseable)",
             mbox_path.name, len(docs), counts["messages"], counts["skipped"],
             counts["unparseable"])
    return docs


def cached_threads(out_dir: Path) -> list[ThreadDoc]:
    """Threads from the last successful explode (empty if none)."""
    try:
        manifest = json.loads((out_dir / "manifest.json").read_text())
    except Exception:
        return []
    docs = [_doc_from_manifest(out_dir, t) for t in manifest.get("threads", [])]
    return [d for d in docs if d.path.exists()]


def _doc_from_manifest(out_dir: Path, t: dict) -> ThreadDoc:
    return ThreadDoc(out_dir / t["file"], t["thread_id"], t["title"], tuple(t["labels"]))


def tags_for_thread(labels: tuple[str, ...] | list[str], max_labels: int = 8) -> list[str]:
    """'gmail' + 'email' + slugged labels: lets search filter by label."""
    tags = ["gmail", "email"]
    for lab in labels:
        slug = re.sub(r"[^a-z0-9]+", "-", lab.lower()).strip("-")[:40]
        if slug and slug not in tags:
            tags.append(slug)
        if len(tags) >= 2 + max_labels:
            break
    return tags
