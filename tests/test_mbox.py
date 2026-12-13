"""Tests for the Gmail/Takeout mbox extractor (ingest/mbox.py).

Fixtures are built in-process with the stdlib email package and written
in Takeout's layout (From_ lines with "<thrid>@xxx", X-GM-THRID,
X-Gmail-Labels), so no binary fixtures live in the repo.
"""

from __future__ import annotations

import io
import json
import os
import sys
import types
from email.message import EmailMessage
from pathlib import Path

import pytest

from ingest import mbox


# ---------------------------------------------------------------------------
# fixture helpers
# ---------------------------------------------------------------------------

def make_msg(*, thrid="1789000000000000001", subject="Quarterly review", sender="Alice <alice@acme.com>",
             to="Bob <bob@example.com>", date="Mon, 01 Jan 2024 10:00:00 +0000",
             labels="Inbox,Opened", body="Hello Bob,\n\nNumbers attached.\n", html=None,
             msgid=None, attachments=(), extra_headers=()) -> EmailMessage:
    m = EmailMessage()
    m["X-GM-THRID"] = thrid
    m["X-Gmail-Labels"] = labels
    m["From"] = sender
    m["To"] = to
    m["Subject"] = subject
    m["Date"] = date
    m["Message-ID"] = msgid or f"<{abs(hash((subject, date, sender)))}@mail.example>"
    for k, v in extra_headers:
        m[k] = v
    if body is not None:
        m.set_content(body)
    if html is not None:
        if body is None:
            m.set_content(html, subtype="html")
        else:
            m.add_alternative(html, subtype="html")
    for filename, data, maintype, subtype in attachments:
        m.add_attachment(data, maintype=maintype, subtype=subtype, filename=filename)
    return m


def to_mbox(messages, crlf=False) -> bytes:
    out = []
    for m in messages:
        thrid = m.get("X-GM-THRID", "0")
        raw = m.as_bytes()
        lines = raw.splitlines(keepends=True)
        # mboxrd escaping, as Takeout writes it
        lines = [b">" + ln if ln.lstrip(b">").startswith(b"From ") else ln for ln in lines]
        body = b"".join(lines)
        if not body.endswith(b"\n"):
            body += b"\n"
        out.append(f"From {thrid}@xxx Mon Jan 01 00:00:00 +0000 2024\n".encode() + body + b"\n")
    data = b"".join(out)
    if crlf:
        data = data.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
    return data


# ---------------------------------------------------------------------------
# streaming reader
# ---------------------------------------------------------------------------

def test_iter_raw_messages_splits_and_unescapes():
    data = to_mbox([
        make_msg(body="line one\n\nFrom the desk of Alice\nbye\n"),
        make_msg(subject="Second", body="two\n"),
    ])
    assert b">From the desk" in data  # escaped on disk
    raws = list(mbox.iter_raw_messages(io.BytesIO(data)))
    assert len(raws) == 2
    first = mbox.parse_message(raws[0])
    assert "From the desk of Alice" in first.body
    assert ">From" not in first.body


def test_unescaped_from_in_body_does_not_split():
    # mboxo writers leave body "From " lines alone; they don't look like a
    # From_ separator (no trailing year), so they must not split.
    data = (b"From 1@xxx Mon Jan 01 00:00:00 +0000 2024\n"
            b"Subject: a\nX-GM-THRID: 1\n\nhello\n\nFrom here on we go\n\n"
            b"From 2@xxx Tue Jan 02 00:00:00 +0000 2024\n"
            b"Subject: b\nX-GM-THRID: 2\n\nbye\n")
    raws = list(mbox.iter_raw_messages(io.BytesIO(data)))
    assert len(raws) == 2
    assert b"From here on we go" in raws[0]


def test_crlf_mbox():
    data = to_mbox([make_msg(), make_msg(subject="Two")], crlf=True)
    msgs = [mbox.parse_message(r) for r in mbox.iter_raw_messages(io.BytesIO(data))]
    assert [m.subject for m in msgs] == ["Quarterly review", "Two"]
    assert "Numbers attached." in msgs[0].body


def test_reader_is_lazy():
    data = to_mbox([make_msg(subject=f"m{i}") for i in range(500)])

    class Counting:
        lines_read = 0

        def __init__(self, data):
            self._buf = io.BytesIO(data)

        def __iter__(self):
            for line in self._buf:
                Counting.lines_read += 1
                yield line

    fh = Counting(data)
    total = data.count(b"\n")
    it = mbox.iter_raw_messages(fh)
    next(it)
    assert Counting.lines_read < total / 100


def test_oversized_message_truncated_but_headers_kept():
    big = make_msg(attachments=[("big.bin", os.urandom(200_000), "application", "octet-stream")])
    raws = list(mbox.iter_raw_messages(io.BytesIO(to_mbox([big, make_msg(subject="next")])),
                                       max_message_bytes=50_000))
    assert len(raws) == 2
    assert len(raws[0]) <= 50_000
    m = mbox.parse_message(raws[0])
    assert m.subject == "Quarterly review"
    assert mbox.parse_message(raws[1]).subject == "next"


# ---------------------------------------------------------------------------
# message parsing
# ---------------------------------------------------------------------------

def test_parse_gmail_labels():
    assert mbox.parse_gmail_labels('Inbox,"Clients, Acme",Category Updates,Opened') == [
        "Inbox", "Clients, Acme", "Category Updates", "Opened"]
    assert mbox.parse_gmail_labels("") == []


def test_encoded_label_header_decoded():
    raw = (b"X-GM-THRID: 5\nX-Gmail-Labels: Inbox,=?UTF-8?Q?Proyecto_Espa=C3=B1a?=\n"
           b"Subject: hola\n\nbody\n")
    m = mbox.parse_message(raw)
    assert m.labels == ["Inbox", "Proyecto España"]


def test_parse_prefers_plain_and_strips_quotes():
    body = ("Sounds good, see you then.\n\n"
            "On Mon, Jan 1, 2024 at 10:00 AM Alice <alice@acme.com> wrote:\n"
            "> Lunch tomorrow?\n> -- A\n")
    m = mbox.parse_message(make_msg(body=body, html="<p>Sounds good</p>").as_bytes())
    assert m.body == "Sounds good, see you then."
    assert m.thread_id == "1789000000000000001"
    assert m.labels == ["Inbox", "Opened"]
    assert m.sender == "Alice <alice@acme.com>"
    assert m.date.isoformat() == "2024-01-01T10:00:00+00:00"


def test_html_only_body_and_gmail_quote_dropped():
    html = ('<div dir="ltr"><p>Approved &amp; signed.</p></div>'
            '<div class="gmail_quote"><p>Older quoted message</p></div>')
    m = mbox.parse_message(make_msg(body=None, html=html).as_bytes())
    assert "Approved & signed." in m.body
    assert "Older quoted" not in m.body


def test_attachments_listed_and_text_extracted():
    m = mbox.parse_message(make_msg(attachments=[
        ("notes.txt", b"Contract value is 42,000 USD for the pilot.", "text", "plain"),
        ("logo.png", b"\x89PNG....", "image", "png"),
    ]).as_bytes())
    names = {a.filename: a for a in m.attachments}
    assert set(names) == {"notes.txt", "logo.png"}
    assert "42,000 USD" in names["notes.txt"].text
    assert names["logo.png"].text is None
    assert names["logo.png"].size == 8


def test_bad_charset_does_not_crash():
    raw = (b"X-GM-THRID: 9\nSubject: x\nContent-Type: text/plain; charset=x-unknown-cs\n\n"
           b"caf\xe9 au lait\n")
    m = mbox.parse_message(raw)
    assert "caf" in m.body


def test_thread_id_fallback_without_gmail_headers():
    root = b"Message-ID: <root@x>\nSubject: hi\n\na\n"
    reply = b"Message-ID: <r1@x>\nIn-Reply-To: <root@x>\nReferences: <root@x>\nSubject: Re: hi\n\nb\n"
    a, b = mbox.parse_message(root), mbox.parse_message(reply)
    assert a.thread_id == b.thread_id
    assert a.thread_id.startswith("h")


# ---------------------------------------------------------------------------
# explode (mbox -> per-thread docs)
# ---------------------------------------------------------------------------

def _sample_mbox(path: Path, extra=()):
    msgs = [
        # out of order on purpose: reply first
        make_msg(subject="Re: Quarterly review", sender="Bob <bob@example.com>",
                 to="Alice <alice@acme.com>", date="Tue, 02 Jan 2024 09:00:00 +0000",
                 labels="Sent", body="Thanks, looks great.\n"),
        make_msg(attachments=[("q4.txt", b"Q4 revenue grew 18 percent.", "text", "plain")]),
        make_msg(thrid="1789000000000000002", subject="Lunch", labels='Inbox,"Clients, Acme"',
                 body="Lunch on Friday?\n"),
        make_msg(thrid="1789000000000000003", subject="WIN A PRIZE", labels="Spam",
                 body="click here\n"),
        *extra,
    ]
    path.write_bytes(to_mbox(msgs))


def test_explode_groups_threads_and_skips_spam(tmp_path):
    src = tmp_path / "All mail Including Spam and Trash.mbox"
    _sample_mbox(src)
    out = tmp_path / "cache"
    docs = mbox.explode_mbox(src, out)

    by_id = {d.thread_id: d for d in docs}
    assert set(by_id) == {"1789000000000000001", "1789000000000000002"}  # spam dropped

    q = by_id["1789000000000000001"]
    assert q.title == "Quarterly review"
    assert q.labels == ("Inbox", "Sent")
    text = q.path.read_text()
    assert text.startswith("# Quarterly review\n")
    assert "- Messages: 2 (2024-01-01 10:00 UTC to 2024-01-02 09:00 UTC)" in text
    # chronological order despite mbox order
    assert text.index("Numbers attached.") < text.index("Thanks, looks great.")
    assert "### Attachment: q4.txt" in text and "18 percent" in text
    assert "## 2024-01-01 10:00 UTC — Alice <alice@acme.com>" in text

    lunch = by_id["1789000000000000002"]
    assert mbox.tags_for_thread(lunch.labels) == ["gmail", "email", "inbox", "clients-acme"]

    manifest = json.loads((out / "manifest.json").read_text())
    assert manifest["counts"] == {"messages": 3, "skipped": 1, "unparseable": 0}
    assert not list(out.glob(".spill-*"))


def test_explode_is_incremental(tmp_path):
    src = tmp_path / "mail.mbox"
    _sample_mbox(src)
    out = tmp_path / "cache"
    docs = mbox.explode_mbox(src, out)
    mtimes = {d.path.name: d.path.stat().st_mtime_ns for d in docs}

    # Unchanged mbox: manifest short-circuit, nothing rewritten.
    again = mbox.explode_mbox(src, out)
    assert {d.path.name: d.path.stat().st_mtime_ns for d in again} == mtimes

    # New export: one new reply in thread 2, thread 1 untouched.
    os.utime(src, ns=(1, 1))
    _sample_mbox(src, extra=[make_msg(thrid="1789000000000000002", subject="Re: Lunch",
                                      date="Wed, 03 Jan 2024 12:00:00 +0000",
                                      body="Friday works.\n")])
    third = {d.path.name: d for d in mbox.explode_mbox(src, out)}
    assert third["1789000000000000001.md"].path.stat().st_mtime_ns == mtimes["1789000000000000001.md"]
    assert "Friday works." in third["1789000000000000002.md"].path.read_text()


def test_explode_removes_deleted_threads(tmp_path):
    src = tmp_path / "mail.mbox"
    _sample_mbox(src)
    out = tmp_path / "cache"
    mbox.explode_mbox(src, out)
    src.write_bytes(to_mbox([make_msg(thrid="1789000000000000002", subject="Lunch")]))
    docs = mbox.explode_mbox(src, out)
    assert [d.path.name for d in docs] == ["1789000000000000002.md"]
    assert sorted(p.name for p in out.iterdir()) == ["1789000000000000002.md", "manifest.json"]


def test_rendered_thread_goes_through_extract_text(tmp_path):
    from ingest.extract import extract_text

    src = tmp_path / "mail.mbox"
    _sample_mbox(src)
    doc = mbox.explode_mbox(src, tmp_path / "cache")[0]
    assert "Quarterly review" in extract_text(str(doc.path))


# ---------------------------------------------------------------------------
# worker integration
# ---------------------------------------------------------------------------

@pytest.fixture
def worker_module(monkeypatch):
    # worker imports the Spaces uploader (boto3); stub it if not installed.
    if "boto3" not in sys.modules:
        try:
            import boto3  # noqa: F401
        except ImportError:
            monkeypatch.setitem(sys.modules, "boto3", types.ModuleType("boto3"))
    import worker
    return worker


def test_scan_inbox_explodes_mbox(tmp_path, monkeypatch, worker_module):
    from ingest.config import Tenant

    monkeypatch.setenv("INBOX_ROOT", str(tmp_path / "inbox"))
    monkeypatch.setenv("MBOX_CACHE_ROOT", str(tmp_path / "mbox-cache"))
    tenant = Tenant(slug="acme", spaces_prefix="acme/", kb_id=None)
    mail_dir = tenant.inbox / "Takeout" / "Mail"
    mail_dir.mkdir(parents=True)
    _sample_mbox(mail_dir / "All mail.mbox")
    (tenant.inbox / "notes.md").write_text("# Notes\n\nSome plain notes here.\n")

    found = worker_module.scan_inbox(tenant)
    key = "Takeout/Mail/All mail.mbox/1789000000000000001.md"
    assert set(found) == {
        "notes.md", key, "Takeout/Mail/All mail.mbox/1789000000000000002.md"}
    src = found[key]
    assert src.title == "Quarterly review"
    assert src.doc_type == "email-thread"
    assert src.tags == ["gmail", "email", "inbox", "sent"]
    assert Path(src.abs_path).is_relative_to(tmp_path / "mbox-cache" / "acme")
    assert found["notes.md"].doc_type == "document"


def test_scan_inbox_keeps_last_good_state_on_failure(tmp_path, monkeypatch, worker_module):
    from ingest.config import Tenant

    monkeypatch.setenv("INBOX_ROOT", str(tmp_path / "inbox"))
    monkeypatch.setenv("MBOX_CACHE_ROOT", str(tmp_path / "mbox-cache"))
    tenant = Tenant(slug="acme", spaces_prefix="acme/", kb_id=None)
    tenant.inbox.mkdir(parents=True)
    _sample_mbox(tenant.inbox / "mail.mbox")
    first = worker_module.scan_inbox(tenant)

    def boom(*a, **k):
        raise RuntimeError("disk on fire")

    monkeypatch.setattr(mbox, "explode_mbox", boom)
    assert set(worker_module.scan_inbox(tenant)) == set(first)
