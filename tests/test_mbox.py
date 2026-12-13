"""mbox ingest: exploding a mailbox and running it through the worker."""

import io
import mailbox
import os
from email.message import EmailMessage

from ingest.config import Tenant
from ingest.mbox import MboxSource, explode
from ingest.progress import Progress


def _msg(subject, body, *, mid, date="Wed, 05 Apr 2023 10:00:00 +0000", labels="Inbox",
         html=None, attach=()):
    m = EmailMessage()
    m["From"] = "Ed <ed@example.com>"
    m["To"] = "Bob <bob@example.com>"
    m["Subject"] = subject
    m["Date"] = date
    m["Message-ID"] = mid
    m["X-Gmail-Labels"] = labels
    m.set_content(body)
    if html:
        m.add_alternative(html, subtype="html")
    for name, data, maintype, subtype in attach:
        m.add_attachment(data, maintype=maintype, subtype=subtype, filename=name)
    return m


def _mbox(path, msgs):
    box = mailbox.mbox(str(path))
    for m in msgs:
        box.add(m)
    box.flush()
    box.close()
    return path


def _sample(tmp_path):
    return _mbox(tmp_path / "ed.mbox", [
        _msg("Quarterly numbers", "Here are the quarterly numbers for review.", mid="<1@x>",
             attach=[("notes.txt", b"Attachment notes with enough text in them.", "text", "plain"),
                     ("photo.jpg", b"\xff\xd8\xff", "image", "jpeg")]),
        _msg("Win a prize", "Spam body text that should not be ingested.", mid="<2@x>",
             labels="Spam"),
        _msg("Lunch / Friday?", "Want to grab lunch on Friday afternoon?", mid="<3@x>",
             date="Mon, 01 Jan 2024 09:00:00 -0500"),
        _msg("Quarterly numbers", "Here are the quarterly numbers for review.", mid="<1@x>"),
    ])


def test_explode_layout_and_idempotence(tmp_path):
    out = tmp_path / "files"
    stats = explode(_sample(tmp_path), out)
    assert stats["emails"] == 4 and stats["skipped spam/trash"] == 1
    assert stats["duplicates"] == 1 and stats["attachments"] == 2
    files = sorted(str(p.relative_to(out)) for p in out.rglob("*") if p.is_file())
    assert len(files) == 4
    q = next(p for p in out.rglob("2023-04-05 Quarterly numbers (*).md"))
    assert (q.parent / q.stem / "notes.txt").exists()
    assert (q.parent / q.stem / "photo.jpg").exists()
    text = q.read_text()
    assert "From: Ed <ed@example.com>" in text and "Attachments: notes.txt, photo.jpg" in text
    assert "quarterly numbers for review" in text
    assert any(f.startswith("2024/2024-01-01 Lunch Friday ") for f in files)
    mtimes = {p: p.stat().st_mtime for p in out.rglob("*") if p.is_file()}
    assert explode(_sample(tmp_path), out)["written files"] == 0
    assert mtimes == {p: p.stat().st_mtime for p in out.rglob("*") if p.is_file()}


def test_html_only_body(tmp_path):
    m = EmailMessage()
    m["Subject"], m["Message-ID"] = "Html", "<h@x>"
    m.set_content("<p>Hello <b>there</b> from an html only email</p>", subtype="html")
    out = tmp_path / "files"
    explode(_mbox(tmp_path / "h.mbox", [m]), out)
    md = next(out.rglob("*.md"))
    text = md.read_text()
    assert "Hello" in text and "<p>" not in text
    assert md.relative_to(out).parts[0] == "undated"


def test_mbox_run_uploads_emails_and_attachments(env, tmp_path):
    files = tmp_path / "files"
    explode(_sample(tmp_path), files)
    tenant = Tenant("mbox-ed", "ed/", None, inbox_dir=files)
    env.tenant = tenant
    stats = env.run(MboxSource(tenant), keep_missing=True,
                    progress=Progress(tmp_path / "p.json", stream=io.StringIO()))
    assert stats["uploaded"] == 3            # 2 emails + notes.txt; jpg not ingested
    objs = env.objects()
    assert all(k.startswith("ed/docs/") for k in objs)
    assert {m["source"] for _, m in objs.values()} == {"mbox"}
    assert all("email" in m["tags"] for _, m in objs.values())
