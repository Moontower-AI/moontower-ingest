"""
Text extraction — the "multimodal extraction" stage, v1 scope: text documents.

PDF   -> pypdf (no OCR yet: a scanned/image-only PDF extracts to almost
         nothing and is skipped with a warning; OCR is a "Later pass")
DOCX  -> python-docx (paragraphs + tables). Google Docs arrive as .docx
         because rclone exports them that way by default.
MD/TXT-> read as-is
HTML  -> stdlib parser, tags stripped
MBOX  -> not here: a Gmail Takeout mailbox is exploded into one .md per
         thread by ingest/mbox.py before it reaches this function

Returns None for unsupported/empty/failed files; the pipeline logs and skips.
"""

from __future__ import annotations

import logging
import re
from html.parser import HTMLParser
from pathlib import Path

log = logging.getLogger("ingest.extract")


def extract_text(path: str) -> str | None:
    p = Path(path)
    suffix = p.suffix.lower()
    try:
        if suffix == ".pdf":
            text = _pdf(p)
        elif suffix == ".docx":
            text = _docx(p)
        elif suffix in (".md", ".markdown", ".txt", ".text"):
            text = p.read_text(errors="replace")
        elif suffix in (".html", ".htm"):
            text = _html(p.read_text(errors="replace"))
        else:
            log.info("unsupported type, skipping: %s", p.name)
            return None
    except Exception:
        log.exception("extraction failed: %s", p)
        return None

    text = _normalize(text)
    if len(text) < 20:
        # Image-only PDF or genuinely empty file.
        log.warning("no extractable text (scanned doc? OCR is a later pass): %s", p.name)
        return None
    return text


def _pdf(p: Path) -> str:
    from pypdf import PdfReader

    reader = PdfReader(str(p))
    return "\n\n".join((page.extract_text() or "") for page in reader.pages)


def _docx(p: Path) -> str:
    import docx

    d = docx.Document(str(p))
    parts: list[str] = []
    for para in d.paragraphs:
        if para.text.strip():
            # Preserve heading structure so the sectionizer can use it.
            style = (para.style.name or "").lower() if para.style else ""
            m = re.match(r"heading (\d)", style)
            if m:
                parts.append("#" * int(m.group(1)) + " " + para.text.strip())
            else:
                parts.append(para.text.strip())
    for table in d.tables:
        for row in table.rows:
            cells = [c.text.strip() for c in row.cells]
            if any(cells):
                parts.append(" | ".join(cells))
    return "\n\n".join(parts)


class _HTMLText(HTMLParser):
    _SKIP = {"script", "style", "head", "nav"}

    def __init__(self) -> None:
        super().__init__()
        self.chunks: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag in self._SKIP:
            self._skip_depth += 1

    def handle_endtag(self, tag):
        if tag in self._SKIP and self._skip_depth:
            self._skip_depth -= 1
        if tag in ("p", "div", "br", "li", "tr", "h1", "h2", "h3", "h4"):
            self.chunks.append("\n")

    def handle_data(self, data):
        if not self._skip_depth and data.strip():
            self.chunks.append(data)


def _html(markup: str) -> str:
    parser = _HTMLText()
    parser.feed(markup)
    return "".join(parser.chunks)


def _normalize(text: str) -> str:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def title_from_path(rel_path: str) -> str:
    """'Contracts/Acme MSA v3.pdf' -> 'Acme MSA v3'"""
    stem = Path(rel_path).stem
    return re.sub(r"[_]+", " ", stem).strip() or "Untitled"
