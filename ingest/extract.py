"""
Text extraction — the "multimodal extraction" stage, v1 scope: text documents.

PDF   -> pypdf. Pages with no text layer but an image (scans) go to
         ocr.py when OCR_PROVIDER is set; with OCR off a scanned PDF
         extracts to almost nothing and is skipped with a warning.
DOCX  -> python-docx (paragraphs + tables). Google Docs arrive as .docx
         because rclone exports them that way by default.
XLSX  -> openpyxl, one '## <sheet>' heading per worksheet and 'a | b | c'
         rows (same shape as DOCX tables). Google Sheets arrive as .xlsx
         via --drive-export-formats. Formula cells use the value Excel
         cached at save time; a file written without cached values reads
         as blank there. Hidden sheets and anything past MAX_SHEET_ROWS
         are dropped with a warning.
MD/TXT-> read as-is
HTML  -> stdlib parser, tags stripped
CSV/TSV/JSON/JSONL/Parquet/LOG -> structured.py (S3 sources only, opt-in)

Returns None for unsupported/empty/failed files; the pipeline logs and skips.
"""

from __future__ import annotations

import datetime
import logging
import re
from html.parser import HTMLParser
from pathlib import Path

from .config import STRUCTURED_SUFFIXES
from .ocr import PAGE_MIN_CHARS, get_ocr, page_has_image

log = logging.getLogger("ingest.extract")

# A 50 MB spreadsheet can hold millions of cells; past a few thousand rows
# the text is no longer something a blurb (or a KB chunk) can situate, so
# truncate loudly rather than feed the whole thing downstream.
MAX_SHEET_ROWS = 2000


def extract_text(path: str) -> str | None:
    p = Path(path)
    suffix = p.suffix.lower()
    try:
        if suffix == ".pdf":
            text = _pdf(p)
        elif suffix == ".docx":
            text = _docx(p)
        elif suffix == ".xlsx":
            text = _xlsx(p)
        elif suffix in (".md", ".markdown", ".txt", ".text"):
            text = p.read_text(errors="replace")
        elif suffix in (".html", ".htm"):
            text = _html(p.read_text(errors="replace"))
        elif suffix in STRUCTURED_SUFFIXES:
            from .structured import extract_structured

            text = extract_structured(p)
        else:
            log.info("unsupported type, skipping: %s", p.name)
            return None
    except Exception:
        log.exception("extraction failed: %s", p)
        return None

    text = _normalize(text)
    if len(text) < 20:
        # Image-only PDF or genuinely empty file.
        hint = "" if suffix != ".pdf" or get_ocr() else " (scanned? set OCR_PROVIDER to OCR it)"
        log.warning("no extractable text%s: %s", hint, p.name)
        return None
    return text


def _pdf(p: Path) -> str:
    from pypdf import PdfReader

    reader = PdfReader(str(p))
    pages = [(page.extract_text() or "") for page in reader.pages]
    ocr = get_ocr()
    if ocr is not None:
        need = [i for i, text in enumerate(pages)
                if len(text.strip()) < PAGE_MIN_CHARS and page_has_image(reader.pages[i])]
        if need:
            for i, text in ocr.ocr_pages(reader, need, p.name).items():
                pages[i] = text
    return "\n\n".join(pages)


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


def _xlsx(p: Path) -> str:
    import openpyxl

    # read_only keeps a big workbook off the heap; data_only swaps formulas
    # for their cached results.  max_row/max_column are unreliable in
    # read_only mode, so iterate instead of indexing.
    wb = openpyxl.load_workbook(str(p), read_only=True, data_only=True)
    try:
        parts: list[str] = []
        for ws in wb.worksheets:
            if ws.sheet_state != "visible":
                log.info("skipping %s sheet %r in %s", ws.sheet_state, ws.title, p.name)
                continue
            rows: list[str] = []
            truncated = False
            for i, row in enumerate(ws.iter_rows(values_only=True)):
                if i >= MAX_SHEET_ROWS:
                    truncated = True
                    break
                line = _row_to_line(row)
                if line:
                    rows.append(line)
            if not rows:
                continue
            if truncated:
                log.warning("sheet %r in %s over %d rows — truncated",
                            ws.title, p.name, MAX_SHEET_ROWS)
                rows.append(f"[truncated at {MAX_SHEET_ROWS} rows]")
            # Heading per sheet: gives the sectionizer a real cut point.
            parts.append("## " + (ws.title or "Sheet"))
            parts.extend(rows)
        return "\n\n".join(parts)
    finally:
        wb.close()   # read_only mode holds the file open until closed


def _row_to_line(row: tuple) -> str:
    """('Acme', None, 1200.0) -> 'Acme |  | 1200'.  Empty row -> ''."""
    cells = [_cell(v) for v in row]
    while cells and not cells[-1]:   # drop trailing empties from ragged rows
        cells.pop()
    if not any(cells):
        return ""
    return " | ".join(cells)


def _cell(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))        # 1200.0 -> '1200'
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat(sep=" ") if isinstance(value, datetime.datetime) \
            else value.isoformat()
    return str(value).strip()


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
    # Postgres rejects NUL in text, which would fail the whole insert batch.
    text = text.replace("\x00", "")
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def title_from_path(rel_path: str) -> str:
    """'Contracts/Acme MSA v3.pdf' -> 'Acme MSA v3'"""
    stem = Path(rel_path).stem
    return re.sub(r"[_]+", " ", stem).strip() or "Untitled"
