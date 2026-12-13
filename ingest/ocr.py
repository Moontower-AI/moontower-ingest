"""
OCR for scanned / image-only PDF pages, via Claude vision.

pypdf gives nothing for a page that is just a scanned image. When OCR is on,
extract._pdf() hands those pages here: each one is cut out as a one-page PDF
and sent to the Messages API as a `document` block with a "transcribe this"
prompt. Pages that already have a text layer are never sent.

Why a model and not tesseract: the worker boxes install everything
user-level (no sudo, so no apt tesseract), the Anthropic key is already
there for blurbs, and a vision model reads tables, stamps, handwriting and
skewed scans better. Cost on claude-haiku-5-5 is roughly $0.0005 per page.

Config (env):
  OCR_PROVIDER     off (default) | anthropic
  ANTHROPIC_API_KEY  required for anthropic
  OCR_MODEL        default claude-haiku-5-5
  OCR_MAX_PAGES    pages OCR'd per document, default 300 (the rest stay
                   empty, with a warning)
  OCR_CONCURRENCY  parallel page requests, default 4
  OCR_PAGE_MIN_CHARS  a page with less extracted text than this and an
                   image on it is OCR'd, default 50

Failure posture is the same as blurbs: a page that fails stays empty and
the document is still ingested if any text came out. A document that ends
up with no text at all is skipped like before, and `worker.py run
--retry-skipped` re-runs it later.
"""

from __future__ import annotations

import base64
import io
import logging
import os
from concurrent.futures import ThreadPoolExecutor

log = logging.getLogger("ingest.ocr")

DEFAULT_MODEL = "claude-haiku-5-5"

# A page with less text than this (and an image on it) is treated as a scan.
# Above 20 so a scan with only a stamped page or Bates number still counts.
PAGE_MIN_CHARS = int(os.environ.get("OCR_PAGE_MIN_CHARS", 50))

_PROMPT = (
    "This is one page of a scanned document. Transcribe all of its text "
    "exactly as written, in reading order. Keep the original wording, "
    "numbers and spelling; do not summarize, translate or correct. Render "
    "tables as 'a | b | c' rows, one row per line, and clear headings as "
    "markdown '#' headings. Mark illegible words as [illegible]. Reply with "
    "the transcription only, no preamble. If the page has no readable text, "
    "reply with nothing."
)


class OcrReader:
    def __init__(self, api_key: str, model: str, max_pages: int, concurrency: int):
        import anthropic

        self.model = model
        self.max_pages = max_pages
        self.concurrency = max(1, concurrency)
        self.client = anthropic.Anthropic(api_key=api_key, max_retries=4)

    @classmethod
    def from_env(cls) -> "OcrReader | None":
        provider = os.environ.get("OCR_PROVIDER", "off").strip().lower()
        if provider in ("", "off", "none", "false", "0"):
            return None
        if provider != "anthropic":
            raise ValueError(f"OCR_PROVIDER must be off|anthropic, got {provider!r}")
        key = os.environ.get("ANTHROPIC_API_KEY")
        if not key:
            log.warning("OCR_PROVIDER=anthropic but ANTHROPIC_API_KEY is not set — OCR disabled")
            return None
        return cls(
            key,
            os.environ.get("OCR_MODEL", DEFAULT_MODEL),
            int(os.environ.get("OCR_MAX_PAGES", 300)),
            int(os.environ.get("OCR_CONCURRENCY", 4)),
        )

    # ------------------------------------------------------------------
    def ocr_pages(self, reader, indices: list[int], name: str) -> dict[int, str]:
        """reader: a pypdf PdfReader. -> {page index: text} for the pages
        that produced text. Pages past max_pages are left out."""
        if len(indices) > self.max_pages:
            log.warning("%s: %d pages need OCR, only the first %d are read (OCR_MAX_PAGES)",
                        name, len(indices), self.max_pages)
            indices = indices[: self.max_pages]
        log.info("%s: OCR on %d page(s) with %s", name, len(indices), self.model)
        pdfs = {i: _single_page_pdf(reader, i) for i in indices}
        with ThreadPoolExecutor(max_workers=self.concurrency) as pool:
            texts = pool.map(lambda i: self._page(pdfs[i], name, i), indices)
            return {i: t for i, t in zip(indices, texts) if t}

    def _page(self, pdf_bytes: bytes, name: str, idx: int) -> str:
        try:
            resp = self.client.messages.create(
                model=self.model,
                max_tokens=8000,
                output_config={"effort": "low"},
                messages=[{
                    "role": "user",
                    "content": [
                        {
                            "type": "document",
                            "source": {
                                "type": "base64",
                                "media_type": "application/pdf",
                                "data": base64.standard_b64encode(pdf_bytes).decode("ascii"),
                            },
                        },
                        {"type": "text", "text": _PROMPT},
                    ],
                }],
            )
        except Exception as e:
            log.warning("OCR failed (%s page %d): %s — page stays empty", name, idx + 1, e)
            return ""
        if resp.stop_reason == "refusal":
            log.warning("OCR declined (%s page %d) — page stays empty", name, idx + 1)
            return ""
        if resp.stop_reason == "max_tokens":
            log.warning("OCR output cut at max_tokens (%s page %d)", name, idx + 1)
        return "".join(
            b.text for b in resp.content if getattr(b, "type", "") == "text"
        ).strip()


def _single_page_pdf(reader, idx: int) -> bytes:
    from pypdf import PdfWriter

    w = PdfWriter()
    w.add_page(reader.pages[idx])
    buf = io.BytesIO()
    w.write(buf)
    return buf.getvalue()


def page_has_image(page) -> bool:
    """True if the page draws an image (directly or inside a form XObject).
    Blank pages without one are not worth a model call. When the resources
    cannot be read, assume yes."""
    try:
        return _has_image(page.get("/Resources"), depth=0)
    except Exception:
        return True


def _has_image(resources, depth: int) -> bool:
    if resources is None or depth > 4:
        return False
    resources = resources.get_object()
    xobjects = resources.get("/XObject")
    if xobjects is None:
        return False
    for ref in xobjects.get_object().values():
        xo = ref.get_object()
        subtype = xo.get("/Subtype")
        if subtype == "/Image":
            return True
        if subtype == "/Form" and _has_image(xo.get("/Resources"), depth + 1):
            return True
    return False


# Lazy singleton, like blurbs.get_writer(): one client per process.
_reader: OcrReader | None = None
_ready = False


def get_ocr() -> OcrReader | None:
    global _reader, _ready
    if not _ready:
        _reader = OcrReader.from_env()
        _ready = True
    return _reader


def reset() -> None:
    """Tests: re-read the environment on the next get_ocr()."""
    global _reader, _ready
    _reader, _ready = None, False
