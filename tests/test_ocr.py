"""OCR fallback for scanned PDFs + `--retry-skipped`. The model is faked."""

import io
from types import SimpleNamespace

import pytest
from PIL import Image
from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from ingest import extract, ocr

A = "alpha document with enough text to be extracted"
TYPED = "This page has a real text layer that pypdf can read directly"


def scan_pdf(pages: int = 1) -> bytes:
    """Image-only PDF, like a scanner writes."""
    imgs = [Image.new("RGB", (200, 260), "white") for _ in range(pages)]
    buf = io.BytesIO()
    imgs[0].save(buf, format="PDF", save_all=True, append_images=imgs[1:])
    return buf.getvalue()


def mixed_pdf() -> bytes:
    """Page 1 typed text, page 2 scanned image, page 3 blank (no image)."""
    from pypdf import PdfReader

    w = PdfWriter()
    typed = w.add_blank_page(612, 792)
    font = DictionaryObject({
        NameObject("/Type"): NameObject("/Font"),
        NameObject("/Subtype"): NameObject("/Type1"),
        NameObject("/BaseFont"): NameObject("/Helvetica"),
    })
    typed[NameObject("/Resources")] = DictionaryObject({
        NameObject("/Font"): DictionaryObject({NameObject("/F1"): w._add_object(font)})})
    stream = DecodedStreamObject()
    stream.set_data(f"BT /F1 12 Tf 72 720 Td ({TYPED}) Tj ET".encode())
    typed[NameObject("/Contents")] = w._add_object(stream)
    w.add_page(PdfReader(io.BytesIO(scan_pdf())).pages[0])
    w.add_blank_page(612, 792)
    buf = io.BytesIO()
    w.write(buf)
    return buf.getvalue()


class FakeMessages:
    def __init__(self, text="Scanned text read by the model, page", fail=False):
        self.calls, self.text, self.fail = [], text, fail

    def create(self, **kw):
        self.calls.append(kw)
        if self.fail:
            raise RuntimeError("API down")
        n = len(self.calls)
        return SimpleNamespace(stop_reason="end_turn",
                               content=[SimpleNamespace(type="text", text=f"{self.text} {n}")])


def fake_reader(messages, max_pages=300):
    r = ocr.OcrReader.__new__(ocr.OcrReader)
    r.model, r.max_pages, r.concurrency = "test-model", max_pages, 1
    r.client = SimpleNamespace(messages=messages)
    return r


@pytest.fixture
def ocr_on(monkeypatch):
    msgs = FakeMessages()
    monkeypatch.setattr(extract, "get_ocr", lambda: fake_reader(msgs))
    return msgs


@pytest.fixture
def ocr_off(monkeypatch):
    monkeypatch.setattr(extract, "get_ocr", lambda: None)


def write(tmp_path, name, data):
    p = tmp_path / name
    p.write_bytes(data)
    return str(p)


def test_scan_is_skipped_without_ocr(tmp_path, ocr_off):
    assert extract.extract_text(write(tmp_path, "s.pdf", scan_pdf())) is None


def test_scan_is_read_with_ocr(tmp_path, ocr_on):
    text = extract.extract_text(write(tmp_path, "s.pdf", scan_pdf(2)))
    assert text == "Scanned text read by the model, page 1\n\nScanned text read by the model, page 2"
    assert len(ocr_on.calls) == 2
    block = ocr_on.calls[0]["messages"][0]["content"][0]
    assert block["type"] == "document" and block["source"]["media_type"] == "application/pdf"


def test_only_image_pages_without_text_are_sent(tmp_path, ocr_on):
    text = extract.extract_text(write(tmp_path, "m.pdf", mixed_pdf()))
    assert len(ocr_on.calls) == 1            # not the typed page, not the blank one
    assert text.startswith(TYPED)
    assert "Scanned text read by the model, page 1" in text


def test_failed_page_stays_empty_and_doc_is_skipped(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "get_ocr", lambda: fake_reader(FakeMessages(fail=True)))
    assert extract.extract_text(write(tmp_path, "s.pdf", scan_pdf())) is None


def test_max_pages_caps_model_calls(tmp_path, monkeypatch):
    msgs = FakeMessages()
    monkeypatch.setattr(extract, "get_ocr", lambda: fake_reader(msgs, max_pages=2))
    extract.extract_text(write(tmp_path, "s.pdf", scan_pdf(5)))
    assert len(msgs.calls) == 2


def test_provider_config(monkeypatch):
    monkeypatch.delenv("OCR_PROVIDER", raising=False)
    assert ocr.OcrReader.from_env() is None
    monkeypatch.setenv("OCR_PROVIDER", "anthropic")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    assert ocr.OcrReader.from_env() is None
    monkeypatch.setenv("OCR_PROVIDER", "tesseract")
    with pytest.raises(ValueError):
        ocr.OcrReader.from_env()


# -- worker: --retry-skipped --------------------------------------------------

def put_bytes(env, name, data):
    env.s3.put_object(Bucket="source-bucket", Key=f"docs/{name}", Body=data)


def test_retry_skipped_recovers_scans_only(env, monkeypatch):
    monkeypatch.setattr(extract, "get_ocr", lambda: None)
    env.put("a.txt", A)
    put_bytes(env, "scan.pdf", scan_pdf())
    stats = env.run()
    assert stats["skipped"] == 1 and stats["uploaded"] == 1

    msgs = FakeMessages()
    monkeypatch.setattr(extract, "get_ocr", lambda: fake_reader(msgs))
    assert env.run()["skipped"] == 1          # cached: a plain run does not retry
    assert msgs.calls == []

    stats = env.run(retry_skipped=True)
    assert stats["retried"] == 1 and stats["recovered"] == 1
    assert stats["skipped"] == 0 and stats["uploaded"] == 1
    assert len(msgs.calls) == 1
    assert env.live() == ["Scanned text read by the model, page 1", A]

    stats = env.run(retry_skipped=True)       # nothing left to retry
    assert stats["retried"] == 0 and len(msgs.calls) == 1


def test_retry_skipped_on_drive_rewrites_the_same_path(env, monkeypatch):
    monkeypatch.setattr(extract, "get_ocr", lambda: None)
    (env.inbox / "scan.pdf").write_bytes(scan_pdf())
    assert env.run(source=env.drive)["skipped"] == 1
    monkeypatch.setattr(extract, "get_ocr", lambda: fake_reader(FakeMessages()))
    stats = env.run(source=env.drive, retry_skipped=True)
    assert stats["recovered"] == 1 and stats["uploaded"] == 1


def test_retry_skipped_dry_run_changes_nothing(env, monkeypatch):
    monkeypatch.setattr(extract, "get_ocr", lambda: None)
    put_bytes(env, "scan.pdf", scan_pdf())
    env.run()
    msgs = FakeMessages()
    monkeypatch.setattr(extract, "get_ocr", lambda: fake_reader(msgs))
    stats = env.run(dry_run=True, retry_skipped=True)
    assert stats["retried"] == 0 and msgs.calls == []
