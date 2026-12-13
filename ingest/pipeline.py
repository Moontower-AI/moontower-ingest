"""
Pixeltable pipeline — the incremental engine of the worker.

Each row = one source file in a tenant inbox. Two computed columns do the
heavy lifting and run automatically (and exactly once per row version):

    raw_text  = extract_text(abs_path)          # multimodal extraction
    enriched  = enrich(title, raw_text)         # contextual blurbs

Pixeltable persists results under PIXELTABLE_HOME (~/.pixeltable), so
re-running the worker never re-extracts or re-enriches finished rows —
that's the idempotency story. A changed file (newer mtime) is deleted and
re-inserted, which recomputes just that row.

Later pass (video/audio): add a Whisper transcription computed column here
and widen SUPPORTED_SUFFIXES — the rest of the pipeline is unchanged.
"""

from __future__ import annotations

import logging
from typing import Optional

import pixeltable as pxt

from .blurbs import get_writer
from .extract import extract_text as _extract

log = logging.getLogger("ingest.pipeline")

DIR = "moontower"
TABLE = f"{DIR}.ingest_docs"


@pxt.udf
def extract_text_udf(abs_path: str) -> Optional[str]:
    return _extract(abs_path)


@pxt.udf
def enrich_udf(title: str, raw_text: Optional[str]) -> Optional[str]:
    if raw_text is None:
        return None
    writer = get_writer()
    if writer is None:              # blurbs disabled / no key: pass through
        return raw_text
    return writer.enrich(title, raw_text)


def get_table() -> pxt.Table:
    pxt.create_dir(DIR, if_exists="ignore")
    t = pxt.create_table(
        TABLE,
        {
            "tenant": pxt.String,
            "rel_path": pxt.String,     # path relative to the tenant inbox
            "abs_path": pxt.String,
            "mtime": pxt.Float,
            "title": pxt.String,
            "uploaded_key": pxt.String | None,  # Spaces object key once uploaded (None until then)
        },
        if_exists="ignore",
    )
    t.add_computed_column(raw_text=extract_text_udf(t.abs_path), if_exists="ignore")
    t.add_computed_column(enriched=enrich_udf(t.title, t.raw_text), if_exists="ignore")
    return t
