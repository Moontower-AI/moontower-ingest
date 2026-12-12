"""
Split extracted text into logical sections for contextual enrichment.

Strategy: split on markdown headings when the document has them (DOCX
headings are converted to '#' by the extractor); otherwise pack paragraphs
into chunks of at most MAX_SECTION_CHARS. Sections are what get a
contextual blurb each — they should be big enough to be meaningful,
small enough that a blurb can be specific.
"""

from __future__ import annotations

import re

MAX_SECTION_CHARS = 6000   # ~1.5k tokens
MIN_SECTION_CHARS = 200    # merge tiny fragments into their neighbor

_HEADING = re.compile(r"^#{1,4} .+$", re.MULTILINE)


def split_sections(text: str) -> list[str]:
    if len(text) <= MAX_SECTION_CHARS:
        return [text]

    headings = list(_HEADING.finditer(text))
    if len(headings) >= 2:
        cuts = [m.start() for m in headings]
        if cuts[0] != 0:
            cuts.insert(0, 0)
        cuts.append(len(text))
        parts = [text[a:b].strip() for a, b in zip(cuts, cuts[1:])]
        parts = [p for p in parts if p]
        # A heading-delimited part can still be huge — re-split those by size.
        out: list[str] = []
        for p in parts:
            out.extend(_pack(p) if len(p) > MAX_SECTION_CHARS else [p])
        return _merge_tiny(out)

    return _merge_tiny(_pack(text))


def _pack(text: str) -> list[str]:
    paras = re.split(r"\n\n+", text)
    out, cur, cur_len = [], [], 0
    for para in paras:
        # A single paragraph larger than the cap gets hard-split.
        while len(para) > MAX_SECTION_CHARS:
            if cur:
                out.append("\n\n".join(cur))
                cur, cur_len = [], 0
            out.append(para[:MAX_SECTION_CHARS])
            para = para[MAX_SECTION_CHARS:]
        if cur_len + len(para) > MAX_SECTION_CHARS and cur:
            out.append("\n\n".join(cur))
            cur, cur_len = [], 0
        cur.append(para)
        cur_len += len(para) + 2
    if cur:
        out.append("\n\n".join(cur))
    return out


def _merge_tiny(parts: list[str]) -> list[str]:
    out: list[str] = []
    for p in parts:
        if out and len(p) < MIN_SECTION_CHARS:
            out[-1] = out[-1] + "\n\n" + p
        else:
            out.append(p)
    return out
