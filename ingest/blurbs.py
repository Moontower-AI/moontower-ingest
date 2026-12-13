"""
Contextual blurbs — the 49-67% retrieval-failure-reduction lever
(arch doc §2.3 step 2; Anthropic "Contextual Retrieval").

For every section of a document we ask a Haiku-class model for a 50-100
token header situating the section inside the whole document, and prepend
it before upload. The KB then chunks/embeds the enriched text.

Provider switch (BLURB_PROVIDER):
  gradient   -> DO Gradient Serverless Inference, Anthropic-compatible
                /v1/messages endpoint at https://inference.do-ai.run,
                auth = model access key from the DO console. Same models,
                same prices as Anthropic direct; bills to the DO account.
  anthropic  -> api.anthropic.com with ANTHROPIC_API_KEY.

Both paths use the `anthropic` SDK (only base_url + key differ) and
prompt caching: the document context block carries cache_control, so the
per-section calls after the first hit the cache (~10x cheaper input).

Failure posture: enrichment must never lose a document. Any API error
degrades to "no blurb for this section" with a warning — the plain text
still gets uploaded and indexed.
"""

from __future__ import annotations

import logging
import os
import time

from .sections import split_sections

log = logging.getLogger("ingest.blurbs")

GRADIENT_BASE_URL = "https://inference.do-ai.run"
DEFAULT_MODELS = {
    "gradient": "anthropic-claude-haiku-4.5",   # DO model slug
    "anthropic": "claude-haiku-4-5",            # Anthropic model id
}

# How much of the document we hand the model as shared, cached context.
DOC_CONTEXT_CHARS = 30000

_SYSTEM = (
    "You write retrieval context headers. Given a document and one section "
    "of it, reply with a single sentence (50-100 tokens max) that situates "
    "the section within the document for search purposes: name the document, "
    "what it is, and what this specific section covers. Mention concrete "
    "identifiers (party names, dates, IDs, locations) when present. "
    "Reply with the sentence only — no preamble, no quotes."
)


class BlurbWriter:
    def __init__(self, provider: str, api_key: str, model: str, base_url: str | None):
        import anthropic

        self.provider = provider
        self.model = model
        kwargs = {"api_key": api_key, "max_retries": 3}
        if base_url:
            kwargs["base_url"] = base_url
        self.client = anthropic.Anthropic(**kwargs)

    @classmethod
    def from_env(cls) -> "BlurbWriter | None":
        if os.environ.get("BLURB_ENABLED", "true").lower() in ("0", "false", "no"):
            log.warning("BLURB_ENABLED=false — uploading without contextual enrichment")
            return None
        provider = os.environ.get("BLURB_PROVIDER", "gradient").lower()
        if provider == "gradient":
            key = os.environ.get("GRADIENT_MODEL_ACCESS_KEY")
            base = os.environ.get("GRADIENT_BASE_URL", GRADIENT_BASE_URL)
        elif provider == "anthropic":
            key = os.environ.get("ANTHROPIC_API_KEY")
            base = None
        else:
            raise ValueError(f"BLURB_PROVIDER must be gradient|anthropic, got {provider!r}")
        if not key:
            log.warning("no API key for blurb provider %r — enrichment disabled", provider)
            return None
        model = os.environ.get("BLURB_MODEL", DEFAULT_MODELS[provider])
        return cls(provider, key, model, base)

    # ------------------------------------------------------------------
    def enrich(self, title: str, text: str) -> str:
        """Return the document with a contextual header prepended to each
        section. On any failure, the affected section passes through as-is."""
        sections = split_sections(text)
        doc_context = text[:DOC_CONTEXT_CHARS]
        out: list[str] = []
        for i, section in enumerate(sections):
            if _section_hook is not None:
                _section_hook(i, len(sections))
            blurb = self._blurb(title, doc_context, section, i, len(sections))
            out.append(f"{blurb}\n\n{section}" if blurb else section)
        return "\n\n".join(out)

    def _blurb(self, title: str, doc_context: str, section: str,
               idx: int, total: int) -> str | None:
        try:
            resp = self.client.messages.create(
                model=self.model,
                max_tokens=150,
                system=[
                    {"type": "text", "text": _SYSTEM},
                    {
                        "type": "text",
                        "text": f"<document title={title!r}>\n{doc_context}\n</document>",
                        # Cached across the per-section calls for this doc;
                        # 5m TTL is plenty since sections run back-to-back.
                        "cache_control": {"type": "ephemeral"},
                    },
                ],
                messages=[{
                    "role": "user",
                    "content": (
                        f"Section {idx + 1} of {total}:\n<section>\n"
                        f"{section[:8000]}\n</section>"
                    ),
                }],
            )
            blurb = "".join(
                b.text for b in resp.content if getattr(b, "type", "") == "text"
            ).strip()
            return blurb or None
        except Exception as e:
            log.warning("blurb call failed (%s §%d/%d): %s — section uploads plain",
                        title, idx + 1, total, e)
            time.sleep(1)  # gentle backoff if the API is having a moment
            return None


# Optional progress callback, hook(section_index, total_sections), called
# before each blurb request. One-off runs use it for the live progress line.
_section_hook = None


def set_section_hook(hook) -> None:
    global _section_hook
    _section_hook = hook


# Lazy module-level singleton so a Pixeltable UDF can reuse one client.
_writer: BlurbWriter | None = None
_writer_ready = False


def get_writer() -> BlurbWriter | None:
    global _writer, _writer_ready
    if not _writer_ready:
        _writer = BlurbWriter.from_env()
        _writer_ready = True
    return _writer
