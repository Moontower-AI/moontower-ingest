# Moontower Ingestion Worker

Build-order step 4 (arch doc §2.3): fills the knowledge hub automatically.

```
Google Drive ──rclone (read-only, systemd timer)──▶ inbox/<tenant>/
    ──Pixeltable──▶ extracted text ──blurbs (Haiku via Gradient)──▶
    enriched markdown ──▶ Spaces prefix ──▶ KB auto/triggered index
    ──▶ searchable through the Hub's search_documents
```

The Hub (`../moontower-hub`) is the read/write API; this worker is the
bulk-feed. Both write the same Spaces format, so worker-ingested docs are
fully visible to `get_document` / `list_documents` / search filters.

Full guide (tech stack, setup, implementation, agent usage): [docs/AGENT_GUIDE.md](docs/AGENT_GUIDE.md).

## Layout

| File | Purpose |
|---|---|
| `worker.py` | CLI: `run [--tenant SLUG] [--dry-run]`, `status` |
| `ingest/config.py` | tenants (reuses the Hub's tenants.json), limits |
| `ingest/extract.py` | PDF/DOCX/MD/TXT/HTML → text ("multimodal extraction", v1 = text) |
| `ingest/mbox.py` | Gmail Takeout `.mbox` → one markdown doc per thread (streamed; labels → tags) |
| `ingest/sections.py` | heading/size-based sectionizer |
| `ingest/blurbs.py` | contextual blurbs; BLURB_PROVIDER=gradient\|anthropic; prompt caching |
| `ingest/pipeline.py` | Pixeltable table + computed columns (incremental state) |
| `ingest/uploader.py` | Spaces upload, Hub-compatible keys/metadata, tombstones |
| `ingest/kb_index.py` | best-effort KB indexing-job trigger (V6 — verify on deploy) |
| `deploy/` | rclone config template, systemd units, DEPLOY.md |

## Key decisions (why it's built this way)

- **Blurbs are the point.** Each section gets a 50–100 token context
  header from Claude Haiku before upload — Anthropic's contextual-retrieval
  result: 49–67% fewer retrieval failures. Never skip them in production.
- **Gradient vs Anthropic is only billing.** Same model, same published
  per-token prices (verified 2026-07-19: Haiku 4.5 $1/M in, $5/M out on
  both). Default `gradient` keeps it on the DO bill; flip
  `BLURB_PROVIDER=anthropic` + key any time, no code change.
- **Prompt caching on** (both providers): the whole document rides along
  as cached context for every per-section call, so enrichment cost stays
  in the single-digit-dollars-per-GB range.
- **Pixeltable is the incremental engine.** Extraction and enrichment are
  computed columns; re-runs cost nothing for unchanged files. Changed
  files (mtime) are re-inserted and recompute alone. State lives in
  `PIXELTABLE_HOME`.
- **Drive is a source, never the backend.** rclone remotes use
  `scope = drive.readonly`; deletion in Drive → tombstone in Spaces
  (same soft-delete convention as the Hub).
- **Failure posture:** blurb API errors degrade to plain-text upload;
  KB-trigger errors degrade to the daily auto-index; a broken file skips
  with a log line, never blocks the batch.

## Gmail backups (.mbox)

Drop a Google Takeout mail export (`Takeout/Mail/*.mbox`, unzipped) into a
tenant inbox. The worker streams it once and turns every Gmail conversation
into its own document (subject as title, `gmail`/`email` + Gmail labels as
tags, doc-type `email-thread`); Spam and Trash are dropped. Re-dropping a
newer export only re-enriches the threads that changed, and threads that
disappear get tombstoned. Rendered threads live in `MBOX_CACHE_ROOT`.

Tests: `pip install pytest && python -m pytest tests`.

## Local smoke test

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export TENANTS_FILE=../moontower-hub/tenants.json
export INBOX_ROOT=/tmp/inbox PIXELTABLE_HOME=/tmp/pxt
export BLURB_ENABLED=false          # or set a real key to test blurbs
mkdir -p /tmp/inbox/ascndx-ai && cp some.pdf /tmp/inbox/ascndx-ai/
python worker.py run --tenant ascndx-ai --dry-run
```

## Later passes (deliberately not in v1)

- **Video/audio (Battle Cam etc.):** add a Whisper transcription computed
  column in `pipeline.py`, widen `SUPPORTED_SUFFIXES`, drop the mp4/mov
  excludes in the rclone unit. Needs GPU droplet or hosted Whisper API.
- **OCR for scanned PDFs:** pypdf returns ~nothing for image-only PDFs;
  worker skips them with a warning. Add tesseract/textract stage.
- **xlsx/pptx:** excluded in rclone sync for now; add extractors + drop
  excludes when needed.
- **Manifest index object** instead of per-object HEAD when corpora grow
  (same note as the Hub README).
