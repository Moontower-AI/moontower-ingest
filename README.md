# Moontower Ingestion Worker

Build-order step 4 (arch doc §2.3): fills the knowledge hub automatically.

```
Google Drive ──rclone (read-only, systemd timer)──▶ inbox/<tenant>/ ─┐
Spaces/S3 ──list, then download only new/changed objects (read-only)─┤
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
| `worker.py` | CLI: `plan [--tenant SLUG]`, `run [--tenant SLUG] [--dry-run] [--allow-mass-delete]`, `status` |
| `ingest/config.py` | tenants (reuses the Hub's tenants.json), S3 sources (`sources.json`), limits |
| `ingest/sources.py` | `DriveSource` (inbox) and `S3Source` (bucket): list and fetch |
| `ingest/extract.py` | PDF/DOCX/MD/TXT/HTML → text ("multimodal extraction", v1 = text) |
| `ingest/structured.py` | CSV/TSV/JSON/JSONL/Parquet/logs → full rows or a "data card" (S3, opt-in) |
| `ingest/sections.py` | heading/size-based sectionizer |
| `ingest/blurbs.py` | contextual blurbs; BLURB_PROVIDER=gradient\|anthropic; prompt caching |
| `ingest/pipeline.py` | Pixeltable table + computed columns (incremental state) |
| `ingest/uploader.py` | Spaces upload, Hub-compatible keys/metadata, tombstones |
| `ingest/oneoff.py` | one-off run: one Drive folder -> `s3://bucket/path/<folder name>/{source,docs}/` |
| `ingest/progress.py` | live progress line + `progress.json` for one-off runs |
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
- **S3 is listed, not mirrored.** Buckets can exceed the droplet's disk, so
  the worker compares ETags from the listing with Pixeltable and downloads
  only what changed, in batches that are deleted after upload. Drive runs
  first; S3 gets a time budget and resumes on the next timer tick.
- **A bad listing is not a deletion.** A source that comes back empty, or
  lost more than 20 documents and more than 25%, is refused until you rerun with
  `--allow-mass-delete`.
- **Failure posture:** blurb API errors degrade to plain-text upload;
  KB-trigger errors degrade to the daily auto-index; a broken file skips
  with a log line, never blocks the batch.

## One-off folder runs

Ingest a single Drive folder into any S3-compatible bucket, outside the
tenant setup:

```bash
python worker.py oneoff --drive-folder 1AbC... --dest s3://my-bucket/clients/acme
python worker.py oneoff-status 1AbC...      # from another shell, while it runs
```

Writes `clients/acme/<Drive folder name>/` containing `source/` (the Drive
files; Google Docs/Sheets/Slides exported as docx/xlsx/pdf), `docs/`
(enriched markdown, same keys and metadata as tenant runs, `source=oneoff`)
and `.oneoff.json` (folder id, options, last run summary).

| Flag | Default | |
|---|---|---|
| `--source-files ingested\|all` | `ingested` | only the types we ingest (under `MAX_FILE_BYTES`), or every file |
| `--on-delete keep\|mirror` | `keep` | files deleted from Drive since the last run: keep, or remove from `source/` + tombstone in `docs/` |
| `--kb-id UUID` | none | trigger indexing on that KB so docs show up in Hub search |
| `--remote NAME` | `$ONEOFF_DRIVE_REMOTE` | rclone Drive remote whose account can see the folder |
| `--name NAME` | Drive folder name | output directory name |
| `--endpoint URL` | `$S3_ENDPOINT_URL`, else Spaces | any S3-compatible endpoint |
| `--dry-run` / `--clean` / `--quiet` / `--force` | off | no S3 writes / delete local staging after / summary only / write into a directory owned by another folder |

Credentials: `ONEOFF_S3_KEY`/`ONEOFF_S3_SECRET`/`ONEOFF_S3_REGION`, falling
back to the `SPACES_*` values. Local staging lives in
`$INBOX_ROOT/_oneoff/<folder id>/` and makes re-runs incremental (only
changed files are pulled, extracted and blurbed again). The folder name is
read from the Drive API with the remote's OAuth token; if that fails, pass
`--name`.

## Local smoke test

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export TENANTS_FILE=../moontower-hub/tenants.json
export INBOX_ROOT=/tmp/inbox PIXELTABLE_HOME=/tmp/pxt
export BLURB_ENABLED=false          # or set a real key to test blurbs
export SPACES_BUCKET=x SPACES_KEY=x SPACES_SECRET=x   # unused in dry-run
mkdir -p /tmp/inbox/ascndx-ai && cp some.pdf /tmp/inbox/ascndx-ai/
python worker.py run --tenant ascndx-ai --dry-run
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest tests        # real Pixeltable in a temp dir, mocked S3, no model calls
```

## OCR for scanned PDFs

Off by default. With `OCR_PROVIDER=anthropic` (uses `ANTHROPIC_API_KEY`),
PDF pages that have no text layer but do have an image are cut out one by one
and transcribed by `OCR_MODEL` (default `claude-haiku-5-5`, well under a tenth
of a cent per page). Pages with real text are never sent. No system packages
needed, so it installs on a no-sudo box. See `ingest/ocr.py` for the knobs
(`OCR_MAX_PAGES`, `OCR_CONCURRENCY`, `OCR_PAGE_MIN_CHARS`).

Pixeltable caches extraction, so turning OCR on does not touch files that were
already skipped. Re-run just those with:

```bash
python worker.py run --tenant SLUG --retry-skipped
python worker.py oneoff --drive-folder ID --dest s3://... --retry-skipped
```

`--retry-skipped` re-fetches every tracked file that produced no text (whatever
the reason), re-extracts it in place and uploads the ones that now have text.
Other files are not recomputed. Image files (`.png`, `.jpg`, `.tiff`) are still
not ingested.

## Later passes (deliberately not in v1)

- **Video/audio (Battle Cam etc.):** add Whisper transcription inside
  `extract_text()` (not a new computed column, see `pipeline.py`), widen the types, drop the mp4/mov
  excludes in the rclone unit. Needs GPU droplet or hosted Whisper API.
- **pptx:** excluded in rclone sync for now; add an extractor + drop the
  exclude when needed. (`xlsx`/Google Sheets landed — openpyxl in
  `extract.py`, capped at 2000 rows per sheet.)
- **Manifest index object** instead of per-object HEAD when corpora grow
  (same note as the Hub README).
