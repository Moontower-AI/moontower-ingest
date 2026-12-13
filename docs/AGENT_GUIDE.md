# Moontower Knowledge Hub: ingest + agent guide

How Google Drive documents become searchable context for an AI agent, covering both
services involved:

| Service | Path | Role |
|---|---|---|
| **Ingestion worker** | this repo (deployed at `/opt/moontower-ingest`) | Bulk feed. Drive files → extracted text → contextual blurbs → DO Spaces → Knowledge Base index. |
| **Hub MCP server** | `/opt/moontower-hub` | Read/write API. The MCP tools an agent calls to search, read and write documents. |

The worker never talks to an agent. An agent never talks to the worker. They meet in DO
Spaces: both write the same object format, so anything the worker ingests is visible through
the Hub's tools.

Contents: [1 Overview](#1-overview) · [2 Tech stack](#2-tech-stack) · [3 Data model](#3-data-model) ·
[4 Setup](#4-setup) · [5 Implementation](#5-implementation) · [6 Using the data with an agent](#6-using-the-data-with-an-ai-agent) ·
[7 Use cases](#7-use-cases) · [8 Operations and limits](#8-operations-and-known-limits) ·
[9 Observed state](#9-observed-state-on-moontower-pro-2026-12-12)

---

## 1. Overview

```mermaid
flowchart LR
    D[Google Drive<br/>one account per tenant] -- "rclone sync, read-only<br/>timer :00 / :30" --> I["inbox/&lt;tenant&gt;/"]
    I -- "worker.py run<br/>timer :10 / :40" --> P[Pixeltable<br/>extract → blurbs]
    P --> S["DO Spaces<br/>&lt;prefix&gt;docs/&lt;sha8&gt;-&lt;slug&gt;.md"]
    S -- "indexing job<br/>(triggered or daily)" --> K[DO Gradient<br/>Knowledge Base]
    A[AI agent<br/>Claude / Codex] -- "MCP over HTTPS<br/>Keycloak OAuth" --> H[Hub MCP server]
    H -- "search_documents" --> K
    H -- "get / list / create /<br/>update / delete" --> S
```

1. **rclone** mirrors each tenant's Drive into `INBOX_ROOT/<tenant-slug>/`. Remotes use
   `scope = drive.readonly`; Drive is a source and is never written to.
2. **The worker** diffs the inbox against its Pixeltable table, extracts text from new or
   changed files, asks Claude Haiku for a one-sentence context header per section, and
   uploads the enriched markdown to the tenant's Spaces prefix. Files that vanished from
   Drive are tombstoned.
3. **The Knowledge Base** (one per tenant) chunks and embeds whatever is under that prefix.
4. **The Hub** exposes seven MCP tools. The tenant is taken from the OAuth token, never from
   a tool argument, so an agent only ever sees its own project's documents.

---

## 2. Tech stack

### Ingestion worker

| Component | Role | Where |
|---|---|---|
| Python 3 + venv | runtime | `requirements.txt` |
| rclone | Drive → local inbox, read-only, Google Docs exported as `.docx` | `deploy/moontower-drive-sync@.service` |
| systemd timers | sync at :00/:30 per tenant, worker at :10/:40 for all tenants | `deploy/*.timer` |
| Pixeltable (`>=0.6`) | incremental engine: one row per file, extraction and enrichment as computed columns, results persisted under `PIXELTABLE_HOME` | `ingest/pipeline.py` |
| `pgvector<0.5` | pin only; 0.5.0 breaks the Pixeltable import | `requirements.txt` |
| pypdf, python-docx, stdlib `html.parser` | text extraction for PDF, DOCX, HTML; MD/TXT read as-is | `ingest/extract.py` |
| `anthropic` SDK | contextual blurbs from Claude Haiku 4.5, with prompt caching. Same SDK for both providers, only base URL and key differ | `ingest/blurbs.py` |
| DO Gradient Serverless Inference | default blurb provider (`https://inference.do-ai.run`), bills to the DO account | `BLURB_PROVIDER=gradient` |
| Anthropic API | alternative blurb provider | `BLURB_PROVIDER=anthropic` |
| boto3 | upload to DO Spaces (S3-compatible) | `ingest/uploader.py` |
| httpx | best-effort KB indexing-job trigger on the DO API | `ingest/kb_index.py` |

### Hub MCP server

| Component | Role | Where |
|---|---|---|
| FastMCP (`>=3.4,<4`) | MCP server over Streamable HTTP, port 3100 | `server.py` |
| Keycloak | OAuth authorization server, realm `moontower` at `auth.moontower.cloud`; one client per project | `server.py`, `tenancy.py` |
| `JWTVerifier` + `RemoteAuthProvider` | verifies signature, issuer, audience, expiry; serves `/.well-known/oauth-protected-resource` for client discovery | `server.py` |
| boto3 | Spaces as the system of record | `storage.py` (`SpacesStore`) |
| DO Gradient Knowledge Base | hybrid lexical + semantic retrieval with reranking, `POST {DO_KB_API_BASE}/{kb_id}/retrieve` | `storage.py` (`KBRetriever`) |
| nginx + Cloudflare | TLS origin and proxy for `org-hub.moontower.cloud`, buffering off for SSE | `deploy/org-hub.moontower.cloud.nginx.conf` |
| systemd | `moontower-hub.service`, runs as `www-data`, `Restart=always` | `deploy/moontower-hub.service` |

---

## 3. Data model

### Tenants

Both services read the same `tenants.json` (the Hub's file; the worker points at it with
`TENANTS_FILE`).

```json
{
  "<keycloak-client-id>": {
    "slug": "ascndx-ai",
    "spaces_prefix": "ascndx-ai/",
    "kb_id": "<DO knowledge base UUID>"
  }
}
```

- The **key** is an OAuth client id. The Hub maps the token's `azp` claim to it. Several
  client ids may point at the same slug.
- The worker ignores the key and indexes by `slug`. The slug is also the inbox directory
  name and the rclone remote name, so all three must match exactly.
- `kb_id` is required by the Hub and optional for the worker (without it the indexing
  trigger is skipped).
- The Hub loads the file once and caches it, so restart `moontower-hub` after editing it.
  The worker rereads it every run.

### Documents in Spaces

```
<spaces_prefix>docs/<sha256(body)[:8]>-<slugified-title>.md
```

The `doc_id` used by every Hub tool is the part after `docs/`, for example
`3fa9c1d2-acme-msa-v3.md`. The key is derived from the content, so identical content
dedupes and changed content gets a new key.

Object metadata (S3 user metadata, ASCII only):

| Field | Worker writes | Hub writes | Notes |
|---|---|---|---|
| `tenant` | slug | slug | |
| `title` | filename stem, underscores → spaces | tool argument | |
| `doc-type` | `document` | `note` by default | the simplest way to tell ingested docs from agent notes |
| `source` | `drive-sync` | `agent` | not exposed by any Hub tool today |
| `tags` | `drive` + top-level Drive folder, lowercased, spaces → `-`, max 40 chars | tool argument | comma-separated |
| `deleted` | `false` / `true` | `false` / `true` | soft delete (tombstone) |
| `source-path` | path relative to the inbox | not written | trace back to the Drive file; not exposed by any Hub tool today |

### What an ingested document body looks like

The text is split into sections, and each section gets a context sentence in front of it:

```
This section of the Acme Master Services Agreement v3 (dated 2026-03-01, between
Acme Corp and Moontower) covers termination rights and the 30-day cure period.

## 9. Termination
Either party may terminate this Agreement ...

This section of the Acme Master Services Agreement v3 sets out the payment schedule ...

## 10. Fees
...
```

- Sectioning (`ingest/sections.py`): a document of 6,000 characters or less is one section.
  Longer documents split on markdown headings (`#` to `####`) when there are at least two,
  otherwise paragraphs are packed into chunks of at most 6,000 characters. Fragments under
  200 characters merge into the previous section.
- The blurb is a plain sentence, not marked up. An agent reading a full document via
  `get_document` will see these sentences inline and should treat them as retrieval aids,
  not as text from the original file.
- If a blurb call fails, or blurbs are disabled, that section is stored without one.

### Worker state: Pixeltable table `moontower.ingest_docs`

| Column | Type | Meaning |
|---|---|---|
| `tenant` | String | tenant slug |
| `rel_path` | String | path relative to the tenant inbox |
| `abs_path` | String | absolute path on disk |
| `mtime` | Float | file mtime at insert; the change detector |
| `title` | String | from `title_from_path` |
| `uploaded_key` | String | Spaces key once uploaded, else null |
| `raw_text` | computed | `extract_text_udf(abs_path)` |
| `enriched` | computed | `enrich_udf(title, raw_text)` |

Computed columns run once when a row is inserted and are never recomputed for that row.

---

## 4. Setup

### 4.1 Ingestion worker

**Local smoke test** (no Spaces writes, no blurb spend):

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export TENANTS_FILE=/opt/moontower-hub/tenants.json
export INBOX_ROOT=/tmp/inbox PIXELTABLE_HOME=/tmp/pxt
export BLURB_ENABLED=false
export SPACES_BUCKET=x SPACES_KEY=x SPACES_SECRET=x   # required to construct the client, unused in dry-run
mkdir -p /tmp/inbox/ascndx-ai && cp some.pdf /tmp/inbox/ascndx-ai/
python worker.py run --tenant ascndx-ai --dry-run
```

Use a throwaway `PIXELTABLE_HOME` for this. Results computed with blurbs off are cached and
are not redone when blurbs are later turned on (see section 8).

**Environment** (`.env`, template in `.env.example`):

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `TENANTS_FILE` | yes in practice | `tenants.json` | the Hub's tenants file |
| `INBOX_ROOT` | no | `/var/lib/moontower-ingest/inbox` | rclone target, one subdirectory per slug |
| `SPACES_BUCKET` | yes | | same bucket as the Hub |
| `SPACES_REGION` | no | `nyc3` | |
| `SPACES_KEY`, `SPACES_SECRET` | yes | | same keys as the Hub |
| `BLURB_ENABLED` | no | `true` | `false`/`0`/`no` uploads plain text |
| `BLURB_PROVIDER` | no | `gradient` | `gradient` or `anthropic` |
| `GRADIENT_MODEL_ACCESS_KEY` | if gradient | | DO console → Gradient → Serverless Inference → model access keys |
| `GRADIENT_BASE_URL` | no | `https://inference.do-ai.run` | |
| `ANTHROPIC_API_KEY` | if anthropic | | |
| `BLURB_MODEL` | no | `anthropic-claude-haiku-4.5` (gradient), `claude-haiku-4-5` (anthropic) | the two providers use different model names |
| `DO_API_TOKEN` | no | | enables the indexing trigger; without it, the daily auto-index picks docs up |
| `PIXELTABLE_HOME` | no | `~/.pixeltable` | extraction and enrichment cache |
| `MAX_FILE_BYTES` | no | 52428800 (50 MB) | larger files are skipped (not applied to `.mbox`) |
| `MAX_MBOX_BYTES` | no | 21474836480 (20 GB) | size cap for `.mbox` files, which are streamed |
| `MBOX_CACHE_ROOT` | no | `/var/lib/moontower-ingest/mbox-cache` | per-thread docs rendered from `.mbox` files; must be outside `INBOX_ROOT` (rclone sync would delete it) |
| `MBOX_SKIP_LABELS` | no | `Spam,Trash` | messages carrying any of these Gmail labels are dropped |
| `MBOX_ATTACHMENT_MAX_BYTES` | no | 10485760 (10 MB) | PDF/DOCX/TXT/MD/HTML attachments up to this size get their text inlined |
| `MBOX_MAX_MESSAGE_BYTES` | no | 104857600 (100 MB) | a bigger single message keeps its headers and as much body as fits |

A missing blurb key does not fail the run. It logs a warning and uploads plain text.

**Deploy** (full steps in `deploy/DEPLOY.md`):

```bash
# code + env
rsync -av ./ root@<droplet>:/opt/moontower-ingest/
cd /opt/moontower-ingest
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env            # fill in
mkdir -p /var/lib/moontower-ingest/{inbox,pixeltable}

# rclone: authorize each Drive account on a machine with a browser,
#   rclone authorize "drive" --auth-no-open-browser
# then paste the token into rclone.conf on the droplet, using
# deploy/rclone.conf.example. Remote name = tenant slug.
rclone lsd <slug>:              # verify

# timers
cp deploy/moontower-drive-sync@.{service,timer} deploy/moontower-ingest.{service,timer} /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now moontower-drive-sync@<slug>.timer     # once per tenant
systemctl enable --now moontower-ingest.timer
```

Set `root_folder_id` on a remote to sync a single Drive folder instead of the whole Drive.
The sync unit excludes `xlsx, pptx, mp4, mov, avi, mkv, zip` and anything over 50 MB.

**CLI:**

```bash
python worker.py run                      # all tenants
python worker.py run --tenant <slug>      # one tenant
python worker.py run --tenant <slug> --dry-run
python worker.py status                   # tracked / uploaded / no-text-or-failed per tenant
```

`--dry-run` skips Spaces writes and the indexing trigger only. Extraction and blurb calls
still run and are still billed, and their results are cached for the real run. See section 8
for a caveat about dry runs and deletions.

**First run:** start one sync by hand (`systemctl start moontower-drive-sync@<slug>.service`),
then dry-run, then a real run, then `status`. Finish by searching through the Hub for a
phrase that exists only in a synced file.

### 4.2 Hub MCP server

```bash
cd /opt/moontower-hub
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp tenants.example.json tenants.json    # fill in client ids, prefixes, KB UUIDs
# create .env (variables below)
set -a; source .env; set +a
python server.py                        # Streamable HTTP on :3100
```

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `KEYCLOAK_REALM_URL` | no | `https://auth.moontower.cloud/realms/moontower` | issuer and JWKS source |
| `HUB_PUBLIC_URL` | no | `https://org-hub.moontower.cloud/mcp` | advertised resource URL |
| `HUB_AUDIENCE` | no | `HUB_PUBLIC_URL` | must equal the audience Keycloak puts in tokens |
| `SPACES_BUCKET`, `SPACES_KEY`, `SPACES_SECRET` | yes | | |
| `SPACES_REGION` | no | `nyc3` | |
| `DO_API_TOKEN` | yes | | sent as the bearer token to the KB retrieve endpoint |
| `DO_KB_API_BASE` | no | `https://kbaas.do-ai.run/v1` | |
| `PORT` | no | `3100` | |
| `TENANTS_FILE` | no | `tenants.json` | |

**Deploy:**

```bash
cp deploy/moontower-hub.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now moontower-hub
cp deploy/org-hub.moontower.cloud.nginx.conf /etc/nginx/sites-available/org-hub.moontower.cloud
ln -s /etc/nginx/sites-available/org-hub.moontower.cloud /etc/nginx/sites-enabled/
nginx -t && systemctl reload nginx
curl https://org-hub.moontower.cloud/.well-known/oauth-protected-resource   # JSON pointing at Keycloak
```

The nginx block proxies to `127.0.0.1:3100` with buffering and caching off and a one-hour
read timeout, because MCP Streamable HTTP holds long-lived streams.

**Keycloak:** one client per project. Tokens need the client id in `azp`, the granted
`kb:*` scopes in `scope`, and an audience equal to `HUB_AUDIENCE`. The audience comes from a
mapper on the `kb:read` client scope (Client scopes → `kb:read` → Mappers → `hub-audience`).

### 4.3 Adding a tenant (both services)

1. DO: create a Knowledge Base whose data source is the Spaces prefix `<slug>/docs/`. Enable
   the reranker on it (section 8).
2. Keycloak: create the project's client and assign `kb:read` (plus `kb:write`, `kb:delete`
   as wanted).
3. `tenants.json`: add an entry keyed by the client id. Restart `moontower-hub`.
4. rclone: add a remote named exactly `<slug>` and verify with `rclone lsd <slug>:`.
5. `systemctl enable --now moontower-drive-sync@<slug>.timer`. The existing ingest timer
   covers the new tenant automatically.
6. Run `worker.py run --tenant <slug>` once by hand and check `status`.

---

## 5. Implementation

### 5.1 Worker run, per tenant (`worker.py: run_tenant`)

1. **Scan** (`scan_inbox`): walk the inbox, keep files with a supported suffix (`.pdf .docx
   .md .markdown .txt .text .html .htm`), skip dotfiles and files over `MAX_FILE_BYTES`.
   An `.mbox` is exploded by `ingest/mbox.py` into one markdown doc per Gmail thread under
   `MBOX_CACHE_ROOT`; each thread is tracked as `<mbox rel path>/<thread id>.md`, titled
   with the thread subject, tagged `gmail`, `email` and its labels, doc-type `email-thread`.
   Result: `rel_path → SourceFile(abs_path, mtime, title, tags, doc_type)`.
2. **Deletions:** any tracked row whose file is gone gets its Spaces object tombstoned and
   its row deleted.
3. **New and changed:** a file is unchanged when its mtime equals the stored one. A changed
   file has its old row deleted (remembering the old key) and is reinserted. Inserting is
   what runs extraction and blurbs, so this is the slow step.
4. **Upload:** every row with no `uploaded_key` and a non-null `enriched` is uploaded.
   If the content changed, the new key differs from the old one and the old object is
   tombstoned, so stale copies do not pile up in search. Rows with null `enriched`
   (unsupported, empty or failed extraction) count as skipped.
5. **Index:** if anything was uploaded or tombstoned, trigger a KB indexing job.

A tenant that raises is logged and the loop moves on to the next tenant.

### 5.2 Modules

| Module | What it does | When it fails |
|---|---|---|
| `ingest/config.py` | loads tenants by slug, defines supported suffixes and the size cap | missing `TENANTS_FILE` aborts the run |
| `ingest/extract.py` | PDF via pypdf, DOCX via python-docx (heading styles become `#` headings, table rows become `a \| b \| c` lines), HTML with script/style/head/nav stripped, MD/TXT as-is; then whitespace normalization | returns `None` on error or under 20 characters of text (typical of scanned PDFs); file is skipped with a log line |
| `ingest/mbox.py` | Gmail Takeout `.mbox` → one markdown doc per thread (`X-GM-THRID`, or the `References` root for non-Gmail mail). Streams the file line by line, spills messages to per-thread JSONL, renders each thread oldest-first with a `## date — sender` heading per message. Plain body preferred over HTML, quoted replies stripped, attachments listed and small PDF/DOCX/text ones inlined. Re-explodes only when the mbox size/mtime change and rewrites only threads whose text changed, so unchanged threads are not re-blurbed | an unparseable message is skipped and counted; if the whole explode fails the last good set of threads is kept, so nothing is tombstoned |
| `ingest/sections.py` | heading or size based split, described in section 3 | pure function |
| `ingest/blurbs.py` | one `messages.create` per section: system prompt, plus the first 30,000 characters of the document as a cached block, plus the section (first 8,000 characters) as the user message; `max_tokens=150`, 3 SDK retries | that section is stored without a blurb; the document still uploads |
| `ingest/pipeline.py` | creates the Pixeltable dir, table and the two computed columns, all idempotent | |
| `ingest/uploader.py` | content-hash key, HEAD-based dedupe, restore if the same content was previously tombstoned, tombstone via metadata-replacing copy | exceptions propagate to the per-tenant handler |
| `ingest/kb_index.py` | `POST https://api.digitalocean.com/v2/gen-ai/indexing_jobs` with the KB UUID | logs a warning and returns `False`; never fatal |

**Prompt caching:** the document block carries `cache_control: ephemeral`, so calls after the
first for the same document read it from cache. Documents shorter than the model's minimum
cacheable length do not cache; those are also the cheapest documents.

**Idempotency** rests on two things: the mtime comparison (unchanged files are not touched at
all) and content-hash keys (re-uploading identical content is a no-op HEAD).

### 5.3 Hub

- `server.py` wires auth and defines the seven tools. Each tool resolves the tenant, checks
  one scope, and delegates to `SpacesStore` or `KBRetriever`.
- `tenancy.py` holds the security rule: the tenant comes from the validated token's `azp`
  (fallback `client_id`) claim. An unknown client is rejected. Each call logs a correlation
  id, tenant, client and subject.
- `storage.py: SpacesStore` builds keys as `<prefix>docs/<doc_id>` and rejects ids containing
  `..` or starting with `/`. `list` and `tags` issue one HEAD per object.
- `storage.py: KBRetriever` posts `{query, num_results: 10, alpha: 0.5, reranking: {enabled:
  true}}`. On a 400 it retries without reranking and logs a warning, because reranking is a
  KB-level setting in DO.

---

## 6. Using the data with an AI agent

### 6.1 Connecting

The Hub is a remote MCP server at `https://org-hub.moontower.cloud/mcp`. Clients discover
Keycloak from `/.well-known/oauth-protected-resource` and run a browser login.

```bash
# Claude Code
claude mcp add --transport http org-hub https://org-hub.moontower.cloud/mcp
# then /mcp inside Claude Code to authenticate

# Codex
codex mcp add <slug> --url https://org-hub.moontower.cloud/mcp
codex mcp login <slug>
```

In claude.ai, add it as a custom connector with the same URL.

Whatever client id the login ends up using must be a key in `tenants.json`, or every tool
call fails with "Unknown client". The tenant an agent sees is fixed by that mapping.

### 6.2 Tool reference

| Tool | Arguments | Scope | Returns |
|---|---|---|---|
| `search_documents` | `query`, `doc_type?`, `tags?` (list, any-match) | `kb:read` | `{tenant, query, results: [{text, score, doc_id, ingested}]}`: up to 10 ranked passages |
| `get_document` | `doc_id` | `kb:read` | `{doc_id, title, doc_type, tags, body}`, or `{doc_id, status: "deleted"}` |
| `list_documents` | `doc_type?`, `tag?` (single), `limit=100` | `kb:read` | `{tenant, count, documents: [{doc_id, title, doc_type, tags, modified}]}`, tombstones excluded |
| `list_tags` | none | `kb:read` | `{tenant, tags: [...]}` |
| `create_document` | `title`, `body`, `tags?`, `doc_type="note"` | `kb:write` | `{doc_id, status: "created" \| "duplicate", uri}` |
| `update_document` | `doc_id`, `body` | `kb:write` | `{doc_id, status: "updated"}`; same key, metadata kept |
| `delete_document` | `doc_id` | `kb:delete` | `{doc_id, status: "tombstoned"}` |

Things an agent builder should know:

- **Search returns passages, not documents.** Each `text` is a KB chunk. Because of the
  blurbs, a chunk usually opens with a sentence naming its document and section, which is
  what makes an isolated chunk interpretable.
- **`doc_id` in search results comes from KB chunk metadata** (`item_name`, else `file_id`).
  `get_document` expects the id relative to `<prefix>docs/`. Confirm on your KB that the two
  line up before relying on search → get chaining; if `item_name` carries a longer path,
  strip it to the filename.
- **Filters are applied after retrieval.** `doc_type` and `tags` filter the 10 retrieved
  passages by looking up each source document's Spaces metadata. A narrow filter can
  therefore return few or zero results even when matching documents exist. Put the
  distinguishing words in the query as well.
- **Writes are not instantly searchable.** `create_document` and `update_document` are
  visible to `get_document` and `list_documents` immediately, and to `search_documents` only
  after the next KB indexing run.
- **Do not `update_document` an ingested doc.** The worker owns `doc_type="document"`
  objects. The next time the Drive file changes, the worker uploads a new key and tombstones
  the one that was edited. Write a separate note instead and reference the source `doc_id`.

### 6.3 Recommended patterns

- **Answer a question:** `search_documents(query)` → read the passages → for the one or two
  best hits call `get_document(doc_id)` when the passage alone is not enough → answer and
  cite `title` and `doc_id`.
- **Scope to a Drive folder:** `list_tags()` once to learn the folder tags (they are the
  lowercased top-level Drive folder names), then `search_documents(query, tags=["contracts"])`.
- **Only source documents, or only agent notes:** `doc_type="document"` for Drive-ingested
  material, `doc_type="note"` for what agents wrote.
- **Browse instead of search:** `list_documents(tag=..., limit=...)` for "what do we have
  on X" questions, where an inventory beats ranked passages.
- **Write back:** `create_document(title, body, tags, doc_type="note")` for summaries,
  decisions and findings. Put the source `doc_id`s in the body so later retrieval can trace
  the note back.
- **Rephrase before giving up:** retrieval is hybrid lexical + semantic, so exact
  identifiers (party names, dates, IDs) work well. Try one identifier-heavy query and one
  descriptive query before concluding nothing exists.

### 6.4 System prompt snippet

```
You have access to the project's knowledge hub through the org-hub MCP tools.

- Before answering questions about the project's documents, contracts, policies or prior
  decisions, call search_documents. Do not answer those from memory.
- Search results are passages. Each usually begins with one sentence describing the
  document and section it came from; that sentence was added at indexing time and is not
  part of the original file. Use it for orientation and do not quote it as source text.
- When a passage is not enough to answer, call get_document with its doc_id and read the
  full text.
- Cite the document title and doc_id for every claim taken from the hub. If the hub has
  nothing relevant after two differently worded searches, say so.
- Documents with doc_type "document" are synced from Google Drive and are read-only for
  you. Record your own summaries and findings with create_document (doc_type "note"),
  and list the source doc_ids in the body. New notes become searchable after a delay.
```

---

## 7. Use cases

| Use case | How it maps onto the system |
|---|---|
| **Q&A over company documents** | Drive is the authoring surface people already use; agents answer from it with citations via `search_documents` → `get_document`. |
| **Contract and policy lookup** | The blurb prompt asks for party names, dates and IDs, so queries like "Acme termination notice period" land on the right clause even when the clause never names the contract. |
| **Folder-scoped research** | Top-level Drive folders become tags. Organize Drive as `Contracts/`, `Finance/`, `Product/` and agents can scope a search with `tags=[...]`. |
| **Agent memory** | Agents write notes with `create_document` and find them again by search in later sessions. `doc_type` keeps notes and source documents separable. |
| **Per-client assistants** | One tenant per client: separate Drive account, Spaces prefix, KB and Keycloak client. Isolation is enforced server-side from the token. |
| **Briefings and onboarding** | `list_documents(tag=...)` to inventory a topic, `get_document` on each, then write the digest back as a note. |
| **Keeping answers current** | Edits and deletions in Drive flow through within a sync + ingest cycle (about 40 minutes worst case to Spaces, plus indexing). |

---

## 8. Operations and known limits

**Timing.** Sync at :00/:30, ingest at :10/:40. A new Drive file reaches Spaces in 10 to 40
minutes. It reaches search when the KB indexes: minutes if the trigger works, otherwise the
next daily auto-index.

**Monitoring.**

```bash
python worker.py status
journalctl -u moontower-ingest.service -e
journalctl -u 'moontower-drive-sync@*' -e
journalctl -u moontower-hub -f
systemctl list-timers 'moontower-*'
```

**Not supported in v1.** Scanned or image-only PDFs (no OCR), `xlsx`/`pptx`, audio and video,
files over 50 MB. Google Sheets and Slides are excluded at the rclone step.

**Unverified against live DO APIs** (the code marks these itself):

- The indexing trigger endpoint in `ingest/kb_index.py`. Failure is non-fatal.
- The Hub's KB retrieve call needs reranking enabled on the KB in the DO console; otherwise
  it falls back to unreranked results with a log warning.

**Behaviours worth knowing** (from reading the code):

- **Enrichment results are permanent per file version.** A row computed with blurbs
  disabled, with a missing key, or during an API outage keeps its plain text. Turning blurbs
  on later does not redo it. To force a redo, `touch` the file in the inbox (next sync may
  reset the mtime, which also triggers a redo) or delete its row from the Pixeltable table.
- **A dry run consumes deletions and changes.** `--dry-run` still deletes the Pixeltable row
  for a file that left Drive, and still replaces the row of a changed file, while skipping
  the tombstone. The following real run no longer knows about the old object, so it stays
  live in Spaces. Avoid dry runs on a tenant that has pending deletions or edits, or clean
  up by hand with the Hub's `delete_document`.
- **Unfiltered search does not check tombstones.** `search_documents` only consults the
  `deleted` flag when `doc_type` or `tags` is passed. A tombstone changes metadata and leaves
  the object in Spaces, so a deleted document's passages can keep appearing in unfiltered
  search for as long as the KB has it indexed. `get_document` on such a hit returns
  `status: "deleted"`; agents should treat that as "ignore this passage".
- **`create_document` dedupes against tombstones too.** Re-creating a deleted note with
  identical title and body returns `duplicate` and the note stays deleted.
- **Listing cost.** `list_documents` and `list_tags` do one HEAD per object. Fine for
  hundreds of documents; `list_tags` walks up to 1,000.
- **`source` and `source-path` are stored but not returned** by any Hub tool. Surfacing them
  in `get_document` would let agents cite the original Drive path.
- **Blurb context is the first 30,000 characters** of the document. Sections deep inside a
  very long document are situated using only its opening.

**Planned later passes** (from the README): Whisper transcription as another computed column,
OCR for scanned PDFs, `xlsx`/`pptx` extractors, a manifest index object instead of per-object
HEADs.

---

## 9. Observed state on `moontower-pro` (2026-12-12)

A snapshot from reading the machine while writing this guide. Nothing here was changed.

- **This repo is ahead of the deployed copy.** `/opt/moontower-ingest` lacks two fixes
  present here: tombstoning the superseded object when a file's content changes
  (`worker.py`), and restoring a previously tombstoned object when the same content returns
  (`ingest/uploader.py`). Until deployed, an edited Drive file leaves its old version live
  in Spaces alongside the new one.
- **Tenant names differ between the two copies.** Deploy docs here mention
  `moontower-analytic` and `stapler-ai`; the live `tenants.json` and inbox have `ascndx-ai`,
  `guinn-partners` and `gelblaster`. The deployed sync unit also excludes `dmg` and `iso`.
- **`deploy/rclone.conf.example` here names a remote `[moontower-analytics]`** while
  `deploy/DEPLOY.md` says `moontower-analytic`. Remote names must equal slugs.
- **No `moontower-*` timers appeared in `systemctl list-timers`**, while
  `moontower-hub.service` is active. Scheduled sync and ingest may not be enabled; check
  with `systemctl list-timers 'moontower-*' --all`.
- **The Hub README refers to `.env.example`**, which does not exist in `/opt/moontower-hub`.
  Section 4.2 lists the variables.
- **The Hub's `.env` carries a commented-out `DO_KB_ACCESS_KEY`** that no code reads. The
  retriever sends `DO_API_TOKEN`, while its docstring says the retrieve endpoint wants a
  knowledge base access key. Worth confirming which credential is actually in use.
