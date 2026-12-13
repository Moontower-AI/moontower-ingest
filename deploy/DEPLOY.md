# Deploying the ingestion worker to the droplet

Target layout (mirrors the Hub at `/opt/moontower-hub`):

```
/opt/moontower-ingest/            code + .venv + .env (+ sources.json, source-credentials)
/var/lib/moontower-ingest/
    inbox/<tenant-slug>/          rclone sync target, one dir per tenant
    work/                         temp S3 downloads, emptied after every batch
    pixeltable/                   extraction/enrichment state (PIXELTABLE_HOME)
```

## 1. Code + Python env

```bash
rsync -av ingestion-worker/ root@<droplet>:/opt/moontower-ingest/
ssh root@<droplet>
cd /opt/moontower-ingest
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env    # fill in: Spaces keys (copy from the Hub's .env),
                        # GRADIENT_MODEL_ACCESS_KEY, DO_API_TOKEN
mkdir -p /var/lib/moontower-ingest/{inbox,pixeltable}
```

Get the Gradient key: DO console → **Gradient AI Platform → Serverless
Inference → Create model access key**. That's the only new credential;
Spaces keys and DO_API_TOKEN are the same ones the Hub already uses.

## 2. rclone

```bash
apt-get install -y rclone       # or the rclone.org script for latest
```

## 3. Authorize the three Drive accounts (one-time, interactive)

The droplet has no browser, so use rclone's headless flow. **On your Mac**
(install rclone there too: `brew install rclone`):

```bash
rclone authorize "drive" --auth-no-open-browser  # prints a URL; open it,
                                                 # sign in as THE WORKSPACE
                                                 # ACCOUNT for this tenant,
                                                 # approve read-only access
# it prints a token JSON blob -> copy it
```

**On the droplet**, put the blob into `/root/.config/rclone/rclone.conf`
using `deploy/rclone.conf.example` as the template. Repeat per account:
`ascndx-ai`, `moontower-analytic`, `stapler-ai` — remote names must equal the
tenant slugs in tenants.json exactly.

Verify each: `rclone lsd ascndx-ai:` should list that Drive's folders.

Tip: to sync only one folder per Drive (recommended — keeps junk out of
the KB), set `root_folder_id` in the remote config to the folder id from
its Drive URL.

## 4. systemd units

```bash
cp deploy/moontower-drive-sync@.{service,timer} /etc/systemd/system/
cp deploy/moontower-ingest.{service,timer} /etc/systemd/system/
systemctl daemon-reload
for t in ascndx-ai moontower-analytic stapler-ai; do
    systemctl enable --now moontower-drive-sync@$t.timer
done
systemctl enable --now moontower-ingest.timer
```

## 5. Bucket sources: DigitalOcean Spaces or S3 (optional)

In the DO console, create a **Limited Access** Spaces key with **Read** on just
the tenant's source bucket. Do not reuse the Hub's key: the worker never needs
to write to a source. Notes:

- The permission covers the whole bucket; `prefix` and `include` narrow what is
  ingested, not what the key can read.
- DO does not allow limited keys on a bucket that has a bucket policy.
- The source bucket must differ from `SPACES_BUCKET`, or the worker would ingest
  its own output. `sources.json` is rejected otherwise.

For AWS S3 instead, use `"type": "s3"` and an IAM user with `s3:ListBucket` on
the bucket and `s3:GetObject` on its objects (plus `kms:Decrypt` for
customer-managed KMS keys).

On the droplet, put the keys in a credentials file, one profile per tenant,
and describe the source in `sources.json` (keyed by tenant slug):

```bash
cd /opt/moontower-ingest
cat > source-credentials <<'EOF'
[ascndx-ai-source]
# boto3 uses the aws_* names for Spaces keys too
aws_access_key_id = ...
aws_secret_access_key = ...
EOF
chmod 600 source-credentials
cp sources.example.json sources.json      # edit bucket, prefix, region, profile
mkdir -p /var/lib/moontower-ingest/work
```

Uncomment `SOURCES_FILE`, `AWS_SHARED_CREDENTIALS_FILE` and `WORK_DIR` in
`.env`. No extra systemd unit is needed. Before the first run, look at the
inventory; every section of every document is a paid model call:

```bash
set -a && source .env && set +a
.venv/bin/python worker.py plan --tenant ascndx-ai
```

Set `prefix` to its final value from the start and roll out gradually with
`"include": ["contracts/**"]`, adding patterns over time. Documents are tracked
by their path relative to `prefix`, so changing `prefix` or `name` later
re-ingests (and re-bills) everything.

## 6. First run — do it by hand, watch it

```bash
systemctl start moontower-drive-sync@ascndx-ai.service   # pull files now
cd /opt/moontower-ingest && set -a && source .env && set +a
.venv/bin/python worker.py run --tenant ascndx-ai --dry-run   # no writes
.venv/bin/python worker.py run --tenant ascndx-ai             # real upload
.venv/bin/python worker.py status
```

Then confirm end-to-end: in Claude (org-hub connector),
`search_documents` for something that only exists in a synced Drive file.
Remember indexing lag: if the KB indexing trigger logs a warning (endpoint
unverified — arch doc V6), results appear after the next daily auto-index.

## Verify-on-deploy checklist

- [ ] `worker.py run --dry-run` extracts + enriches without errors
- [ ] Blurbs actually present: `rclone`d doc in Spaces starts with a
      context sentence (check via Hub `get_document`)
- [ ] Prompt caching working: second+ sections of a doc show
      `cache_read_input_tokens > 0` (log a sample response, or check DO
      usage dashboard — cached input should dominate)
- [ ] KB indexing trigger returns 2xx (else fix endpoint in
      `ingest/kb_index.py` against current DO API ref — non-fatal until then)
- [ ] Cross-check tombstones: delete a test file from Drive, wait a cycle,
      confirm the doc disappears from Hub `list_documents`
