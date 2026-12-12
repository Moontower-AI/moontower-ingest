"""
Best-effort trigger of a DO Knowledge Base indexing job after a batch of
uploads. Auto-indexing runs at most once daily (arch doc §2.2 warning);
triggering a job makes new Drive docs searchable within minutes instead.

!! VERIFY ON DEPLOY (arch doc V6) !!
Endpoint below follows the DO GenAI public API shape
(POST /v2/gen-ai/indexing_jobs with knowledge_base_uuid); confirm against
the current API reference / `doctl` on first deploy. Failure here is
NON-FATAL by design: docs are already safely in Spaces and the daily
auto-index will pick them up regardless.

Note: an indexing job covers ALL data sources of the KB (no per-source
selection), so one trigger per tenant-batch is the right granularity.
"""

from __future__ import annotations

import logging
import os

import httpx

log = logging.getLogger("ingest.kb_index")

API = "https://api.digitalocean.com/v2/gen-ai/indexing_jobs"


def trigger_indexing(kb_id: str | None) -> bool:
    token = os.environ.get("DO_API_TOKEN")
    if not token or not kb_id:
        log.info("KB indexing trigger skipped (no DO_API_TOKEN or kb_id); "
                 "daily auto-index will pick the docs up")
        return False
    try:
        resp = httpx.post(
            API,
            headers={"Authorization": f"Bearer {token}"},
            json={"knowledge_base_uuid": kb_id, "data_source_uuids": []},
            timeout=30,
        )
        if resp.is_error:
            log.warning("KB indexing trigger failed %s: %s — VERIFY endpoint "
                        "(arch doc V6); auto-index will still run daily",
                        resp.status_code, resp.text[:300])
            return False
        log.info("KB %s indexing job started", kb_id)
        return True
    except Exception as e:
        log.warning("KB indexing trigger errored: %s (non-fatal)", e)
        return False
