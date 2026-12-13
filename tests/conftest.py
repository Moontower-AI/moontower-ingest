"""Real Pixeltable (throwaway home) + moto-mocked S3. No network, no model calls."""

import os
import sys
import tempfile
from pathlib import Path

# Must be set before pixeltable/boto3 are used anywhere.
os.environ["PIXELTABLE_HOME"] = tempfile.mkdtemp(prefix="pxt-test-")
os.environ["BLURB_ENABLED"] = "false"
os.environ["AWS_ACCESS_KEY_ID"] = os.environ["AWS_SECRET_ACCESS_KEY"] = "test"
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
for var in ("DO_API_TOKEN", "SOURCES_FILE", "AWS_PROFILE", "WORK_DIR", "SPACES_BUCKET"):
    os.environ.pop(var, None)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import boto3
import pixeltable as pxt
import pytest
from moto import mock_aws

import worker
from ingest import pipeline
from ingest.config import S3SourceConfig, Tenant
from ingest.sources import DriveSource, S3Source
from ingest.uploader import SpacesUploader

SRC, OUT = "source-bucket", "spaces-bucket"


@pytest.fixture
def table():
    pxt.drop_table(pipeline.TABLE, if_not_exists="ignore", force=True)
    return pipeline.get_table()


class Env:
    def __init__(self, table, s3, inbox_root):
        self.table, self.s3 = table, s3
        self.tenant = Tenant("acme", "acme/", None)
        self.inbox = inbox_root / "acme"
        self.inbox.mkdir()
        self.s3_source = S3Source(
            self.tenant, S3SourceConfig(name="main", bucket=SRC, prefix="docs/"), client=s3)
        self.drive = DriveSource(self.tenant)

    def put(self, name, text):
        self.s3.put_object(Bucket=SRC, Key=f"docs/{name}", Body=text.encode())

    def rm(self, name):
        self.s3.delete_object(Bucket=SRC, Key=f"docs/{name}")

    def run(self, source=None, dry_run=False, **kw):
        up = SpacesUploader(OUT, "nyc3", "k", "s", dry_run=dry_run)
        up.s3 = self.s3
        return worker.run_source(self.table, up, self.tenant, source or self.s3_source, **kw)

    def objects(self):
        """key -> (body, metadata) for everything in Spaces."""
        out = {}
        for o in self.s3.list_objects_v2(Bucket=OUT).get("Contents", []):
            r = self.s3.get_object(Bucket=OUT, Key=o["Key"])
            out[o["Key"]] = (r["Body"].read().decode(), r["Metadata"])
        return out

    def live(self):
        return sorted(b for b, m in self.objects().values() if m["deleted"] == "false")

    def rows(self):
        t = self.table
        return list(t.select(t.source, t.rel_path, t.version, t.uploaded_key,
                             t.prev_key, t.abs_path).order_by(t.rel_path).collect())


@pytest.fixture
def env(table, tmp_path, monkeypatch):
    (tmp_path / "inbox").mkdir()
    (tmp_path / "work").mkdir()
    monkeypatch.setenv("INBOX_ROOT", str(tmp_path / "inbox"))
    monkeypatch.setenv("WORK_DIR", str(tmp_path / "work"))
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=SRC)
        s3.create_bucket(Bucket=OUT)
        yield Env(table, s3, tmp_path / "inbox")
