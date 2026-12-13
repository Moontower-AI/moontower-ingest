import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest import structured
from ingest.config import SUPPORTED_SUFFIXES, STRUCTURED_SUFFIXES
from ingest.extract import extract_text


def ext(tmp_path, name, content):
    p = tmp_path / name
    p.write_bytes(content if isinstance(content, bytes) else content.encode())
    return extract_text(str(p))


def test_drive_types_unchanged():
    assert not SUPPORTED_SUFFIXES & STRUCTURED_SUFFIXES


def test_small_csv_in_full(tmp_path):
    out = ext(tmp_path, "a.csv", '﻿name,note,name\nAcme,"multi\nline, quoted",x\n\nBeta,,y,extra\n')
    assert out.split("\n\n") == [
        "name | note | name_2 | column_4", "Acme | multi line, quoted | x |", "Beta |  | y | extra"]


@pytest.mark.parametrize("name,sep", [("a.csv", ";"), ("a.csv", "|"), ("a.tsv", "\t")])
def test_delimiters(tmp_path, name, sep):
    out = ext(tmp_path, name, f"customer{sep}city\nAcme Corp{sep}Austin, TX\n")
    assert out == "customer | city\n\nAcme Corp | Austin, TX"


def test_large_csv_becomes_card(tmp_path):
    rows = "".join(f"{i},{'open' if i % 2 else 'closed'},2026-01-{i % 28 + 1:02d},0{i % 9},\n"
                   for i in range(5000))
    out = ext(tmp_path, "big.csv", "id,status,day,zip,blank\n" + rows)
    assert "Dataset with 5000 rows and 5 columns" in out
    assert "- id: number, 0 to 4999, more than 1000 distinct values" in out
    assert "- status: text, 2 distinct, most common: closed, open" in out
    assert "- day: date, 2026-01-01 to 2026-01-28" in out
    assert "- zip: text" in out
    assert "- blank: always empty" in out
    assert "4999 |" not in out
    assert len(out) < 10_000


def test_statistics_are_bounded_but_row_count_is_exact(tmp_path, monkeypatch):
    monkeypatch.setattr(structured, "STATS_ROWS", 3000)
    out = ext(tmp_path, "big.csv", "n\n" + "\n".join(map(str, range(5000))))
    assert "Dataset with 5000 rows" in out
    assert "first 3000 rows" in out
    assert "0 to 2999" in out


def test_few_but_huge_rows_become_card(tmp_path):
    out = ext(tmp_path, "a.jsonl", "\n".join(
        json.dumps({"id": i, "text": f"{i} " + "word " * 2000}) for i in range(100)))
    assert "Dataset with 100 rows" in out and len(out) < 50_000


def test_json_shapes(tmp_path):
    records = [{"id": 1, "who": {"name": "Acme"}}, {"id": 2, "tags": ["a", "b"]}]
    table = 'id | who.name | tags\n\n1 | Acme |\n\n2 |  | ["a", "b"]'
    assert ext(tmp_path, "a.json", json.dumps(records)) == table
    assert ext(tmp_path, "b.json", "\n".join(map(json.dumps, records))) == table   # JSONL in .json
    wrapped = ext(tmp_path, "c.json", json.dumps({"exported": "2026-01-01", "items": records}))
    assert "exported" in wrapped and "## items" in wrapped and table in wrapped
    assert '"retries": 3' in ext(tmp_path, "d.json", '{"service": {"retries": 3, "name": "hub"}}')


def test_broken_json_is_skipped(tmp_path):
    assert ext(tmp_path, "a.json", '{"truncated": [1, 2, 3, 4, 5, 6, 7') is None


def test_jsonl_keeps_bad_lines(tmp_path):
    out = ext(tmp_path, "a.jsonl", '{"event": "login"}\nnot json at all\n')
    assert "login" in out and "not json at all" in out


def test_parquet(tmp_path):
    def write(n):
        pq.write_table(pa.table({"id": list(range(n)), "blob": [b"abc"] * n,
                                 "price": [1.5] * n}), tmp_path / "t.parquet")
        return extract_text(str(tmp_path / "t.parquet"))
    assert write(2).split("\n\n")[:2] == ["id | blob | price", "0 | <3 bytes> | 1.5"]
    assert "Dataset with 3000 rows and 3 columns" in write(3000)


def test_map_like_json_is_capped(tmp_path):
    out = ext(tmp_path, "a.jsonl", "\n".join(json.dumps({f"k{i}": "v"}) for i in range(1000)))
    assert "1000 columns" in out and "[800 more columns not shown]" in out


def test_log(tmp_path):
    lines = [f"2026-01-01 {'ERROR' if i % 10 == 0 else 'INFO'} event {i}" for i in range(1000)]
    out = ext(tmp_path, "a.log", "\n".join(lines))
    assert "1000 lines" in out and "INFO 900, ERROR 100" in out
    assert "event 0\n" in out and "event 999" in out and "event 500" not in out


def test_empty_files(tmp_path):
    for name in ("a.csv", "a.jsonl", "a.log", "a.json"):
        assert ext(tmp_path, name, "") is None
