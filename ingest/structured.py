"""
Structured data -> searchable text: CSV/TSV, JSON, JSONL, Parquet, logs.

Small tables are written out in full, one 'a | b | c' line per row (same
shape as XLSX).  Larger ones become a "data card": columns, types, ranges,
common values and sample rows.  Embedding millions of rows would cost a lot
and retrieve badly; a card makes the dataset findable, which is what a
search index can actually deliver.  It does not answer aggregate questions.

Files are streamed where the format allows it, and statistics stop after
STATS_ROWS rows, so cost stays bounded.  Cards say so when that happens.
"""

from __future__ import annotations

import csv
import json
import math
import re
from collections import Counter, deque
from collections.abc import Iterable, Iterator
from itertools import islice
from pathlib import Path

from .extract import _cell

FULL_ROWS = 2000            # same cap as a spreadsheet sheet
FULL_CHARS = 300_000        # ...unless the rows are huge (~50 sections)
SAMPLE_ROWS = 50
STATS_ROWS = 200_000
MAX_COLUMNS = 200           # JSON used as a map can have thousands of keys
MAX_DISTINCT = 1000         # per column, then we stop tracking common values
CELL_CHARS = 200            # in cards only
LOG_FULL_LINES = 200
LOG_EDGE_LINES = 50
LINE_CHARS = 500

_DATE = re.compile(r"\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}.*)?$")
_LEVEL = re.compile(r"\b(TRACE|DEBUG|INFO|NOTICE|WARN|WARNING|ERROR|CRITICAL|FATAL)\b", re.I)


def extract_structured(p: Path) -> str:
    suffix = p.suffix.lower()
    if suffix in (".csv", ".tsv"):
        return _table(_csv_rows(p, "\t" if suffix == ".tsv" else None))
    if suffix == ".parquet":
        return _parquet(p)
    if suffix in (".jsonl", ".ndjson"):
        return _table(_jsonl_rows(p))
    if suffix == ".json":
        return _json(p)
    if suffix == ".log":
        return _log(p)
    raise ValueError(f"not a structured type: {suffix}")


# -- readers: each yields one {column: text} dict per row ---------------------

def _csv_rows(p: Path, delimiter: str | None) -> Iterator[dict[str, str]]:
    csv.field_size_limit(10 * 1024 * 1024)
    with open(p, newline="", encoding="utf-8-sig", errors="replace") as f:
        if delimiter is None:
            header = f.readline()
            f.seek(0)
            # max() keeps the first on a tie, so a one-column file uses ','.
            delimiter = max(",;\t|", key=header.count)
        # NUL bytes make the csv module raise on some inputs.
        reader = csv.reader((line.replace("\x00", "") for line in f), delimiter=delimiter)
        columns = _unique(next(reader, []))
        for row in reader:
            if not any(c.strip() for c in row):
                continue
            while len(columns) < len(row):      # ragged row
                columns.append(f"column_{len(columns) + 1}")
            yield {c: _clean(v) for c, v in zip(columns, row)}


def _unique(header: list[str]) -> list[str]:
    out: list[str] = []
    for i, name in enumerate(header):
        name = base = _clean(name) or f"column_{i + 1}"
        n = 2
        while name in out:
            name, n = f"{base}_{n}", n + 1
        out.append(name)
    return out


def _jsonl_rows(p: Path) -> Iterator[dict[str, str]]:
    with open(p, encoding="utf-8-sig", errors="replace") as f:
        for line in f:
            if not line.strip():
                continue
            try:
                value = json.loads(line)
            except ValueError:
                value = {"unparsed_line": line.strip()}
            yield _flatten(value)


def _flatten(value, prefix: str = "") -> dict[str, str]:
    """{"a": {"b": 1}} -> {"a.b": "1"}; lists stay JSON in a single cell."""
    if not isinstance(value, dict):
        text = json.dumps(value, ensure_ascii=False) if isinstance(value, list) else _cell(value)
        return {prefix or "value": _clean(text)}
    out: dict[str, str] = {}
    for key, v in value.items():
        out.update(_flatten(v, f"{prefix}.{key}" if prefix else str(key)))
    return out


def _parquet(p: Path) -> str:
    import pyarrow.parquet as pq

    with pq.ParquetFile(p) as f:
        def rows() -> Iterator[dict[str, str]]:
            for batch in f.iter_batches(batch_size=2000):
                for row in batch.to_pylist():
                    yield {k: _parquet_cell(v) for k, v in row.items()}
        return _table(rows(), total=f.metadata.num_rows)


def _parquet_cell(v) -> str:
    if isinstance(v, bytes):
        return f"<{len(v)} bytes>"
    if isinstance(v, (dict, list)):
        return _clean(json.dumps(v, ensure_ascii=False, default=str))
    return _clean(_cell(v))


def _json(p: Path) -> str:
    try:
        data = json.loads(p.read_text(encoding="utf-8-sig", errors="replace"))
    except ValueError:
        # Firehose and many exports write JSON Lines into .json files. Only
        # accept that if the first line really is a record on its own.
        with open(p, encoding="utf-8-sig", errors="replace") as f:
            first = next((line for line in f if line.strip()), "")
        if not isinstance(json.loads(first), dict):
            raise
        return _table(_jsonl_rows(p))
    if _is_records(data):
        return _table(_flatten(r) for r in data)
    if isinstance(data, dict) and any(_is_records(v) for v in data.values()):
        # {"meta": ..., "items": [{...}, ...]}: the usual API export shape.
        parts = []
        rest = {k: v for k, v in data.items() if not _is_records(v)}
        if rest:
            parts.append(_dump(rest))
        for key, value in data.items():
            if _is_records(value):
                parts += [f"## {key}", _table(_flatten(r) for r in value)]
        return "\n\n".join(parts)
    return _dump(data)


def _is_records(value) -> bool:
    return isinstance(value, list) and bool(value) and all(isinstance(v, dict) for v in value)


def _dump(value) -> str:
    text = json.dumps(value, ensure_ascii=False, indent=1)
    if len(text) > FULL_CHARS:
        return text[:FULL_CHARS] + f"\n\n[truncated at {FULL_CHARS} characters]"
    return text


# -- tables -------------------------------------------------------------------

def _table(rows: Iterable[dict[str, str]], total: int | None = None) -> str:
    rows = iter(rows)
    head = list(islice(rows, FULL_ROWS + 1))
    if not head:
        return ""
    if len(head) <= FULL_ROWS:
        columns = _columns(head)
        if len(columns) <= MAX_COLUMNS:
            lines = [" | ".join(columns)]
            lines += [" | ".join(r.get(c, "") for c in columns) for r in head]
            if sum(map(len, lines)) <= FULL_CHARS:
                return "\n\n".join(lines)
    return _card(head, rows, total)


def _columns(rows: Iterable[dict[str, str]]) -> list[str]:
    seen: dict[str, None] = {}
    for r in rows:
        seen.update(dict.fromkeys(r))
    return list(seen)


def _card(head: list[dict[str, str]], rest: Iterator[dict[str, str]],
          total: int | None) -> str:
    stats: dict[str, _Column] = {}
    dropped: set[str] = set()
    profiled = 0

    def profile(row: dict[str, str]) -> None:
        for name, value in row.items():
            col = stats.get(name)
            if col is None:
                if len(stats) >= MAX_COLUMNS:
                    if len(dropped) < 100_000:
                        dropped.add(name)
                    continue
                col = stats[name] = _Column()
            if value:
                col.add(value)

    for row in head:
        profile(row)
        profiled += 1
    for row in islice(rest, STATS_ROWS - profiled):
        profile(row)
        profiled += 1
    if total is None:
        total = profiled + sum(1 for _ in rest)     # count only, no statistics

    parts = [f"Dataset with {total} rows and {len(stats) + len(dropped)} columns. "
             "This is a summary with sample rows, not the full data."]
    if profiled < total:
        parts.append(f"Column statistics cover the first {profiled} rows.")
    parts.append("## Columns")
    parts += [f"- {name}: {col.describe(profiled)}" for name, col in stats.items()]
    if dropped:
        parts.append(f"[{len(dropped)} more columns not shown]")
    sample = head[:SAMPLE_ROWS]
    columns = [c for c in _columns(sample) if c in stats]
    parts += ["## Sample rows", " | ".join(columns)]
    parts += [" | ".join(_short(r.get(c, "")) for c in columns) for r in sample]
    return "\n\n".join(parts)


class _Column:
    """Running statistics for one column."""

    def __init__(self) -> None:
        self.filled = 0
        self.numeric = self.dates = True
        self.lo = self.hi = None            # numeric range
        self.first = self.last = None       # date range (ISO sorts as text)
        self.values: Counter | None = Counter()

    def add(self, value: str) -> None:
        self.filled += 1
        if self.numeric:
            n = _number(value)
            if n is None:
                self.numeric = False
            else:
                self.lo = n if self.lo is None else min(self.lo, n)
                self.hi = n if self.hi is None else max(self.hi, n)
        if self.dates:
            if _DATE.match(value):
                self.first = value if self.first is None else min(self.first, value)
                self.last = value if self.last is None else max(self.last, value)
            else:
                self.dates = False
        if self.values is not None:
            self.values[_short(value)] += 1
            if len(self.values) > MAX_DISTINCT:
                self.values = None

    def describe(self, rows: int) -> str:
        if not self.filled:
            return "always empty"
        if self.dates:
            out = f"date, {self.first} to {self.last}"
        elif self.numeric:
            out = f"number, {_cell(self.lo)} to {_cell(self.hi)}"
        else:
            out = "text"
        if self.values is None:
            out += f", more than {MAX_DISTINCT} distinct values"
        else:
            out += f", {len(self.values)} distinct"
            # Common values only mean something when values actually repeat.
            if len(self.values) <= self.filled / 2:
                out += ", most common: " + ", ".join(
                    v for v, _ in self.values.most_common(10))
        if self.filled < rows:
            out += f", {100 * (rows - self.filled) / rows:.0f}% empty"
        return out


def _number(value: str) -> float | None:
    # '00123' is an identifier (zip code, account number), not a quantity.
    if re.match(r"-?0\d", value):
        return None
    try:
        n = float(value)
    except ValueError:
        return None
    return n if math.isfinite(n) else None


def _clean(text: str) -> str:
    return " ".join(text.split())


def _short(text: str, limit: int = CELL_CHARS) -> str:
    return text if len(text) <= limit else text[:limit] + "…"


# -- logs ---------------------------------------------------------------------

def _log(p: Path) -> str:
    levels: Counter = Counter()
    head: list[str] = []
    tail: deque[str] = deque(maxlen=LOG_EDGE_LINES)
    total = 0
    with open(p, errors="replace") as f:
        for line in f:
            line = line.rstrip()
            if not line:
                continue
            total += 1
            if m := _LEVEL.search(line[:LINE_CHARS]):
                levels[m.group(1).upper()] += 1
            if len(head) < LOG_FULL_LINES:
                head.append(_short(line, LINE_CHARS))
            tail.append(_short(line, LINE_CHARS))
    if not total:
        return ""
    parts = [f"Log file with {total} lines."]
    if levels:
        parts.append("Lines by level: " + ", ".join(
            f"{k} {v}" for k, v in levels.most_common()))
    if total <= LOG_FULL_LINES:
        return "\n\n".join(parts + head)
    return "\n\n".join(parts + ["## First lines", *head[:LOG_EDGE_LINES],
                                "## Last lines", *tail])
