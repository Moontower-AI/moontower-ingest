"""
Progress reporting for one-off runs (`worker.py oneoff`).

Two outputs, same events:
  * the terminal: a live, redrawn status line on a TTY; plain timestamped
    lines when piped or under systemd (so logs stay readable);
  * progress.json next to the run's staging dir, rewritten at most every
    PROGRESS_FILE_EVERY seconds, which `worker.py oneoff-status` prints
    from another shell (e.g. a run you detached from over SSH).
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

STAGES = ["Resolve", "Pull", "Source", "Ingest", "Upload"]
PROGRESS_FILE_EVERY = 2.0


def _fmt_bytes(n: float | None) -> str:
    if not n:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _fmt_secs(s: float | None) -> str:
    if s is None:
        return "-"
    s = int(s)
    return f"{s // 3600}:{s % 3600 // 60:02d}:{s % 60:02d}" if s >= 3600 else f"{s // 60}:{s % 60:02d}"


def _bar(frac: float, width: int = 12) -> str:
    frac = max(0.0, min(1.0, frac))
    done = int(round(frac * width))
    return "#" * done + "-" * (width - done)


class Progress:
    def __init__(self, state_file: Path | None, *, quiet: bool = False,
                 stream=None):
        self.stream = stream or sys.stdout
        self.tty = self.stream.isatty() and not quiet
        self.quiet = quiet
        self.state_file = state_file
        self.started = time.time()
        self.state: dict = {
            "pid": os.getpid(),
            "started": self.started,
            "stage": None,
            "line": "",
            "done": False,
        }
        self._last_write = 0.0
        self._live = False
        # ingest-stage bookkeeping
        self._n_files = 0
        self._file_idx = 0
        self._file = ""
        self._skipped = 0
        self._n_up = 0

    # -- low-level output ---------------------------------------------------
    def _emit(self, line: str, *, final: bool = False) -> None:
        """final=True: a line that stays (stage header, summary).
        final=False: a live update (redrawn on TTY, printed sparsely otherwise)."""
        self.state["line"] = line
        self._save(force=final)
        if self.quiet and not final:
            return
        if self.tty:
            if final:
                self.stream.write("\r\x1b[K" + line + "\n")
                self._live = False
            else:
                self.stream.write("\r\x1b[K" + line[: _term_width() - 1])
                self._live = True
            self.stream.flush()
        elif final or not self.quiet:
            stamp = time.strftime("%H:%M:%S")
            self.stream.write(f"{stamp} {line}\n")
            self.stream.flush()

    def _save(self, force: bool = False) -> None:
        if self.state_file is None:
            return
        now = time.time()
        if not force and now - self._last_write < PROGRESS_FILE_EVERY:
            return
        self._last_write = now
        self.state["updated"] = now
        tmp = self.state_file.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(self.state, indent=2))
            tmp.replace(self.state_file)
        except OSError:
            pass  # progress is best-effort, never fails a run

    def _stage(self, name: str) -> str:
        i = STAGES.index(name) + 1
        self.state["stage"] = name
        return f"[{i}/{len(STAGES)}] {name:<8}"

    # -- stages -------------------------------------------------------------
    def info(self, stage: str, msg: str) -> None:
        self._emit(f"{self._stage(stage)} {msg}", final=True)

    def transfer(self, stage: str, stats: dict) -> None:
        """rclone stats dict (from --use-json-log): bytes, totalBytes,
        transfers, totalTransfers, speed, eta."""
        total = stats.get("totalBytes") or 0
        done = stats.get("bytes") or 0
        frac = done / total if total else 1.0
        n = stats.get("totalTransfers") or 0
        line = (f"{self._stage(stage)} {stats.get('transfers', 0)}/{n} files, "
                f"{_fmt_bytes(done)}/{_fmt_bytes(total)}  {_bar(frac)} {frac:4.0%}  "
                f"{_fmt_bytes(stats.get('speed'))}/s  eta {_fmt_secs(stats.get('eta'))}")
        self.state["transfer"] = {k: stats.get(k) for k in
                                  ("bytes", "totalBytes", "transfers", "totalTransfers",
                                   "speed", "eta", "errors")}
        if self.tty:
            self._emit(line)
        else:
            # plain mode: one line per rclone stats tick is fine (2 s apart)
            self.state["line"] = line
            self._save()
            if not self.quiet:
                self._emit(line)

    # -- ingest (called from worker.run_tenant) -------------------------------
    def ingest_start(self, n: int, cached: int = 0) -> None:
        self._n_files = n
        extra = f" ({cached} unchanged, cached)" if cached else ""
        self._emit(f"{self._stage('Ingest')} {n} new/changed file(s){extra}", final=True)

    def ingest_file(self, i: int, rel_path: str) -> None:
        self._file_idx, self._file = i, rel_path
        self.state["ingest"] = {"file": rel_path, "index": i + 1, "total": self._n_files}
        line = f"{self._stage('Ingest')} {i + 1}/{self._n_files}  {rel_path}  extracting"
        if self.tty:
            self._emit(line)
        else:
            self._emit(f"{self._stage('Ingest')} {i + 1}/{self._n_files}  {rel_path}")

    def section(self, i: int, total: int) -> None:
        """blurbs.set_section_hook target: called before each blurb call."""
        self.state["ingest"] = {"file": self._file, "index": self._file_idx + 1,
                                "total": self._n_files, "section": i + 1,
                                "sections": total}
        if self.tty:
            self._emit(f"{self._stage('Ingest')} {self._file_idx + 1}/{self._n_files}  "
                       f"{self._file}  blurbs {i + 1}/{total} sections")
        else:
            self._save()

    def ingest_done(self) -> None:
        self._emit(f"{self._stage('Ingest')} {self._n_files}/{self._n_files} done", final=True)

    # -- upload ---------------------------------------------------------------
    def upload_start(self, n: int) -> None:
        self._n_up = n

    def upload_doc(self, i: int, rel_path: str) -> None:
        self.state["upload"] = {"index": i + 1, "total": self._n_up, "file": rel_path}
        if self.tty:
            self._emit(f"{self._stage('Upload')} docs {i + 1}/{self._n_up}  {rel_path}")
        else:
            self._save()

    def note_skipped(self, rel_path: str) -> None:
        self._skipped += 1

    def upload_done(self) -> None:
        self._emit(f"{self._stage('Upload')} docs {self._n_up}/{self._n_up} done", final=True)

    # -- end ------------------------------------------------------------------
    def finish(self, summary: dict, ok: bool = True) -> None:
        took = time.time() - self.started
        self.state.update(done=True, ok=ok, summary=summary, took=took)
        if ok:
            parts = [f"{v} {k}" for k, v in summary.items()]
            self._emit(f"Done in {_fmt_secs(took)}: " + ", ".join(parts), final=True)
        else:
            self._emit(f"Failed after {_fmt_secs(took)}: {summary.get('error')}", final=True)
        self._save(force=True)


def _term_width() -> int:
    try:
        return os.get_terminal_size().columns
    except OSError:
        return 120


def print_status(state_file: Path) -> int:
    """`worker.py oneoff-status`: render a progress.json written by a run."""
    if not state_file.exists():
        print(f"no progress file at {state_file} (run not started here?)")
        return 1
    st = json.loads(state_file.read_text())
    age = time.time() - st.get("updated", st.get("started", 0))
    running = not st.get("done") and _pid_alive(st.get("pid"))
    status = ("running" if running else
              "finished" if st.get("ok") else
              "failed" if st.get("done") else "stopped (process gone)")
    print(f"status : {status}  (updated {int(age)}s ago, pid {st.get('pid')})")
    print(f"stage  : {st.get('stage')}")
    print(f"now    : {st.get('line')}")
    if st.get("summary"):
        print("summary: " + ", ".join(f"{v} {k}" for k, v in st["summary"].items()))
    return 0


def _pid_alive(pid) -> bool:
    if not pid:
        return False
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError):
        return False
