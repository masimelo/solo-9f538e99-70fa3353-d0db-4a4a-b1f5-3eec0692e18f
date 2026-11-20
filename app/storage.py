"""SQLite archive for complete traces.

A trace is written in a single transaction: the trace row, every span row,
its outgoing OTLP link references and the archive bookkeeping either all land
or none do.  Only after ``commit()`` returns does the sampler release the
trace's slot.

The ``span_links`` table is the reverse index used to answer "which archived
spans in *other* traces link to this producer trace/span?".  New archives
maintain it synchronously inside the write transaction; spans archived before
the index existed (old volumes) are indexed by a background backfill that
walks ``archived_spans`` by rowid in batches of at most 64 spans and commits
its progress after every batch, so a restart resumes where it stopped.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Optional

from .models import SpanRecord
from .otlp import extract_links

# Hard cap on how many historical spans one backfill batch may read.
MAX_BACKFILL_BATCH = 64

SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS archived_traces (
    trace_id        TEXT PRIMARY KEY,
    first_seen_ns   INTEGER NOT NULL,
    last_span_ns    INTEGER NOT NULL,
    archived_at_ns  INTEGER NOT NULL,
    span_count      INTEGER NOT NULL,
    error_count     INTEGER NOT NULL,
    root_name       TEXT,
    root_span_id    TEXT,
    service_names   TEXT NOT NULL DEFAULT '[]',
    min_start_ns    INTEGER,
    max_end_ns      INTEGER,
    duration_ns     INTEGER
);

CREATE TABLE IF NOT EXISTS archived_spans (
    trace_id        TEXT NOT NULL,
    span_id         TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    parent_span_id  TEXT,
    name            TEXT NOT NULL DEFAULT '',
    kind            TEXT NOT NULL DEFAULT 'UNSPECIFIED',
    status_code     TEXT NOT NULL DEFAULT 'UNSET',
    status_message  TEXT NOT NULL DEFAULT '',
    service_name    TEXT,
    start_time_ns   INTEGER,
    end_time_ns     INTEGER,
    duration_ns     INTEGER,
    event_count     INTEGER NOT NULL DEFAULT 0,
    link_count      INTEGER NOT NULL DEFAULT 0,
    attributes_json TEXT NOT NULL DEFAULT '{}',
    resource_json   TEXT NOT NULL DEFAULT '{}',
    scope_json      TEXT NOT NULL DEFAULT '{}',
    raw_json        TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (trace_id, span_id),
    FOREIGN KEY (trace_id) REFERENCES archived_traces(trace_id) ON DELETE CASCADE
);

-- Reverse index over OTLP span links.  ``linked_*`` is the link *target*
-- (typically the producer span of a message), ``src_*`` the archived span
-- that carries the link (typically the consumer span in another trace).
-- The target deliberately has no foreign key: producers are often not
-- archived at all, and lookups must still find the referencing spans.
CREATE TABLE IF NOT EXISTS span_links (
    linked_trace_id TEXT NOT NULL,
    linked_span_id  TEXT NOT NULL,
    src_trace_id    TEXT NOT NULL,
    src_span_id     TEXT NOT NULL,
    PRIMARY KEY (src_trace_id, src_span_id, linked_trace_id, linked_span_id),
    FOREIGN KEY (src_trace_id, src_span_id)
        REFERENCES archived_spans(trace_id, span_id) ON DELETE CASCADE
);

-- Backfill bookkeeping: the next archived_spans rowid to scan and whether
-- the historical scan has finished.  Updated in the same transaction as the
-- link rows each batch writes, so committed progress survives restarts.
CREATE TABLE IF NOT EXISTS link_index_state (
    id              INTEGER PRIMARY KEY CHECK (id = 1),
    next_rowid      INTEGER NOT NULL,
    done            INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_archived_traces_archived_at
    ON archived_traces (archived_at_ns DESC);
CREATE INDEX IF NOT EXISTS idx_archived_spans_trace
    ON archived_spans (trace_id, seq);
CREATE INDEX IF NOT EXISTS idx_span_links_target
    ON span_links (linked_trace_id, linked_span_id);

INSERT OR IGNORE INTO link_index_state (id, next_rowid, done) VALUES (1, 1, 0);
"""


class ArchiveStore:
    """Thread-safe SQLite archive.

    All methods are synchronous; callers run them in a worker thread.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        directory = os.path.dirname(os.path.abspath(path))
        if directory:
            os.makedirs(directory, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, timeout=10.0, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def write_trace(self, trace_id: str, spans: list[SpanRecord]) -> None:
        """Atomically archive a whole trace.  Raises on any failure.

        The trace row, its spans and its outgoing link references are written
        in one transaction, so re-archiving an existing trace id swaps the old
        version *and* its references for the new one atomically — and a failed
        write leaves the previous version and its references untouched.
        """

        if not spans:
            raise ValueError("refusing to archive an empty trace")

        ordered = sorted(spans, key=lambda s: (s.seq, s.span_id))
        starts = [int(s.start_time_ns) for s in ordered if s.start_time_ns]
        ends = [int(s.end_time_ns) for s in ordered if s.end_time_ns]
        min_start = min(starts) if starts else None
        max_end = max(ends) if ends else None
        first_seen_ns = time.time_ns()
        duration = max_end - min_start if min_start is not None and max_end is not None else None

        roots = [s for s in ordered if s.parent_span_id is None]
        root = roots[0] if roots else ordered[0]
        services = sorted({s.service_name for s in ordered if s.service_name})
        error_count = sum(1 for s in ordered if s.is_error)

        link_rows: list[tuple[str, str, str, str]] = []
        for span in ordered:
            try:
                targets = json.loads(span.links_json or "[]")
            except json.JSONDecodeError:
                targets = []
            for target in targets:
                link_rows.append(
                    (
                        str(target.get("traceId", "")),
                        str(target.get("spanId", "")),
                        trace_id,
                        span.span_id,
                    )
                )

        with self._lock:
            conn = self._conn
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT OR REPLACE INTO archived_traces ("
                    " trace_id, first_seen_ns, last_span_ns, archived_at_ns,"
                    " span_count, error_count, root_name, root_span_id,"
                    " service_names, min_start_ns, max_end_ns, duration_ns"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        trace_id,
                        first_seen_ns,
                        first_seen_ns,
                        first_seen_ns,
                        len(ordered),
                        error_count,
                        root.name,
                        root.span_id,
                        json.dumps(services, ensure_ascii=False),
                        min_start,
                        max_end,
                        duration,
                    ),
                )
                # Replacing the spans cascades to this trace's old link rows
                # (FK ON DELETE CASCADE); the fresh set is inserted below.
                conn.execute("DELETE FROM archived_spans WHERE trace_id = ?", (trace_id,))
                conn.executemany(
                    "INSERT INTO archived_spans ("
                    " trace_id, span_id, seq, parent_span_id, name, kind,"
                    " status_code, status_message, service_name,"
                    " start_time_ns, end_time_ns, duration_ns, event_count,"
                    " link_count, attributes_json, resource_json, scope_json, raw_json"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            trace_id,
                            span.span_id,
                            span.seq,
                            span.parent_span_id,
                            span.name,
                            span.kind,
                            span.status_code,
                            span.status_message,
                            span.service_name,
                            int(span.start_time_ns) if span.start_time_ns else None,
                            int(span.end_time_ns) if span.end_time_ns else None,
                            span.duration_ns,
                            span.event_count,
                            span.link_count,
                            span.attributes_json,
                            span.resource_json,
                            span.scope_json,
                            span.raw_json,
                        )
                        for span in ordered
                    ],
                )
                if link_rows:
                    conn.executemany(
                        "INSERT OR IGNORE INTO span_links ("
                        " linked_trace_id, linked_span_id, src_trace_id, src_span_id"
                        ") VALUES (?, ?, ?, ?)",
                        link_rows,
                    )
                conn.commit()
            except BaseException:
                conn.rollback()
                raise

    def get_trace(self, trace_id: str) -> Optional[dict[str, Any]]:
        trace_id = trace_id.strip().lower()
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM archived_traces WHERE trace_id = ?", (trace_id,)
            ).fetchone()
            if row is None:
                return None
            span_rows = self._conn.execute(
                "SELECT * FROM archived_spans WHERE trace_id = ? ORDER BY seq, span_id",
                (trace_id,),
            ).fetchall()
        trace = dict(row)
        trace["service_names"] = json.loads(trace.get("service_names") or "[]")
        trace["spans"] = [self._span_from_row(span) for span in span_rows]
        return trace

    def list_traces(self, limit: int = 100, offset: int = 0) -> tuple[list[dict], int]:
        limit = max(1, min(int(limit), 500))
        offset = max(0, int(offset))
        with self._lock:
            total = self._conn.execute(
                "SELECT COUNT(*) FROM archived_traces"
            ).fetchone()[0]
            rows = self._conn.execute(
                "SELECT trace_id, archived_at_ns, span_count, error_count,"
                " root_name, service_names, duration_ns, min_start_ns"
                " FROM archived_traces ORDER BY archived_at_ns DESC"
                " LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        traces = []
        for row in rows:
            item = dict(row)
            item["service_names"] = json.loads(item.get("service_names") or "[]")
            traces.append(item)
        return traces, int(total)

    def count(self) -> int:
        with self._lock:
            return int(
                self._conn.execute("SELECT COUNT(*) FROM archived_traces").fetchone()[0]
            )

    # ------------------------------------------------------- link backfill
    def backfill_links_batch(self, batch_size: int = MAX_BACKFILL_BATCH) -> dict:
        """Index links of up to ``batch_size`` historical spans (max 64).

        Reads the next slice of ``archived_spans`` by rowid, replaces each
        span's link rows from its stored raw OTLP JSON and commits the new
        scan position in the same transaction.  A batch that finds no more
        spans flips the index to ``done`` — every span committed afterwards is
        indexed synchronously by :meth:`write_trace`, so archives written
        while the backfill ran are covered as well.
        """

        batch_size = max(1, min(int(batch_size), MAX_BACKFILL_BATCH))
        with self._lock:
            conn = self._conn
            state = conn.execute(
                "SELECT next_rowid, done FROM link_index_state WHERE id = 1"
            ).fetchone()
            if state is None:  # defensive: the schema always seeds the row
                conn.execute(
                    "INSERT OR IGNORE INTO link_index_state (id, next_rowid, done)"
                    " VALUES (1, 1, 0)"
                )
                conn.commit()
                state = {"next_rowid": 1, "done": 0}
            if state["done"]:
                return {"done": True, "processed": 0, "next_rowid": state["next_rowid"]}
            try:
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute(
                    "SELECT rowid, trace_id, span_id, raw_json FROM archived_spans"
                    " WHERE rowid >= ? ORDER BY rowid LIMIT ?",
                    (state["next_rowid"], batch_size),
                ).fetchall()
                for row in rows:
                    try:
                        raw = json.loads(row["raw_json"] or "{}")
                    except json.JSONDecodeError:
                        raw = {}
                    targets = extract_links(raw)
                    conn.execute(
                        "DELETE FROM span_links"
                        " WHERE src_trace_id = ? AND src_span_id = ?",
                        (row["trace_id"], row["span_id"]),
                    )
                    if targets:
                        conn.executemany(
                            "INSERT OR IGNORE INTO span_links ("
                            " linked_trace_id, linked_span_id, src_trace_id, src_span_id"
                            ") VALUES (?, ?, ?, ?)",
                            [
                                (
                                    target["traceId"],
                                    target["spanId"],
                                    row["trace_id"],
                                    row["span_id"],
                                )
                                for target in targets
                            ],
                        )
                if rows:
                    next_rowid = int(rows[-1]["rowid"]) + 1
                    done = 0
                else:
                    next_rowid = state["next_rowid"]
                    done = 1
                conn.execute(
                    "UPDATE link_index_state SET next_rowid = ?, done = ? WHERE id = 1",
                    (next_rowid, done),
                )
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            return {
                "done": bool(done),
                "processed": len(rows),
                "next_rowid": next_rowid,
            }

    def link_index_status(self) -> dict:
        """Backfill progress plus a rough count of spans still to scan."""

        with self._lock:
            state = self._conn.execute(
                "SELECT next_rowid, done FROM link_index_state WHERE id = 1"
            ).fetchone()
            indexed = self._conn.execute(
                "SELECT COUNT(*) FROM span_links"
            ).fetchone()[0]
            if state is None:
                return {"done": False, "next_rowid": 1, "indexed_links": int(indexed),
                        "remaining_spans": None}
            remaining = None
            if not state["done"]:
                remaining = int(
                    self._conn.execute(
                        "SELECT COUNT(*) FROM archived_spans WHERE rowid >= ?",
                        (state["next_rowid"],),
                    ).fetchone()[0]
                )
            return {
                "done": bool(state["done"]),
                "next_rowid": int(state["next_rowid"]),
                "indexed_links": int(indexed),
                "remaining_spans": remaining,
            }

    # --------------------------------------------------------- link lookup
    def lookup_references(self, trace_id: str, span_id: str) -> dict:
        """Archived spans in *other* traces that link to ``trace_id/span_id``.

        The producer's archive state and the reference list are read inside a
        single transaction, so both come from the same committed snapshot.
        """

        trace_id = trace_id.strip().lower()
        span_id = span_id.strip().lower()
        with self._lock:
            conn = self._conn
            conn.execute("BEGIN")
            try:
                producer_row = conn.execute(
                    "SELECT s.*, t.archived_at_ns AS trace_archived_at_ns"
                    " FROM archived_spans s"
                    " JOIN archived_traces t ON t.trace_id = s.trace_id"
                    " WHERE s.trace_id = ? AND s.span_id = ?",
                    (trace_id, span_id),
                ).fetchone()
                ref_rows = conn.execute(
                    "SELECT s.*, t.archived_at_ns AS trace_archived_at_ns"
                    " FROM span_links l"
                    " JOIN archived_spans s"
                    "   ON s.trace_id = l.src_trace_id AND s.span_id = l.src_span_id"
                    " JOIN archived_traces t ON t.trace_id = s.trace_id"
                    " WHERE l.linked_trace_id = ? AND l.linked_span_id = ?"
                    "   AND l.src_trace_id <> ?"
                    " ORDER BY t.archived_at_ns DESC, s.trace_id, s.span_id",
                    (trace_id, span_id, trace_id),
                ).fetchall()
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        return {
            "query": {"trace_id": trace_id, "span_id": span_id},
            "producer": self._span_from_row(producer_row) if producer_row else None,
            "references": [self._span_from_row(row) for row in ref_rows],
        }

    @staticmethod
    def _span_from_row(row: sqlite3.Row) -> dict[str, Any]:
        span = dict(row)
        for key in ("attributes_json", "resource_json", "scope_json", "raw_json"):
            try:
                span[key[:-5]] = json.loads(span.pop(key) or "{}")
            except json.JSONDecodeError:
                span[key[:-5]] = {}
        span["is_error"] = span.get("status_code") == "ERROR"
        return span
