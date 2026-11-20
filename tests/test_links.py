from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.backfill import LinkIndexBackfiller  # noqa: E402
from app.main import create_app  # noqa: E402
from app.otlp import extract_links, parse_trace_request  # noqa: E402
from app.storage import MAX_BACKFILL_BATCH, ArchiveStore  # noqa: E402


def tid(n: int) -> str:
    return f"{n:032x}"


def sid(n: int) -> str:
    return f"{n:016x}"


def otlp_payload(spans) -> dict:
    """Build an OTLP/HTTP JSON export, grouping spans by service."""

    groups: dict[str, list] = {}
    for item in spans:
        span = {
            "traceId": item["trace"],
            "spanId": item["span"],
            "name": item.get("name", "op"),
            "kind": item.get("kind", 5),  # CONSUMER by default
            "startTimeUnixNano": str(item.get("start", 1_700_000_000_000_000_000)),
            "endTimeUnixNano": str(item.get("end", 1_700_000_000_500_000_000)),
            "status": {"code": 2, "message": "boom"} if item.get("error") else {"code": 1},
        }
        if item.get("parent"):
            span["parentSpanId"] = item["parent"]
        if item.get("links"):
            span["links"] = [
                {"traceId": linked_trace, "spanId": linked_span}
                for linked_trace, linked_span in item["links"]
            ]
        groups.setdefault(item.get("service", "svc"), []).append(span)
    return {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": service}}
                    ]
                },
                "scopeSpans": [{"scope": {"name": "test"}, "spans": group}],
            }
            for service, group in groups.items()
        ]
    }


def parse_grouped(spans):
    """Parse compact span dicts into SpanRecords via the real OTLP path."""

    parsed, invalid = parse_trace_request(json.dumps(otlp_payload(spans)).encode())
    assert invalid == 0
    return parsed


def span_dict(trace, span, *, links=None, name="op"):
    """A raw OTLP span dict as an old archive's raw_json would hold it."""

    raw = {
        "traceId": trace,
        "spanId": span,
        "name": name,
        "kind": 5,
        "startTimeUnixNano": "1700000000000000000",
        "endTimeUnixNano": "1700000000500000000",
        "status": {"code": 2, "message": "boom"},
    }
    if links:
        raw["links"] = [
            {"traceId": linked_trace, "spanId": linked_span}
            for linked_trace, linked_span in links
        ]
    return raw


# Schema as shipped before the link index existed — an "old volume".
OLD_SCHEMA = """
CREATE TABLE archived_traces (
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
CREATE TABLE archived_spans (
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
"""


def build_old_volume(path, traces) -> None:
    """Write ``traces`` into a fresh DB using only the pre-index schema.

    ``traces`` is a list of ``(trace_id, service_name, [raw span dicts])``.
    """

    conn = sqlite3.connect(str(path))
    try:
        conn.executescript(OLD_SCHEMA)
        now = 1_700_000_100_000_000_000
        for trace_id, service, spans in traces:
            conn.execute(
                "INSERT INTO archived_traces ("
                " trace_id, first_seen_ns, last_span_ns, archived_at_ns, span_count,"
                " error_count, root_name, root_span_id, service_names, min_start_ns,"
                " max_end_ns, duration_ns"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    trace_id,
                    now,
                    now,
                    now,
                    len(spans),
                    1,
                    spans[0]["name"],
                    spans[0]["spanId"],
                    json.dumps([service]),
                    1_700_000_000_000_000_000,
                    1_700_000_000_500_000_000,
                    500_000_000,
                ),
            )
            for seq, raw in enumerate(spans):
                conn.execute(
                    "INSERT INTO archived_spans ("
                    " trace_id, span_id, seq, parent_span_id, name, kind, status_code,"
                    " status_message, service_name, start_time_ns, end_time_ns,"
                    " duration_ns, event_count, link_count, attributes_json,"
                    " resource_json, scope_json, raw_json"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        trace_id,
                        raw["spanId"],
                        seq,
                        raw.get("parentSpanId"),
                        raw["name"],
                        "CONSUMER",
                        "ERROR",
                        "boom",
                        service,
                        1_700_000_000_000_000_000,
                        1_700_000_000_500_000_000,
                        500_000_000,
                        0,
                        len(raw.get("links", [])),
                        "{}",
                        "{}",
                        "{}",
                        json.dumps(raw),
                    ),
                )
        conn.commit()
    finally:
        conn.close()


class Clock:
    def __init__(self) -> None:
        self.now = 5000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture()
def clock():
    return Clock()


@pytest.fixture()
def store(tmp_path):
    store = ArchiveStore(str(tmp_path / "traces.db"))
    yield store
    store.close()


def make_app(db_path, clock):
    return create_app(
        str(db_path),
        window_seconds=2.0,
        capacity=16,
        max_spans_per_trace=64,
        start_sampler_thread=False,
        start_backfill_thread=False,
        clock=clock,
    )


def post(client, spans):
    return client.post(
        "/v1/traces",
        content=json.dumps(otlp_payload(spans)),
        headers={"content-type": "application/json"},
    )


def finish_backfill(store):
    while not store.backfill_links_batch(MAX_BACKFILL_BATCH)["done"]:
        pass


# ---------------------------------------------------------------------------
# OTLP link parsing
# ---------------------------------------------------------------------------


def test_extract_links_normalises_dedupes_and_drops_invalid():
    raw = {
        "links": [
            {"traceId": "A" * 32, "spanId": "B" * 16},
            {"traceId": "a" * 32, "spanId": "b" * 16},  # duplicate after casing
            {"traceId": "zz", "spanId": "b" * 16},  # not hex
            {"traceId": "0" * 32, "spanId": "b" * 16},  # all-zero trace id
            {"traceId": "c" * 32, "spanId": "0" * 16},  # all-zero span id
            "junk",
            {"spanId": "d" * 16},  # missing trace id
        ]
    }
    assert extract_links(raw) == [{"traceId": "a" * 32, "spanId": "b" * 16}]
    assert extract_links({}) == []
    assert extract_links({"links": "nope"}) == []


def test_parse_span_keeps_raw_link_count_and_normalised_targets():
    spans = parse_grouped(
        [
            {
                "trace": tid(1),
                "span": sid(1),
                "links": [(tid(2), sid(2)), (tid(2), sid(2))],
            }
        ]
    )
    assert len(spans) == 1
    assert spans[0].link_count == 2  # raw OTLP count is preserved
    assert json.loads(spans[0].links_json) == [{"traceId": tid(2), "spanId": sid(2)}]


# ---------------------------------------------------------------------------
# Store: indexing on write and reverse lookup
# ---------------------------------------------------------------------------


def test_write_trace_indexes_links_and_lookup_lists_service_and_status(store):
    store.write_trace(
        tid(2),
        parse_grouped(
            [
                {
                    "trace": tid(2),
                    "span": sid(10),
                    "service": "worker",
                    "name": "consume msg",
                    "error": True,
                    "links": [(tid(1), sid(1))],
                }
            ]
        ),
    )
    result = store.lookup_references(tid(1), sid(1))
    assert result["producer"] is None  # producer itself was never archived
    assert len(result["references"]) == 1
    ref = result["references"][0]
    assert ref["trace_id"] == tid(2)
    assert ref["span_id"] == sid(10)
    assert ref["service_name"] == "worker"
    assert ref["status_code"] == "ERROR"
    assert ref["is_error"] is True
    assert ref["name"] == "consume msg"


def test_lookup_reports_archived_producer_from_same_state(store):
    store.write_trace(
        tid(1),
        parse_grouped(
            [{"trace": tid(1), "span": sid(1), "service": "api", "name": "produce", "error": True}]
        ),
    )
    store.write_trace(
        tid(2),
        parse_grouped(
            [
                {
                    "trace": tid(2),
                    "span": sid(2),
                    "service": "worker",
                    "error": True,
                    "links": [(tid(1), sid(1))],
                }
            ]
        ),
    )
    result = store.lookup_references(tid(1), sid(1))
    assert result["producer"]["service_name"] == "api"
    assert result["producer"]["status_code"] == "ERROR"
    assert len(result["references"]) == 1
    # Rewriting the consumer without the link updates both views together.
    store.write_trace(
        tid(2),
        parse_grouped(
            [{"trace": tid(2), "span": sid(2), "service": "worker", "error": True}]
        ),
    )
    result = store.lookup_references(tid(1), sid(1))
    assert result["producer"] is not None
    assert result["references"] == []


def test_links_within_the_same_trace_are_not_listed(store):
    store.write_trace(
        tid(1),
        parse_grouped(
            [
                {"trace": tid(1), "span": sid(1), "service": "svc", "error": True},
                {"trace": tid(1), "span": sid(2), "service": "svc", "links": [(tid(1), sid(1))]},
            ]
        ),
    )
    result = store.lookup_references(tid(1), sid(1))
    assert result["producer"] is not None
    assert result["references"] == []


def test_rearchived_trace_swaps_references_atomically(store):
    store.write_trace(
        tid(2),
        parse_grouped(
            [{"trace": tid(2), "span": sid(2), "service": "w", "error": True, "links": [(tid(1), sid(1))]}]
        ),
    )
    assert len(store.lookup_references(tid(1), sid(1))["references"]) == 1

    store.write_trace(
        tid(2),
        parse_grouped(
            [{"trace": tid(2), "span": sid(3), "service": "w", "error": True, "links": [(tid(9), sid(9))]}]
        ),
    )
    assert store.lookup_references(tid(1), sid(1))["references"] == []
    refs = store.lookup_references(tid(9), sid(9))["references"]
    assert [r["span_id"] for r in refs] == [sid(3)]


def test_failed_rewrite_keeps_old_version_and_its_references(store):
    original = parse_grouped(
        [{"trace": tid(2), "span": sid(2), "service": "w", "error": True, "links": [(tid(1), sid(1))]}]
    )
    store.write_trace(tid(2), original)

    broken = replace(original[0], span_id=None, links_json="[]")
    with pytest.raises(Exception):
        store.write_trace(tid(2), [broken])

    # Old spans and old references are both still there.
    trace = store.get_trace(tid(2))
    assert [s["span_id"] for s in trace["spans"]] == [sid(2)]
    refs = store.lookup_references(tid(1), sid(1))["references"]
    assert len(refs) == 1
    assert refs[0]["span_id"] == sid(2)


# ---------------------------------------------------------------------------
# Backfill of the reverse index on old volumes
# ---------------------------------------------------------------------------


def test_fresh_store_needs_no_backfill(store):
    batch = store.backfill_links_batch()
    assert batch["done"] is True
    assert batch["processed"] == 0


def test_backfill_indexes_old_volume_in_batches(tmp_path):
    db = tmp_path / "old.db"
    build_old_volume(
        db,
        [
            (tid(2), "worker", [span_dict(tid(2), sid(2), links=[(tid(1), sid(1))], name="consume")]),
            (tid(3), "api", [span_dict(tid(3), sid(3))]),
        ],
    )
    store = ArchiveStore(str(db))
    try:
        status = store.link_index_status()
        assert status["done"] is False
        assert status["remaining_spans"] == 2

        assert store.backfill_links_batch(1)["processed"] == 1
        assert store.backfill_links_batch(1)["processed"] == 1
        final = store.backfill_links_batch(1)
        assert final["done"] is True
        assert final["processed"] == 0

        result = store.lookup_references(tid(1), sid(1))
        assert len(result["references"]) == 1
        assert result["references"][0]["service_name"] == "worker"
        assert result["references"][0]["name"] == "consume"
    finally:
        store.close()


def test_backfill_batch_reads_at_most_64_spans(tmp_path):
    db = tmp_path / "old.db"
    build_old_volume(
        db, [(tid(2), "w", [span_dict(tid(2), sid(i + 1)) for i in range(70)])]
    )
    store = ArchiveStore(str(db))
    try:
        batch = store.backfill_links_batch(1000)
        assert batch["processed"] == MAX_BACKFILL_BATCH == 64
        assert store.link_index_status()["remaining_spans"] == 6
    finally:
        store.close()


def test_backfill_resumes_from_committed_progress_after_restart(tmp_path):
    db = tmp_path / "old.db"
    build_old_volume(
        db,
        [
            (
                tid(2),
                "w",
                [span_dict(tid(2), sid(2), links=[(tid(1), sid(1))])]
                + [span_dict(tid(2), sid(3)), span_dict(tid(2), sid(4))],
            )
        ],
    )
    store = ArchiveStore(str(db))
    first = store.backfill_links_batch(1)
    assert first["processed"] == 1
    store.close()

    reopened = ArchiveStore(str(db))
    try:
        status = reopened.link_index_status()
        assert status["done"] is False
        assert status["next_rowid"] == first["next_rowid"]
        assert status["remaining_spans"] == 2
        finish_backfill(reopened)
        assert reopened.link_index_status()["done"] is True
        assert len(reopened.lookup_references(tid(1), sid(1))["references"]) == 1
    finally:
        reopened.close()


def test_archives_committed_during_backfill_are_indexed(tmp_path):
    db = tmp_path / "old.db"
    build_old_volume(
        db, [(tid(2), "old", [span_dict(tid(2), sid(2), links=[(tid(1), sid(1))])])]
    )
    store = ArchiveStore(str(db))
    try:
        # The backfill has not run yet when a new archive commits.
        store.write_trace(
            tid(3),
            parse_grouped(
                [{"trace": tid(3), "span": sid(3), "service": "new", "error": True, "links": [(tid(8), sid(8))]}]
            ),
        )
        finish_backfill(store)
        # Both the pre-existing span and the one committed mid-backfill are found.
        assert len(store.lookup_references(tid(1), sid(1))["references"]) == 1
        assert len(store.lookup_references(tid(8), sid(8))["references"]) == 1
    finally:
        store.close()


def test_backfiller_thread_runs_to_completion(tmp_path):
    db = tmp_path / "old.db"
    build_old_volume(
        db,
        [
            (
                tid(2),
                "w",
                [span_dict(tid(2), sid(i + 1), links=[(tid(1), sid(1))]) for i in range(5)],
            )
        ],
    )
    store = ArchiveStore(str(db))
    backfiller = LinkIndexBackfiller(store, batch_size=2, interval_seconds=0.01)
    try:
        backfiller.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if store.link_index_status()["done"]:
                break
            time.sleep(0.01)
        assert store.link_index_status()["done"] is True
        assert len(store.lookup_references(tid(1), sid(1))["references"]) == 5
    finally:
        backfiller.stop()
        store.close()


def test_backfiller_not_started_when_index_already_done(store):
    finish_backfill(store)
    backfiller = LinkIndexBackfiller(store)
    backfiller.start()
    assert backfiller._thread is None


# ---------------------------------------------------------------------------
# HTTP: pages and JSON API
# ---------------------------------------------------------------------------


def test_index_page_has_producer_lookup_form(tmp_path, clock):
    app = make_app(tmp_path / "t.db", clock)
    with TestClient(app) as client:
        page = client.get("/")
        assert page.status_code == 200
        assert 'action="/links/references"' in page.text
        assert 'name="trace_id"' in page.text
        assert 'name="span_id"' in page.text


def test_lookup_page_shows_backfill_notice_until_index_done(tmp_path, clock):
    db = tmp_path / "old.db"
    build_old_volume(
        db,
        [(tid(2), "worker", [span_dict(tid(2), sid(2), links=[(tid(1), sid(1))], name="consume msg")])],
    )
    app = make_app(db, clock)
    with TestClient(app) as client:
        page = client.get(f"/links/references?trace_id={tid(1)}&span_id={sid(1)}")
        assert page.status_code == 200
        assert "backfill in progress" in page.text
        assert "consume msg" not in page.text
        assert "backfill in progress" in client.get("/").text

        finish_backfill(app.state.store)

        page = client.get(f"/links/references?trace_id={tid(1)}&span_id={sid(1)}")
        assert "backfill in progress" not in page.text
        assert "consume msg" in page.text
        assert "worker" in page.text
        assert "ERROR" in page.text
        # Producer was never archived: references still listed, marked missing.
        assert "producer not archived" in page.text
        assert f"/traces/{tid(2)}#span-{sid(2)}" in page.text


def test_lookup_page_links_archived_producer_and_lists_status(tmp_path, clock):
    app = make_app(tmp_path / "t.db", clock)
    with TestClient(app) as client:
        post(client, [{"trace": tid(1), "span": sid(1), "service": "api", "name": "produce", "error": True}])
        post(
            client,
            [
                {
                    "trace": tid(2),
                    "span": sid(2),
                    "service": "worker",
                    "name": "consume",
                    "error": True,
                    "links": [(tid(1), sid(1))],
                }
            ],
        )
        clock.advance(2.0)
        app.state.sampler.tick()
        finish_backfill(app.state.store)

        page = client.get(f"/links/references?trace_id={tid(1)}&span_id={sid(1)}")
        assert page.status_code == 200
        assert "producer not archived" not in page.text
        assert f"/traces/{tid(1)}#span-{sid(1)}" in page.text
        assert "consume" in page.text
        assert "worker" in page.text


def test_lookup_page_includes_archives_committed_during_backfill(tmp_path, clock):
    db = tmp_path / "old.db"
    build_old_volume(
        db,
        [(tid(2), "oldsvc", [span_dict(tid(2), sid(2), links=[(tid(1), sid(1))], name="old consumer")])],
    )
    app = make_app(db, clock)
    with TestClient(app) as client:
        # Archiving and detail pages keep working while the backfill runs.
        post(
            client,
            [
                {
                    "trace": tid(3),
                    "span": sid(3),
                    "service": "newsvc",
                    "name": "new consumer",
                    "error": True,
                    "links": [(tid(1), sid(1))],
                }
            ],
        )
        clock.advance(2.0)
        app.state.sampler.tick()
        assert app.state.store.count() == 2  # old-volume trace + new archive
        detail = client.get(f"/traces/{tid(3)}")
        assert detail.status_code == 200
        assert "new consumer" in detail.text

        page = client.get(f"/links/references?trace_id={tid(1)}&span_id={sid(1)}")
        assert "backfill in progress" in page.text

        finish_backfill(app.state.store)
        page = client.get(f"/links/references?trace_id={tid(1)}&span_id={sid(1)}")
        assert "old consumer" in page.text
        assert "new consumer" in page.text
        assert "oldsvc" in page.text
        assert "newsvc" in page.text


def test_lookup_page_rejects_invalid_ids(tmp_path, clock):
    app = make_app(tmp_path / "t.db", clock)
    with TestClient(app) as client:
        response = client.get("/links/references?trace_id=zz&span_id=1")
        assert response.status_code == 400
        assert "Invalid id" in response.text
        response = client.get("/links/references")
        assert response.status_code == 400
        assert "Enter both" in response.text


def test_trace_page_has_span_anchors_and_outgoing_links(tmp_path, clock):
    app = make_app(tmp_path / "t.db", clock)
    with TestClient(app) as client:
        post(
            client,
            [
                {
                    "trace": tid(2),
                    "span": sid(2),
                    "service": "w",
                    "error": True,
                    "links": [(tid(1), sid(1))],
                }
            ],
        )
        clock.advance(2.0)
        app.state.sampler.tick()
        page = client.get(f"/traces/{tid(2)}")
        assert f'id="span-{sid(2)}"' in page.text
        assert f"/links/references?trace_id={tid(1)}&span_id={sid(1)}" in page.text


def test_api_link_status_and_references(tmp_path, clock):
    db = tmp_path / "old.db"
    build_old_volume(
        db,
        [(tid(2), "worker", [span_dict(tid(2), sid(2), links=[(tid(1), sid(1))], name="consume")])],
    )
    app = make_app(db, clock)
    with TestClient(app) as client:
        body = client.get(f"/api/links/references?trace_id={tid(1)}&span_id={sid(1)}").json()
        assert body["backfilling"] is True
        status = client.get("/api/links/status").json()
        assert status["done"] is False
        assert status["remaining_spans"] == 1

        finish_backfill(app.state.store)

        body = client.get(f"/api/links/references?trace_id={tid(1)}&span_id={sid(1)}").json()
        assert body["backfilling"] is False
        assert body["producer"] == {"archived": False}
        assert len(body["references"]) == 1
        ref = body["references"][0]
        assert ref["traceId"] == tid(2)
        assert ref["spanId"] == sid(2)
        assert ref["serviceName"] == "worker"
        assert ref["statusCode"] == "ERROR"
        assert ref["isError"] is True

        assert client.get("/api/links/status").json()["done"] is True
        bad = client.get("/api/links/references?trace_id=zz&span_id=1")
        assert bad.status_code == 400
