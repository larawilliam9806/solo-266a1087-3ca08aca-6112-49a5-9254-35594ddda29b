"""Tests for the one-request beat sampler (app.sampling) and its HTTP stream.

Covers the new contract:

* one NDJSON HTTP request streams beat-ordered frames;
* beats are scheduled on absolute elapsed-time deadlines;
* every stamp goes through ``GatewayClock.issue`` (and its issuance log);
* a blocked writer keeps at most one stamp in flight plus one buffered and
  skips the remaining beats *before* issuance (no log entries);
* stopping mid-run / closing the connection halts issuance while keeping the
  stamps already recorded;
* sampling through a switch to the slow (-2 s) secondary stays monotonic and
  converges within the existing 5 s catch-up budget;
* ``/api/time`` keeps working while a sampling session is running.
"""

from __future__ import annotations

import gc
import json
import queue as queue_mod
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.gateway import Endpoint, GatewayClock
from app.main import create_app
from app.sampling import (
    FRAME_DONE,
    FRAME_SKIP,
    FRAME_STAMP,
    FRAME_START,
    FRAME_STOPPED,
    SamplingSession,
)
from app.sources import SampleSource


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------


@pytest.fixture
def gateway_pair():
    """A calibrated gateway on real-time primary + slow -2 s secondary."""

    primary = SampleSource("127.0.0.1", 0, skew_seconds=0.0)
    secondary = SampleSource("127.0.0.1", 0, skew_seconds=-2.0)
    primary.start()
    secondary.start()
    gw = GatewayClock(
        Endpoint("primary", primary.host, primary.port),
        Endpoint("secondary", secondary.host, secondary.port),
        probe_timeout=0.3,
    )
    gw.run_round()  # calibrate on the primary
    try:
        yield gw, primary, secondary
    finally:
        gw.stop()
        primary.stop()
        secondary.stop()


@pytest.fixture
def api_client():
    primary = SampleSource("127.0.0.1", 0, skew_seconds=0.0)
    secondary = SampleSource("127.0.0.1", 0, skew_seconds=-2.0)
    primary.start()
    secondary.start()
    app = create_app(
        primary_source=primary,
        secondary_source=secondary,
        start_probing=False,
    )
    with TestClient(app) as client:
        client.post("/api/probe")  # calibrate before assertions
        yield client, app
    primary.stop()
    secondary.stop()


def drain(session: SamplingSession) -> list[dict]:
    """Consume a session's frames in the calling thread (producer must run)."""

    session.start()
    frames = list(session.iter_frames())
    session.close()
    return frames


# --------------------------------------------------------------------------
# Core pipeline
# --------------------------------------------------------------------------


def test_session_streams_start_stamps_and_done_in_beat_order(gateway_pair):
    gw, _, _ = gateway_pair
    before = len(gw.issued())
    session = SamplingSession(gw, count=5, interval=0.02)

    frames = drain(session)

    assert frames[0]["type"] == FRAME_START
    assert frames[0]["count"] == 5
    stamps = [f for f in frames if f["type"] == FRAME_STAMP]
    assert [f["beat"] for f in stamps] == [1, 2, 3, 4, 5]
    assert all(f["timestamp"] > 0 for f in stamps)
    assert all(f["source"] == "primary" for f in stamps)
    assert all(f["synchronized"] is True for f in stamps)
    # Timestamps never go backwards across the sampled beats.
    values = [f["timestamp"] for f in stamps]
    assert all(b >= a for a, b in zip(values, values[1:]))
    terminal = frames[-1]
    assert terminal["type"] == FRAME_DONE
    assert terminal["issued"] == 5
    assert terminal["skipped"] == 0
    assert session.snapshot()["status"] == "done"
    # Every issued sample was recorded by the gateway issuance log.
    assert len(gw.issued()) - before == 5


def test_beat_deadlines_follow_actual_elapsed_time(gateway_pair):
    gw, _, _ = gateway_pair
    session = SamplingSession(gw, count=7, interval=0.05)
    frames = drain(session)
    stamps = [f for f in frames if f["type"] == FRAME_STAMP]

    # Beat k is due at (k-1) * interval measured on the monotonic clock.
    for frame in stamps:
        assert frame["elapsed"] >= (frame["beat"] - 1) * 0.05 - 1e-6
        assert frame["elapsed"] < (frame["beat"] - 1) * 0.05 + 0.06
    gaps = [
        b["elapsed"] - a["elapsed"] for a, b in zip(stamps, stamps[1:])
    ]
    assert all(0.04 <= gap <= 0.08 for gap in gaps), gaps


def test_blocked_writer_allows_one_writing_plus_one_buffered_and_skips_rest(
    gateway_pair,
):
    """The central backpressure contract, driven with a blocking consumer."""

    gw, _, _ = gateway_pair

    issue_calls = 0
    original_issue = gw.issue

    def counting_issue():
        nonlocal issue_calls
        issue_calls += 1
        return original_issue()

    gw.issue = counting_issue  # type: ignore[method-assign]

    session = SamplingSession(gw, count=30, interval=0.02)
    block_entered = threading.Event()
    release_write = threading.Event()
    consumer_finished = threading.Event()
    received: list[dict] = []

    def consume() -> None:
        try:
            for frame in session.iter_frames():
                received.append(frame)
                # Simulate the connection write of the first stamp blocking.
                if frame["type"] == FRAME_STAMP and not release_write.is_set():
                    block_entered.set()
                    release_write.wait(timeout=10)
        finally:
            consumer_finished.set()

    consumer = threading.Thread(target=consume, name="blocked-consumer", daemon=True)
    session.start()
    consumer.start()

    # Wait until the consumer is parked inside the blocked write...
    assert block_entered.wait(timeout=5), "consumer never reached the blocked write"
    # ...and until the beat producer has run all planned beats.
    assert session._producer_done.wait(timeout=5), "producer did not finish"

    snap = session.snapshot()
    # Only beats 1 and 2 could be issued: one stamp is being written (credit
    # held by the parked consumer) and one sits in the hand-off queue.
    assert snap["issued"] == 2, snap
    assert snap["skipped"] == 28, snap
    assert snap["skip_beats"] == list(range(3, 31))
    assert session.outstanding_stamps == 2

    # Exactly one stamp frame is still buffered in the event queue; the other
    # outstanding stamp is the one the consumer is currently writing.
    queued_stamps = [
        f for f in list(session._events.queue) if f.get("type") == FRAME_STAMP
    ]
    assert [f["beat"] for f in queued_stamps] == [2]
    writing_stamps = [f for f in received if f["type"] == FRAME_STAMP]
    assert [f["beat"] for f in writing_stamps] == [1]

    # Skipped beats never reached the gateway issuance path / log.
    assert issue_calls == 2
    assert len(gw.issued()) == 2

    # Unblock the connection: the pipeline drains and all skip markers and
    # the terminal frame are delivered in beat order.
    release_write.set()
    assert consumer_finished.wait(timeout=5), "consumer did not drain"
    session.close()
    consumer.join(timeout=2)

    stamp_beats = [f["beat"] for f in received if f["type"] == FRAME_STAMP]
    skip_beats = [f["beat"] for f in received if f["type"] == FRAME_SKIP]
    assert stamp_beats == [1, 2]
    assert skip_beats == list(range(3, 31))
    assert received[-1]["type"] == FRAME_DONE
    assert received[-1]["issued"] == 2
    assert received[-1]["skipped"] == 28

    # The two issued timestamps remain monotonic.
    stamp_values = [f["timestamp"] for f in received if f["type"] == FRAME_STAMP]
    assert stamp_values[1] >= stamp_values[0]


def test_stop_midway_halts_issuance_and_keeps_recorded_stamps(gateway_pair):
    gw, _, _ = gateway_pair
    session = SamplingSession(gw, count=1000, interval=0.02)
    frames: list[dict] = []
    consumer_done = threading.Event()

    def consume() -> None:
        try:
            frames.extend(session.iter_frames())
        finally:
            consumer_done.set()

    consumer = threading.Thread(target=consume, daemon=True)
    session.start()
    consumer.start()

    deadline = time.monotonic() + 5
    while sum(1 for f in frames if f["type"] == FRAME_STAMP) < 4:
        assert time.monotonic() < deadline, "did not receive 4 stamps"
        time.sleep(0.01)

    recorded_before_stop = len(gw.issued())
    session.stop()
    assert consumer_done.wait(timeout=5), "consumer did not finish after stop"
    session.close()
    consumer.join(timeout=2)

    assert session.status == FRAME_STOPPED
    assert any(f["type"] == FRAME_STOPPED for f in frames)
    stamp_frames = [f for f in frames if f["type"] == FRAME_STAMP]
    assert session.issued_count == len(stamp_frames)
    # Every issued sample is in the gateway record...
    assert len(gw.issued()) == recorded_before_stop
    # ...and the record stops growing once the session is stopped.
    time.sleep(0.25)
    assert len(gw.issued()) == recorded_before_stop


def test_closing_consumer_iterator_stops_producer(gateway_pair):
    """Simulate the HTTP connection dropping while frames are flowing."""

    gw, _, _ = gateway_pair
    session = SamplingSession(gw, count=1000, interval=0.02)
    iterator = session.iter_frames()
    session.start()
    first = next(iterator)
    assert first["type"] == FRAME_START
    stamp = next(iterator)
    assert stamp["type"] == FRAME_STAMP
    # Abandon the consumer (as StreamingResponse teardown does on disconnect).
    iterator.close()
    session.close()
    assert session._stop.is_set()
    issued_at_close = len(gw.issued())
    time.sleep(0.2)
    assert len(gw.issued()) == issued_at_close


def test_sampling_through_slow_two_second_clock_switch(gateway_pair):
    """End-to-end beat sampling while the active source switches to the slow
    -2 s secondary: monotonic throughout and aligned within 5 s."""

    gw, primary, secondary = gateway_pair
    primary.configure(stopped=True)
    switch = gw.run_round()
    assert switch.chosen == "secondary"

    session = SamplingSession(gw, count=24, interval=0.2)  # ~4.6 s of beats
    frames = drain(session)
    stamps = [f for f in frames if f["type"] == FRAME_STAMP]
    assert len(stamps) == 24

    values = [f["timestamp"] for f in stamps]
    assert all(b >= a for a, b in zip(values, values[1:]))
    # The slow source's catch-up lands ~3.5 s after the switch; the last beats
    # (t ≈ 4.6 s) must be on the secondary line within the 100 ms budget.
    last = stamps[-1]
    assert last["source"] == "secondary"
    assert last["synchronized"] is True
    assert last["slew"] is False
    assert abs(last["residual"]) <= 0.100, last


def test_single_issue_continues_during_sampling(gateway_pair):
    """The /api/time path (gateway.issue) stays usable concurrently."""

    gw, _, _ = gateway_pair
    session = SamplingSession(gw, count=20, interval=0.03)
    frames: list[dict] = []
    done = threading.Event()

    def consume() -> None:
        try:
            frames.extend(session.iter_frames())
        finally:
            done.set()

    consumer = threading.Thread(target=consume, daemon=True)
    session.start()
    consumer.start()

    manual_values: list[float] = []
    for _ in range(8):
        stamp = gw.issue()  # exactly what GET /api/time calls
        manual_values.append(stamp.timestamp)
        time.sleep(0.02)
    assert all(b >= a for a, b in zip(manual_values, manual_values[1:]))

    assert done.wait(timeout=10)
    session.close()
    consumer.join(timeout=2)
    assert any(f["type"] == FRAME_DONE for f in frames)
    assert sum(1 for f in frames if f["type"] == FRAME_STAMP) == 20


# --------------------------------------------------------------------------
# HTTP layer
# --------------------------------------------------------------------------


def parse_ndjson(lines: list[str]) -> list[dict]:
    return [json.loads(line) for line in lines if line.strip()]


def test_http_sample_stream_ndjson_and_persists_records(api_client):
    client, app = api_client
    with client.stream(
        "GET", "/api/sample", params={"count": 4, "interval": 0.01}
    ) as response:
        assert response.status_code == 200
        assert "application/x-ndjson" in response.headers["content-type"]
        lines = list(response.iter_lines())

    frames = parse_ndjson(lines)
    assert frames[0]["type"] == FRAME_START
    stamps = [f for f in frames if f["type"] == FRAME_STAMP]
    assert [f["beat"] for f in stamps] == [1, 2, 3, 4]
    assert all("timestamp" in f and "source" in f for f in stamps)
    assert frames[-1]["type"] == FRAME_DONE
    assert frames[-1]["issued"] == 4
    assert frames[-1]["skipped"] == 0

    # The response teardown unregistered the session...
    assert app.state.sampling_registry.active is None
    state = client.get("/api/state").json()
    assert state["sampling"]["active"] is None
    # ...and the four stamps are in the gateway issuance record.
    assert len(state["issued"]) >= 4
    assert any(s["source"] == "primary" for s in state["issued"])


@pytest.mark.parametrize(
    "path",
    [
        "/api/sample",
        "/api/sampling",
        "/api/time/stream",
        "/api/samples",
        "/api/stream",
        "/api/sampling/stream",
    ],
)
def test_sample_endpoint_aliases_all_stream(api_client, path):
    client, _ = api_client
    response = client.get(path, params={"count": 2, "interval": 0.01})
    assert response.status_code == 200
    frames = parse_ndjson(response.text.splitlines())
    assert [f["type"] for f in frames if f["type"] == FRAME_STAMP] == [
        FRAME_STAMP,
        FRAME_STAMP,
    ]
    assert frames[-1]["type"] == FRAME_DONE


def test_sample_sse_format_negotiation(api_client):
    client, _ = api_client
    # Explicit ?format=sse uses event-stream framing.
    response = client.get(
        "/api/sample",
        params={"count": 2, "interval": 0.01, "format": "sse"},
    )
    assert response.status_code == 200
    assert "text/event-stream" in response.headers["content-type"]
    data_lines = [
        line[6:]
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]
    frames = parse_ndjson(data_lines)
    assert [f["type"] for f in frames if f["type"] == FRAME_STAMP] == [
        FRAME_STAMP,
        FRAME_STAMP,
    ]
    assert frames[-1]["type"] == FRAME_DONE

    # Accept: text/event-stream negotiates SSE without the query flag.
    response = client.get(
        "/api/sample",
        params={"count": 1, "interval": 0.01},
        headers={"Accept": "text/event-stream"},
    )
    assert response.status_code == 200
    assert "text/event-stream" in response.headers["content-type"]
    assert 'data: {"type":"start"' in response.text.replace(" ", "") or '"type":"start"' in response.text

    # An invalid format is a validation error.
    assert client.get(
        "/api/sample", params={"count": 1, "format": "xml"}
    ).status_code == 422


@pytest.mark.parametrize(
    "params",
    [
        {"count": 0, "interval": 0.1},
        {"count": 5001, "interval": 0.1},
        {"count": 3, "interval": -0.1},
        {"count": 3, "interval": 4000},
        {"count": "abc", "interval": 0.1},
    ],
)
def test_sample_parameter_validation(api_client, params):
    client, _ = api_client
    response = client.get("/api/sample", params=params)
    assert response.status_code == 422


def test_sample_before_calibration_returns_503():
    primary = SampleSource("127.0.0.1", 0)
    secondary = SampleSource("127.0.0.1", 0)
    primary.start()
    secondary.start()
    app = create_app(
        primary_source=primary,
        secondary_source=secondary,
        start_probing=False,
    )
    with TestClient(app) as client:
        response = client.get("/api/sample", params={"count": 2, "interval": 0.01})
        assert response.status_code == 503
        # The plain single-time endpoint keeps its 503 contract too.
        assert client.get("/api/time").status_code == 503
    primary.stop()
    secondary.stop()


def test_sample_stop_endpoint_without_active_session(api_client):
    client, _ = api_client
    response = client.post("/api/sample/stop")
    assert response.status_code == 200
    assert response.json() == {"stopped": False, "session": None}


def test_http_disconnect_mid_stream_stops_session_and_keeps_records(api_client):
    client, app = api_client
    read_timestamps: list[float] = []
    with client.stream(
        "GET",
        "/api/sample",
        params={"count": 1000, "interval": 0.02},
    ) as response:
        assert response.status_code == 200
        for line in response.iter_lines():
            frame = json.loads(line)
            if frame["type"] == FRAME_STAMP:
                read_timestamps.append(frame["timestamp"])
                if len(read_timestamps) >= 3:
                    break

    # Closing the stream simulates the page aborting / the connection dropping.
    registry = app.state.sampling_registry
    deadline = time.monotonic() + 5
    while registry.active is not None and time.monotonic() < deadline:
        gc.collect()
        time.sleep(0.02)
    assert registry.active is None, "session was not torn down after disconnect"

    # Already-issued stamps remain in the gateway record.
    state = client.get("/api/state").json()
    recorded = {s["timestamp"] for s in state["issued"]}
    assert all(ts in recorded for ts in read_timestamps)

    # Issuance has actually stopped: the record length is stable.
    length = len(state["issued"])
    time.sleep(0.3)
    assert len(client.get("/api/state").json()["issued"]) == length


def test_http_stop_endpoint_stops_running_stream(api_client):
    client, _ = api_client
    frames_q: queue_mod.Queue[dict | None] = queue_mod.Queue()

    def stream_worker() -> None:
        try:
            with client.stream(
                "GET",
                "/api/sample",
                params={"count": 1000, "interval": 0.02},
            ) as response:
                for line in response.iter_lines():
                    if line:
                        frames_q.put(json.loads(line))
        finally:
            frames_q.put(None)

    worker = threading.Thread(target=stream_worker, daemon=True)
    worker.start()

    stamps_seen = 0
    deadline = time.monotonic() + 5
    while stamps_seen < 3 and time.monotonic() < deadline:
        frame = frames_q.get(timeout=5)
        if frame is None:
            break
        if frame["type"] == FRAME_STAMP:
            stamps_seen += 1
    assert stamps_seen == 3

    stop_response = client.post("/api/sample/stop")
    assert stop_response.status_code == 200
    assert stop_response.json()["stopped"] is True

    terminal = None
    while True:
        frame = frames_q.get(timeout=5)
        if frame is None:
            break
        if frame["type"] in (FRAME_STOPPED, FRAME_DONE, "error"):
            terminal = frame
    worker.join(timeout=5)
    assert terminal is not None and terminal["type"] == FRAME_STOPPED, terminal
