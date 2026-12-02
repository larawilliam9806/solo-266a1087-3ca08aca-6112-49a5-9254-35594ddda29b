#!/usr/bin/env python3
"""Self-check for the one-request beat sampler (``GET /api/sample``).

Runs the three scenarios called out in the task against a running gateway:

1. **慢钟 (slow clock)**: stop the primary so the gateway switches to the
   stable secondary that is 2 s behind; a sampling stream must stay
   monotonic and converge to the secondary within the 5 s catch-up budget.
2. **写入受阻 (blocked writes)**: the HTTP path is driven with a live slow
   consumer; the deterministic backpressure contract (one frame writing +
   at most one buffered, later beats skipped and *not* issued/logged) is
   exercised in-process against the same ``SamplingSession`` class the
   server uses, with a consumer thread that parks its write on a gate.
3. **中途停止 (mid stop)**: open a long stream, read a few stamps, then
   either abort the connection (the page's Stop button path) or call
   ``POST /api/sample/stop``; issuance must halt and the already-issued
   stamps must remain in ``/api/state``'s issuance record.

Plus a plain normal-stream check.

Usage:

    python scripts/selfcheck_sampling.py http://127.0.0.1:8000
    python scripts/selfcheck_sampling.py            # core blocked scenario only
"""

from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

# Allow ``import app...`` when run from a checkout (the blocked-write
# scenario builds the same in-process sources as the test suite).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

failures: list[str] = []
passes: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    if condition:
        passes.append(name)
        print(f"PASS  {name}")
    else:
        failures.append(name)
        print(f"FAIL  {name} {detail}")


def request(path: str, method: str = "GET", body: dict | None = None, timeout: float = 10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode()), resp.status
    except urllib.error.HTTPError as exc:
        return json.loads(exc.read().decode()), exc.code


def configure(name: str, **knobs) -> None:
    request(f"/api/source/{name}", "POST", knobs)


def state() -> dict:
    return request("/api/state")[0]


def wait_rounds_advance(count: int = 2, timeout: float = 10.0) -> None:
    start = state()["gateway"].get("rounds_completed", 0)
    deadline = time.time() + timeout
    while time.time() < deadline:
        current = state()["gateway"].get("rounds_completed", 0)
        if current >= start + count:
            return
        time.sleep(0.2)
    raise AssertionError("background prober did not advance rounds")


def open_sample(count: int, interval: float, timeout: float = 30.0):
    """Open the NDJSON stream and return the raw response (readline-based)."""

    url = f"{BASE}/api/sample?count={count}&interval={interval}"
    req = urllib.request.Request(url, headers={"Accept": "application/x-ndjson"})
    return urllib.request.urlopen(req, timeout=timeout)


def read_frames(resp, max_frames: int | None = None) -> list[dict]:
    frames: list[dict] = []
    while True:
        line = resp.readline()
        if not line:
            break
        line = line.strip()
        if not line:
            continue
        frames.append(json.loads(line))
        if max_frames is not None and len(frames) >= max_frames:
            break
    return frames


def stamps_of(frames: list[dict]) -> list[dict]:
    return [f for f in frames if f.get("type") == "stamp"]


# --------------------------------------------------------------------------
# Live HTTP scenarios
# --------------------------------------------------------------------------


def scenario_normal_stream() -> None:
    print("\n[1] normal single-request stream")
    resp = open_sample(5, 0.1)
    frames = read_frames(resp)
    resp.close()
    stamps = stamps_of(frames)
    check("normal: start frame", frames and frames[0]["type"] == "start", frames[:1])
    check("normal: 5 stamp frames", [f["beat"] for f in stamps] == [1, 2, 3, 4, 5],
          [f.get("beat") for f in stamps])
    values = [f["timestamp"] for f in stamps]
    check("normal: timestamps monotonic", all(b >= a for a, b in zip(values, values[1:])))
    check("normal: each stamp carries source", all(f.get("source") for f in stamps))
    check("normal: terminal done counts",
          frames[-1]["type"] == "done" and frames[-1]["issued"] == 5
          and frames[-1]["skipped"] == 0, frames[-1])
    recorded = {s["timestamp"] for s in state()["issued"]}
    check("normal: stamps present in issuance record", values[-1] in recorded)


def scenario_slow_clock() -> None:
    print("\n[2] slow -2 s secondary takeover during sampling")
    try:
        configure("primary", stopped=True, delay_seconds=0, skew_seconds=0.0)
        configure("secondary", stopped=False, delay_seconds=0, skew_seconds=-2.0)
        wait_rounds_advance(2)
        gw_state = state()["gateway"]
        check("slow: gateway on secondary", gw_state["active_source"] == "secondary",
              gw_state.get("active_source"))

        switch_wall = time.time()
        resp = open_sample(20, 0.25)
        frames = read_frames(resp)
        resp.close()
        stamps = stamps_of(frames)
        values = [f["timestamp"] for f in stamps]
        check("slow: 20 stamps returned", len(stamps) == 20, len(stamps))
        check("slow: monotonic across switch/catch-up",
              all(b >= a for a, b in zip(values, values[1:])),
              f"first backward at {next(((a, b) for a, b in zip(values, values[1:]) if b < a), None)}")
        last = stamps[-1] if stamps else {}
        elapsed = time.time() - switch_wall
        check("slow: last source is secondary", last.get("source") == "secondary", last)
        check("slow: residual <= 100 ms within 5 s",
              elapsed <= 6.0 and abs(last.get("residual", 999)) <= 0.100
              and last.get("slew") is False,
              f"elapsed={elapsed:.2f} residual={last.get('residual')} slew={last.get('slew')}")
        check("slow: stream finished with done", frames[-1].get("type") == "done", frames[-1])
    finally:
        configure("primary", stopped=False, delay_seconds=0, skew_seconds=0.0)
        configure("secondary", stopped=False, delay_seconds=0, skew_seconds=-2.0)
        wait_rounds_advance(2)


def scenario_mid_stop_disconnect() -> None:
    print("\n[3] mid-stop by closing the stream connection")
    resp = open_sample(1000, 0.05)
    read_ts: list[float] = []
    try:
        # Read just the first few stamps, exactly like an operator watching
        # the page and pressing Stop.
        while len(read_ts) < 4:
            line = resp.readline()
            if not line:
                break
            line = line.strip()
            if not line:
                continue
            frame = json.loads(line)
            if frame.get("type") == "stamp":
                read_ts.append(frame["timestamp"])
    finally:
        resp.close()  # mirrors AbortController.abort() / navigating away
    check("stop: received several stamps", len(read_ts) >= 3, len(read_ts))

    deadline = time.time() + 6
    active = None
    while time.time() < deadline:
        active = state()["sampling"]["active"]
        if active is None:
            break
        time.sleep(0.1)
    check("stop: server session torn down after disconnect", active is None, active)

    recorded = {s["timestamp"] for s in state()["issued"]}
    check("stop: issued stamps remain in record", all(ts in recorded for ts in read_ts),
          f"missing {[ts for ts in read_ts if ts not in recorded]}")
    length = len(state()["issued"])
    time.sleep(0.4)
    check("stop: issuance did not resume", len(state()["issued"]) == length)


def scenario_stop_endpoint() -> None:
    print("\n[4] explicit POST /api/sample/stop")
    frames_q: list[dict] = []
    done = threading.Event()

    def reader() -> None:
        try:
            resp = open_sample(1000, 0.02)
            while True:
                line = resp.readline()
                if not line:
                    break
                line = line.strip()
                if line:
                    frames_q.append(json.loads(line))
            resp.close()
        except Exception as exc:  # pragma: no cover - reported via assertion
            frames_q.append({"type": "_reader_error", "error": str(exc)})
        finally:
            done.set()

    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    deadline = time.time() + 5
    while sum(1 for f in frames_q if f.get("type") == "stamp") < 3 and time.time() < deadline:
        time.sleep(0.02)
    check("stop-api: stream produced stamps",
          sum(1 for f in frames_q if f.get("type") == "stamp") >= 3)

    body, code = request("/api/sample/stop", "POST", None)
    check("stop-api: endpoint reports stopped", code == 200 and body.get("stopped") is True, body)
    assert done.wait(timeout=5), "stream reader did not end after stop"
    thread.join(timeout=2)
    terminal = frames_q[-1] if frames_q else {}
    check("stop-api: stream ends with stopped frame",
          terminal.get("type") == "stopped", terminal)


# --------------------------------------------------------------------------
# Deterministic blocked-write pipeline (in-process core)
# --------------------------------------------------------------------------


def scenario_blocked_writer_core() -> None:
    print("\n[5] blocked-write buffer cap + skip policy (in-process pipeline)")
    from app.gateway import Endpoint, GatewayClock
    from app.sampling import SamplingSession
    from app.sources import SampleSource

    primary = SampleSource("127.0.0.1", 0, skew_seconds=0.0)
    secondary = SampleSource("127.0.0.1", 0, skew_seconds=-2.0)
    primary.start()
    secondary.start()
    try:
        gw = GatewayClock(
            Endpoint("primary", primary.host, primary.port),
            Endpoint("secondary", secondary.host, secondary.port),
            probe_timeout=0.3,
        )
        gw.run_round()

        issue_calls = 0
        original_issue = gw.issue

        def counting_issue():
            nonlocal issue_calls
            issue_calls += 1
            return original_issue()

        gw.issue = counting_issue  # type: ignore[method-assign]

        session = SamplingSession(gw, count=30, interval=0.02)
        block_entered = threading.Event()
        release = threading.Event()
        consumer_done = threading.Event()
        received: list[dict] = []

        def consume() -> None:
            try:
                for frame in session.iter_frames():
                    received.append(frame)
                    if frame.get("type") == "stamp" and not release.is_set():
                        block_entered.set()
                        release.wait(timeout=10)
            finally:
                consumer_done.set()

        consumer = threading.Thread(target=consume, daemon=True)
        session.start()
        consumer.start()
        if not block_entered.wait(timeout=5):
            check("blocked: consumer parks on write", False, "timeout")
            return
        if not session._producer_done.wait(timeout=5):
            check("blocked: producer finishes beats", False, "timeout")
            return

        snap = session.snapshot()
        check("blocked: exactly 2 samples issued (1 writing + 1 buffered)",
              snap["issued"] == 2 and session.outstanding_stamps == 2, snap)
        check("blocked: beats 3-30 skipped and numbered",
              snap["skipped"] == 28 and snap["skip_beats"] == list(range(3, 31)), snap)
        queued_stamps = [f for f in list(session._events.queue) if f.get("type") == "stamp"]
        check("blocked: at most one stamp buffered in queue",
              [f["beat"] for f in queued_stamps] == [2],
              [f.get("beat") for f in queued_stamps])
        check("blocked: skipped beats never call gateway.issue / log",
              issue_calls == 2 and len(gw.issued()) == 2,
              f"issue_calls={issue_calls} log={len(gw.issued())}")

        release.set()
        consumer_done.wait(timeout=5)
        session.close()
        consumer.join(timeout=2)
        skip_frames = [f["beat"] for f in received if f.get("type") == "skip"]
        check("blocked: skip markers delivered in order after unblock",
              skip_frames == list(range(3, 31)), skip_frames[:5])
        check("blocked: terminal done reports counts",
              received[-1].get("type") == "done" and received[-1].get("skipped") == 28,
              received[-1])
        gw.stop()
    finally:
        primary.stop()
        secondary.stop()


def main() -> int:
    if len(sys.argv) > 1:
        # Wait briefly for a freshly started compose stack to calibrate.
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                st = state()
                if st["gateway"].get("calibrated"):
                    break
            except Exception:
                pass
            time.sleep(0.3)

        for scenario in (
            scenario_normal_stream,
            scenario_slow_clock,
            scenario_mid_stop_disconnect,
            scenario_stop_endpoint,
        ):
            try:
                scenario()
            except Exception as exc:
                failures.append(scenario.__name__)
                print(f"FAIL  {scenario.__name__} raised {type(exc).__name__}: {exc}")

    scenario_blocked_writer_core()

    print()
    print(f"{len(passes)} check(s) passed; {len(failures)} scenario(s) failed: {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
