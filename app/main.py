"""FastAPI time gateway with a browser demo for the sample sources.

Endpoints
---------
GET  /                      demo page
GET  /api/state             gateway + both sample sources + recent rounds/stamps
GET  /api/time              issue one timestamp now (503 before first calibration)
GET  /api/sample            one-request beat sampler: NDJSON stream of stamps
                            (aliases: /api/sampling, /api/time/stream);
                            query ``count`` and ``interval``
POST /api/sample/stop       stop the active sampling session
POST /api/probe             force one probe round now
POST /api/source/{name}     set skew/delay/stopped for ``primary`` or ``secondary``
"""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .gateway import Endpoint, GatewayClock, NotCalibrated
from .sampling import SamplingRegistry, SamplingSession
from .sources import SampleSource, build_default_sources


STATIC_DIR = Path(__file__).parent / "static"
PRIMARY_HOST = os.environ.get("PRIMARY_HOST", "127.0.0.1")
PRIMARY_PORT = int(os.environ.get("PRIMARY_PORT", "12345"))
SECONDARY_HOST = os.environ.get("SECONDARY_HOST", "127.0.0.1")
SECONDARY_PORT = int(os.environ.get("SECONDARY_PORT", "12346"))
SECONDARY_SKEW = float(os.environ.get("SECONDARY_SKEW", "-2.0"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "1.0"))
PROBE_INTERVAL = float(os.environ.get("PROBE_INTERVAL", "1.0"))

# Bounds for the one-request beat sampler (the page exposes the same limits).
SAMPLING_MAX_COUNT = 5000
SAMPLING_MAX_INTERVAL = 3600.0


class SourceConfig(BaseModel):
    skew_seconds: float | None = Field(default=None, ge=-60.0, le=60.0)
    delay_seconds: float | None = Field(default=None, ge=0.0, le=30.0)
    stopped: bool | None = None


def create_app(
    *,
    primary_source: SampleSource | None = None,
    secondary_source: SampleSource | None = None,
    start_probing: bool = True,
) -> FastAPI:
    """Build the app, optionally with injected sources (used by tests)."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        primary_source.start()
        secondary_source.start()
        if start_probing:
            gateway.start()
        try:
            yield
        finally:
            gateway.stop()
            primary_source.stop()
            secondary_source.stop()

    app = FastAPI(title="Time Gateway", version="1.0", lifespan=lifespan)

    if primary_source is None or secondary_source is None:
        primary_source, secondary_source = build_default_sources(
            PRIMARY_HOST,
            PRIMARY_PORT,
            SECONDARY_HOST,
            SECONDARY_PORT,
            secondary_skew=SECONDARY_SKEW,
        )

    # Sources are started by the lifespan handler.  Callers that need the port
    # of a source bound to port 0 (tests) start it before handing it in; start()
    # is idempotent, so the lifespan will not rebind it.
    if primary_source.port == 0 or secondary_source.port == 0:
        raise ValueError(
            "sources bound to port 0 must be started before create_app()"
        )

    gateway = GatewayClock(
        Endpoint("primary", primary_source.host, primary_source.port),
        Endpoint("secondary", secondary_source.host, secondary_source.port),
        probe_timeout=PROBE_TIMEOUT,
        probe_interval=PROBE_INTERVAL,
    )
    app.state.primary_source = primary_source
    app.state.secondary_source = secondary_source
    app.state.gateway = gateway
    sampling_registry = SamplingRegistry()
    app.state.sampling_registry = sampling_registry

    @app.get("/")
    def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    def _source(name: str) -> SampleSource:
        if name == "primary":
            return primary_source
        if name == "secondary":
            return secondary_source
        raise HTTPException(status_code=404, detail="unknown source")

    @app.get("/api/time")
    def api_time() -> dict:
        try:
            stamp = gateway.issue()
        except NotCalibrated:
            raise HTTPException(
                status_code=503,
                detail="time gateway is not calibrated yet; try again shortly",
            )
        return stamp.as_dict()

    async def _sample_response(
        request: Request,
        count: int,
        interval: float,
        *,
        sse: bool = False,
    ) -> StreamingResponse:
        """Build the single-request beat stream for one sampling run.

        Default wire format is newline-delimited JSON (``application/x-ndjson``,
        used by the page).  When the caller asks for Server-Sent Events
        (``Accept: text/event-stream`` or ``?format=sse``) frames are emitted
        as ``data: <json>\\n\\n`` on ``text/event-stream``.
        """

        # Once calibrated the gateway stays calibrated; keep the 503 contract
        # with /api/time for a stream opened before the first probe round.
        if not gateway.status()["calibrated"]:
            raise HTTPException(
                status_code=503,
                detail="time gateway is not calibrated yet; try again shortly",
            )

        session = SamplingSession(gateway, count=count, interval=interval)
        sampling_registry.add(session)
        frames = session.iter_frames()

        async def watch_disconnect() -> None:
            # Promptly stop the beat loop when the client connection is gone,
            # without waiting for response-task cancellation / generator GC.
            try:
                while True:
                    if await request.is_disconnected():
                        session.stop()
                        return
                    await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                raise

        async def stream():
            watcher = asyncio.create_task(watch_disconnect())
            session.start()
            try:
                while True:
                    # Drive the transport-neutral thread core one frame at a
                    # time.  The sync iterator releases a stamp's delivery
                    # credit only when advanced for the next frame, which is
                    # after the previous chunk's ASGI send has completed --
                    # this is the 1-writing + 1-buffered backpressure cap.
                    try:
                        frame = await asyncio.to_thread(next, frames)
                    except StopIteration:
                        break
                    payload = json.dumps(
                        frame, ensure_ascii=False, separators=(",", ":")
                    )
                    yield (f"data: {payload}\n\n" if sse else payload + "\n")
                    if frame.get("type") in (
                        "done",
                        "stopped",
                        "error",
                    ):
                        break
            except asyncio.CancelledError:
                # Client aborted / server tearing the response down.
                session.stop()
                raise
            finally:
                watcher.cancel()
                # Join the producer off the event loop; session.stop() makes
                # the beat wait return immediately.
                await asyncio.to_thread(session.close)
                sampling_registry.remove(session)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream" if sse else "application/x-ndjson",
            headers={
                "Cache-Control": "no-cache",
                # Disable buffering if the page is ever served behind nginx.
                "X-Accel-Buffering": "no",
            },
        )

    async def api_sample(
        request: Request,
        count: int = Query(default=10, ge=1, le=SAMPLING_MAX_COUNT),
        interval: float = Query(default=0.5, ge=0.0, le=SAMPLING_MAX_INTERVAL),
        format: str = Query(default="ndjson", pattern="^(ndjson|sse)$"),
    ) -> StreamingResponse:
        """One HTTP request that streams ``count`` beat-scheduled stamps.

        Frames are JSON objects (NDJSON by default; SSE with
        ``?format=sse`` or ``Accept: text/event-stream``): ``start``, zero
        or more ``stamp``/``skip`` frames in beat order, then a terminal
        frame.  Stop by aborting the request (the server detects the closed
        connection) or via ``POST /api/sample/stop``.
        """

        accept = request.headers.get("accept", "").lower()
        sse = format == "sse" or "text/event-stream" in accept
        return await _sample_response(request, count=count, interval=interval, sse=sse)

    # Same stream under the obvious aliases; the page uses /api/sample.
    for _path in (
        "/api/sample",
        "/api/sampling",
        "/api/time/stream",
        "/api/samples",
        "/api/stream",
        "/api/sampling/stream",
    ):
        app.add_api_route(_path, api_sample, methods=["GET"])

    @app.post("/api/sample/stop")
    def api_sample_stop() -> dict:
        """Stop the active sampling session (used by tests/ops; the page
        stops by aborting its stream request)."""

        stopped = sampling_registry.stop_active()
        session = sampling_registry.active
        return {
            "stopped": stopped,
            "session": session.snapshot() if session is not None else None,
        }

    @app.get("/api/state")
    def api_state() -> dict:
        return {
            "gateway": gateway.status(),
            "sources": {
                "primary": primary_source.state_snapshot(),
                "secondary": secondary_source.state_snapshot(),
            },
            "rounds": gateway.rounds(limit=60),
            "issued": gateway.issued(limit=60),
            "sampling": sampling_registry.snapshot(),
        }

    @app.post("/api/probe")
    def api_probe() -> dict:
        record = gateway.run_round()
        return {
            "chosen": record.chosen,
            "reason": record.reason,
            "calibration": record.calibration,
            "primary": {
                "ok": record.primary.ok,
                "offset": record.primary.offset,
                "rtt": record.primary.rtt,
            },
            "secondary": {
                "ok": record.secondary.ok,
                "offset": record.secondary.offset,
                "rtt": record.secondary.rtt,
            },
        }

    @app.post("/api/source/{name}")
    def api_configure_source(name: str, config: SourceConfig) -> dict:
        source = _source(name)
        source.configure(
            skew_seconds=config.skew_seconds,
            delay_seconds=config.delay_seconds,
            stopped=config.stopped,
        )
        return source.state_snapshot()

    return app


app = create_app()
