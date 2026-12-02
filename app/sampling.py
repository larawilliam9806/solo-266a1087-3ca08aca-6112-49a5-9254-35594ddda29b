"""Beat-scheduled batched sampling over one streaming HTTP connection.

The demo page used to call ``GET /api/time`` once per timestamp.  This module
implements the single-request alternative: a :class:`SamplingSession` runs a
beat loop that reuses :meth:`app.gateway.GatewayClock.issue` for every
*issued* sample and hands NDJSON frames to the HTTP streaming layer.

Contract
--------
* **One request, tick by tick.**  The endpoint streams one JSON object per
  line (``application/x-ndjson``): ``start``, then ``stamp`` / ``skip``
  frames in beat order, then a terminal ``done`` / ``stopped`` / ``error``.
* **Beats follow real elapsed time.**  Beat ``k`` is scheduled at the
  absolute monotonic deadline ``start + (k - 1) * interval``.  Waiting is
  interruptible; work or delivery stalls never accumulate sleep drift, and a
  beat whose deadline has already passed is evaluated immediately.
* **Every issuance reuses the gateway logic.**  A ``stamp`` frame is built
  from ``gateway.issue()`` -- the exact same call (and issuance log) as
  ``GET /api/time`` -- so the timestamp and source are those of the beat
  instant, including the monotonic / slow-clock catch-up behaviour.
* **Bounded write buffer.**  At most two issued samples are outstanding per
  session: the frame the consumer is currently writing (the HTTP send,
  suspended at the iterator ``yield``) plus at most one frame waiting in the
  event queue.  Two delivery credits are acquired per issued stamp and
  returned by the consumer only after the frame has been written.
* **Missed beats are skipped, not issued.**  When no delivery credit is
  available at a beat, the beat is recorded as a :class:`SkipRecord` and a
  ``skip`` frame carrying its 1-based beat number is queued.
  ``gateway.issue()`` is never called for a skipped beat, so nothing is added
  to the gateway issuance log.
* **Stop / disconnect.**  :meth:`SamplingSession.stop` (operator stop button,
  ``POST /api/sample/stop``, or the streaming iterator being closed because
  the connection dropped) ends the beat loop.  Stamps already issued stay in
  the gateway log because they were recorded by ``issue()``.

The core is transport-neutral: tests drive :meth:`SamplingSession.iter_frames`
with their own consumer and can block a frame to simulate a stalled
connection write.
"""

from __future__ import annotations

import queue
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Iterator

from .gateway import NotCalibrated

# Frame types on the NDJSON stream.
FRAME_START = "start"
FRAME_STAMP = "stamp"
FRAME_SKIP = "skip"
FRAME_DONE = "done"
FRAME_STOPPED = "stopped"
FRAME_ERROR = "error"
TERMINAL_FRAMES = frozenset({FRAME_DONE, FRAME_STOPPED, FRAME_ERROR})

#: One frame is being written and one more issued sample may be buffered.
MAX_OUTSTANDING_STAMPS = 2

#: Skip reason reported when the delivery pipeline has no free slot.
REASON_WRITE_BACKPRESSURE = "write_backpressure"


@dataclass(frozen=True)
class SkipRecord:
    """A planned beat that could not be delivered and was therefore not issued."""

    beat: int  # 1-based planned beat number
    reason: str
    at_mono: float  # monotonic instant at which the skip was decided

    def as_dict(self) -> dict[str, Any]:
        return {"beat": self.beat, "reason": self.reason, "at_mono": self.at_mono}


class SamplingSession:
    """Run one planned sampling sequence against a :class:`GatewayClock`.

    Parameters
    ----------
    gateway:
        Any object with an ``issue()`` method returning an
        :class:`~app.gateway.IssuedStamp` (the real gateway).
    count:
        Planned number of beats (and therefore of attempted issuances).
    interval:
        Seconds between beat deadlines (``0`` means "as fast as delivery
        allows", with the backpressure cap still in force).
    clock:
        Monotonic clock used for deadlines; injectable for tests.
    """

    def __init__(
        self,
        gateway: Any,
        *,
        count: int,
        interval: float,
        clock: Callable[[], float] = time.monotonic,
        session_id: str | None = None,
    ) -> None:
        self._gateway = gateway
        self.count = int(count)
        self.interval = float(interval)
        self._clock = clock
        self.id = session_id or uuid.uuid4().hex[:12]

        self._stop = threading.Event()
        # Ordered frames for the consumer/writer.  Control frames (start,
        # skip, terminal) do not consume delivery credits; stamp frames are
        # credit-bounded to MAX_OUTSTANDING_STAMPS total outstanding.
        self._events: queue.Queue[dict[str, Any]] = queue.Queue()
        self._credits = threading.BoundedSemaphore(MAX_OUTSTANDING_STAMPS)
        self._stats_lock = threading.Lock()

        self._thread: threading.Thread | None = None
        self._producer_done = threading.Event()
        self._closed = False

        # Public, lock-protected statistics (read by /api/state).
        self.status = "created"  # created -> running -> done | stopped | error
        self.error: str | None = None
        self.issued_count = 0
        self.skips: list[SkipRecord] = []
        self.started_mono: float | None = None
        self.finished_mono: float | None = None

    # ----- lifecycle ---------------------------------------------------
    def start(self) -> None:
        """Start the beat producer thread (idempotent)."""

        if self._thread is not None:
            return
        self.status = "running"
        self._thread = threading.Thread(
            target=self._run_producer,
            name=f"sample-beats-{self.id}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Request an early stop; the beat loop finishes at the next check."""

        self._stop.set()

    def close(self, timeout: float = 2.0) -> None:
        """Stop the session and wait for the producer thread to exit."""

        self._stop.set()
        self._closed = True
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def producer_finished(self) -> bool:
        return self._producer_done.is_set()

    @property
    def outstanding_stamps(self) -> int:
        """Issued stamps whose write has not completed (writing + buffered)."""

        return MAX_OUTSTANDING_STAMPS - self._credits._value

    # ----- statistics --------------------------------------------------
    def _record_issue(self) -> int:
        with self._stats_lock:
            self.issued_count += 1
            return self.issued_count

    def _record_skip(self, record: SkipRecord) -> int:
        with self._stats_lock:
            self.skips.append(record)
            return len(self.skips)

    def snapshot(self) -> dict[str, Any]:
        with self._stats_lock:
            skip_beats = [record.beat for record in self.skips]
            issued = self.issued_count
            skipped = len(self.skips)
        return {
            "id": self.id,
            "status": self.status,
            "count": self.count,
            "interval": self.interval,
            "issued": issued,
            "skipped": skipped,
            "skip_beats": skip_beats[-100:],
            "outstanding": self.outstanding_stamps,
            "started_at_mono": self.started_mono,
            "finished_at_mono": self.finished_mono,
            "error": self.error,
        }

    # ----- frame consumption (the HTTP writer side) --------------------
    def iter_frames(self) -> Iterator[dict[str, Any]]:
        """Yield ordered frames; the caller's write of each yielded frame is
        the connection write.  Resuming after a ``stamp`` yield returns the
        delivery credit, i.e. the credit is released only once the frame has
        been handed to / accepted by the write path.

        Closing the iterator early (client disconnect / response teardown)
        stops the producer so no further stamps are issued.
        """

        try:
            while True:
                frame = self._events.get()
                yield frame
                if frame["type"] == FRAME_STAMP:
                    # The write of this frame has completed (the consumer has
                    # advanced past the yield).
                    self._credits.release()
                if frame["type"] in TERMINAL_FRAMES:
                    return
        finally:
            # Consumer gone (disconnect, abort, generator close): stop issuing.
            self._stop.set()

    # ----- producer / beat loop ----------------------------------------
    def _emit(self, frame: dict[str, Any]) -> None:
        self._events.put(frame)

    def _run_producer(self) -> None:
        terminal = FRAME_DONE
        try:
            start = self._clock()
            self.started_mono = start
            self._emit(
                {
                    "type": FRAME_START,
                    "session_id": self.id,
                    "count": self.count,
                    "interval": self.interval,
                    "started_at_mono": start,
                }
            )

            for beat in range(1, self.count + 1):
                if self._stop.is_set():
                    terminal = FRAME_STOPPED
                    break

                # Absolute deadline: cadence is measured against real elapsed
                # time from the session start, never accumulated sleeps.
                deadline = start + (beat - 1) * self.interval
                remaining = deadline - self._clock()
                if remaining > 0 and self._stop.wait(remaining):
                    # stop() was requested while waiting for this beat.
                    terminal = FRAME_STOPPED
                    break
                if self._stop.is_set():
                    terminal = FRAME_STOPPED
                    break

                self._run_beat(beat, start)
        except Exception as exc:  # defensive: record and terminate the stream
            self.error = f"{type(exc).__name__}: {exc}"
            terminal = FRAME_ERROR
        finally:
            self.finished_mono = self._clock()
            self.status = terminal
            with self._stats_lock:
                issued = self.issued_count
                skipped = len(self.skips)
            self._emit(
                {
                    "type": terminal,
                    "session_id": self.id,
                    "count": self.count,
                    "interval": self.interval,
                    "issued": issued,
                    "skipped": skipped,
                    "skip_beats": [record.beat for record in self.skips],
                    "error": self.error,
                }
            )
            self._producer_done.set()

    def _run_beat(self, beat: int, start: float) -> None:
        now = self._clock()
        elapsed = now - start

        # Capacity check BEFORE issuance.  Two credits exist for the whole
        # session; a failed acquire means one stamp is being written and one
        # is already buffered -- this beat cannot be delivered on time.
        if not self._credits.acquire(timeout=0):
            record = SkipRecord(
                beat=beat,
                reason=REASON_WRITE_BACKPRESSURE,
                at_mono=now,
            )
            skipped_total = self._record_skip(record)
            self._emit(
                {
                    "type": FRAME_SKIP,
                    "beat": beat,
                    "reason": record.reason,
                    "elapsed": elapsed,
                    "skipped_total": skipped_total,
                }
            )
            return

        # Reuse the gateway's single issuance path: this records the stamp in
        # the gateway issuance log and applies the monotonic / catch-up logic.
        try:
            stamp = self._gateway.issue()
        except NotCalibrated:
            # No timeline yet; return the credit and let the terminal error
            # propagate (the HTTP endpoint pre-checks calibration, but a
            # direct core user can hit this).
            self._credits.release()
            raise

        issued_total = self._record_issue()
        frame: dict[str, Any] = {
            "type": FRAME_STAMP,
            "beat": beat,
            "elapsed": elapsed,
            "issued_total": issued_total,
        }
        frame.update(stamp.as_dict())
        self._emit(frame)


class SamplingRegistry:
    """Tracks live sampling sessions for status and explicit stop control."""

    def __init__(self, limit: int = 20) -> None:
        self._lock = threading.RLock()
        self._sessions: list[SamplingSession] = []
        self._limit = int(limit)

    def add(self, session: SamplingSession) -> None:
        with self._lock:
            self._sessions.append(session)
            if len(self._sessions) > self._limit:
                del self._sessions[: len(self._sessions) - self._limit]

    def remove(self, session: SamplingSession) -> None:
        with self._lock:
            try:
                self._sessions.remove(session)
            except ValueError:
                pass

    @property
    def active(self) -> SamplingSession | None:
        """Most recent session whose streaming response has not torn down."""

        with self._lock:
            for session in reversed(self._sessions):
                if not session.closed:
                    return session
        return None

    def stop_active(self) -> bool:
        session = self.active
        if session is None:
            return False
        session.stop()
        return True

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            active = self.active
            recent = [session.snapshot() for session in self._sessions[-5:]]
        return {
            "active": active.snapshot() if active is not None else None,
            "recent": recent,
        }
