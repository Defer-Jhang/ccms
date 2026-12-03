"""Schedule recurring W2002 requests and the three W2003 charging steps."""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable


class W2002W2003Scheduler:
    """Submit one W2002 request and three spaced W2003 requests per cycle."""

    def __init__(
        self,
        submit_command: Callable[[str, int, int, int], None],
        logger,
        clear_pending_commands: Callable[[], None] | None = None,
    ):
        self._submit_command = submit_command
        self._logger = logger
        self._clear_pending_commands = clear_pending_commands
        self._state_lock = threading.Lock()
        self._stop_event = None
        self._thread = None
        self._intervals_minutes = None

    @staticmethod
    def _interval_seconds(minutes: float, name: str) -> float:
        try:
            value = float(minutes)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be a positive number of minutes") from exc
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"{name} must be a positive number of minutes")
        return value * 60

    def start(
        self,
        w2002_interval_minutes: float = 30,
        w2003_interval_minutes: float = 5,
        minimum_cycle_overhead_seconds: float = 0,
    ) -> bool:
        """Start or reconfigure the schedule."""
        w2002_interval = self._interval_seconds(w2002_interval_minutes, "W2002 interval")
        w2003_interval = self._interval_seconds(w2003_interval_minutes, "W2003 interval")
        try:
            overhead = float(minimum_cycle_overhead_seconds)
        except (TypeError, ValueError) as exc:
            raise ValueError("W2002 send overhead must be non-negative") from exc
        if not math.isfinite(overhead) or overhead < 0:
            raise ValueError("W2002 send overhead must be non-negative")
        if w2002_interval < overhead + 3 * w2003_interval:
            raise ValueError(
                "W2002 interval must cover the W2002 send duration plus "
                "three W2003 intervals; increase W2002 or decrease W2003"
            )

        # Apply new settings immediately if the scheduler is already active.
        self.stop()

        with self._state_lock:
            stop_event = threading.Event()
            thread = threading.Thread(
                target=self._run,
                args=(stop_event, w2002_interval, w2003_interval),
                name="W2002W2003Scheduler",
                daemon=True,
            )
            self._stop_event = stop_event
            self._thread = thread
            self._intervals_minutes = (
                float(w2002_interval_minutes),
                float(w2003_interval_minutes),
            )
            thread.start()
        return True

    def stop(self) -> bool:
        """Stop the schedule and return whether a running schedule was stopped."""
        with self._state_lock:
            thread = self._thread
            stop_event = self._stop_event
            running = thread is not None and thread.is_alive() and stop_event is not None
            if running:
                stop_event.set()

        if running and thread is not threading.current_thread():
            thread.join()
        if self._clear_pending_commands is not None:
            self._clear_pending_commands()
        return running

    def status(self) -> tuple[bool, tuple[float, float] | None]:
        """Return whether the schedule is running and its configured intervals."""
        with self._state_lock:
            running = self._thread is not None and self._thread.is_alive()
            return running, self._intervals_minutes

    def _run(self, stop_event: threading.Event, w2002_interval: float, w2003_interval: float):
        try:
            while not stop_event.is_set():
                cycle_started = time.monotonic()
                completion = self._submit_command("w2002", 1, 84, 1)
                self._logger.info("[W-CYCLE] queued w2002 1 84 1")
                if self._wait_for_completion(completion, stop_event):
                    return

                for step in (1, 2, 3):
                    if stop_event.wait(w2003_interval):
                        return
                    completion = self._submit_command("w2003", 1, 84, step)
                    self._logger.info(f"[W-CYCLE] queued w2003 1 84 {step}")
                    if self._wait_for_completion(completion, stop_event):
                        return

                next_cycle = cycle_started + w2002_interval
                remaining = max(0.0, next_cycle - time.monotonic())
                if stop_event.wait(remaining):
                    return
        except Exception:
            self._logger.exception("[W-CYCLE] scheduler stopped after an error")

    @staticmethod
    def _wait_for_completion(completion, stop_event: threading.Event) -> bool:
        """Wait for an optional command-completion event; return if stopped."""
        if completion is None:
            return stop_event.is_set()
        while not stop_event.is_set():
            if completion.wait(timeout=0.25):
                return False
        return True
