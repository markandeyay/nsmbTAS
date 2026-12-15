"""Injectable clocks. All times are integer milliseconds since the UTC epoch.

Deadlines must survive a reboot, so they use wall time. Wall time can step in either
direction; the scheduler's safety never rests on it (see the fencing rule in scheduler.py).
"""
import time


class SystemClock:
    def now_ms(self):
        return time.time_ns() // 1_000_000


class FakeClock:
    def __init__(self, now_ms=0):
        self._now = now_ms

    def now_ms(self):
        return self._now

    def advance(self, ms):
        if ms < 0:
            raise ValueError("advance() only moves forward; use step_to() to model a clock correction")
        self._now += ms

    def step_to(self, now_ms):
        """A wall-clock correction, possibly backwards."""
        self._now = now_ms
