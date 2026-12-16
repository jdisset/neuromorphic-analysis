"""clock: the time a daemon's world runs on.

A pipeline may declare a clock: where its time starts and how fast it runs against real time. The
daemon keeps it, time edges fire by it, clients read it (`get_clock`) and jobs find it in
$BROODMON_CLOCK. Without one, the world's time is the real time.
"""

from __future__ import annotations

import os
import time
from datetime import datetime

from pydantic import Field

from .model import Model

ENV = "BROODMON_CLOCK"


class Clock(Model):
    """World time: `start` at real time `set_at`, running `rate` times as fast. No start: real time."""

    start: datetime | None = None
    rate: float = Field(default=1.0, gt=0)
    set_at: float = Field(default_factory=time.time)

    def at(self, t: float) -> float:
        """The world time at real time `t`, both as epoch seconds."""
        return t if self.start is None else self.start.timestamp() + (t - self.set_at) * self.rate

    def now(self) -> float:
        return self.at(time.time())

    def faketime(self) -> dict[str, str]:
        """The environment that makes libfaketime show this clock in a process started now: its offset
        from real time, and the zone its start is read in. Each process runs at `rate` from its own
        start, so past rate 1 a long command drifts from the world."""
        if self.start is None:
            return {}
        rate = "" if self.rate == 1 else f" x{self.rate:g}"
        return {"FAKETIME": f"{self.now() - time.time():+.0f}{rate}"} | (
            {"TZ": zone} if (zone := _zone()) else {}
        )


def _zone() -> str:
    """This machine's time zone by name, which a clock's start is read in; empty when it has none."""
    try:
        return os.environ.get("TZ") or os.readlink("/etc/localtime").partition("zoneinfo/")[2]
    except OSError:
        return ""


REAL = Clock()  # the world's time when no pipeline declares one


def clock() -> Clock:
    """The clock of the daemon this process runs in as a job; real time outside one."""
    return Clock.model_validate_json(raw) if (raw := os.environ.get(ENV)) else REAL


def now() -> datetime:
    """The world's local time now, for this process."""
    return datetime.fromtimestamp(clock().now())
