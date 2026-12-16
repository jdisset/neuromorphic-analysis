"""Job status enum and terminal-state sets -- leaf module, no broodmon imports."""

from __future__ import annotations

from enum import Enum


class JobStatus(str, Enum):
    PENDING = "pending"
    WAITING = "waiting"
    BLOCKED = "blocked"
    QUEUED = "queued"
    RUNNING = "running"
    PAUSED = "paused"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        """True once execution has ended (success, failed, or cancelled)."""
        return self in TERMINAL_STATUSES

    @property
    def is_done(self) -> bool:
        """True once the job will not progress further (terminal or blocked)."""
        return self in DONE_STATUSES


TERMINAL_STATUSES = frozenset({JobStatus.SUCCESS, JobStatus.FAILED, JobStatus.CANCELLED})
DONE_STATUSES = TERMINAL_STATUSES | {JobStatus.BLOCKED}
