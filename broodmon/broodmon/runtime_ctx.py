"""Runtime context -- exposes live broodmon state to Dracon expressions."""

from __future__ import annotations

import functools
import re
from collections import Counter
from typing import TYPE_CHECKING

from .status import DONE_STATUSES, JobStatus, TERMINAL_STATUSES

if TYPE_CHECKING:
    from .queue import JobQueue
    from .resources import ResourceHold
    from .store import BroodmonStore

_min, _max = min, max


class JobQueryAPI:
    """Expression-friendly query interface over the job queue."""

    def __init__(self, queue: JobQueue, store: BroodmonStore | None):
        self._queue = queue
        self._store = store
        self._values_cache: dict[tuple[str, str | None], list[float]] = {}

    def _iter(
        self,
        status: str | None = None,
        group: str | None = None,
        tags: dict[str, str] | None = None,
    ):
        from .selectors import Selector

        sel = {"status_in": [status] if status else [], "groups": [group] if group else []}
        return iter(self._queue.select(Selector.model_validate({**sel, "tags": tags or {}})))

    def count(
        self,
        status: str | None = None,
        group: str | None = None,
        tags: dict[str, str] | None = None,
    ) -> int:
        return sum(1 for _ in self._iter(status, group, tags))

    def success_rate(self, group: str | None = None, tags: dict[str, str] | None = None) -> float:
        terminal = [
            cmd.get_status() == JobStatus.SUCCESS
            for cmd in self._iter(group=group, tags=tags)
            if cmd.get_status() in TERMINAL_STATUSES
        ]
        return sum(terminal) / len(terminal) if terminal else 0.0

    def values(self, pattern: str, group: str | None = None) -> list[float]:
        key = (pattern, group)
        if key in self._values_cache:
            return self._values_cache[key]
        result: list[float] = []
        if not self._store:
            self._values_cache[key] = result
            return result
        compiled = re.compile(pattern)
        for cmd in self._iter(group=group):
            text = self._store.read_full_output(cmd.uuid).decode(errors="replace")
            for m in compiled.finditer(text):
                if m.groups():
                    try:
                        result.append(float(m.group(1)))
                    except (ValueError, IndexError):
                        pass
        self._values_cache[key] = result
        return result

    def min(self, pattern: str, group: str | None = None) -> float | None:
        vals = self.values(pattern, group)
        return _min(vals) if vals else None

    def max(self, pattern: str, group: str | None = None) -> float | None:
        vals = self.values(pattern, group)
        return _max(vals) if vals else None

    def meta(self, key: str, name: str | None = None, uuid: str | None = None) -> str | None:
        if not self._store:
            return None
        cmd = self._resolve(name, uuid)
        if not cmd or not cmd.uuid:
            return None
        return self._store.meta_get(cmd.uuid, key).get(key)

    def _numeric_meta_values(self, key: str, group: str | None = None) -> list[tuple[float, str]]:
        if not self._store:
            return []
        pairs: list[tuple[float, str]] = []
        for cmd in self._iter(group=group):
            if not cmd.uuid:
                continue
            val = self._store.meta_get(cmd.uuid, key).get(key)
            if val is not None:
                try:
                    pairs.append((float(val), cmd.name or cmd.uuid))
                except ValueError:
                    pass
        return pairs

    def min_meta(self, key: str, group: str | None = None) -> float | None:
        pairs = self._numeric_meta_values(key, group)
        return _min(v for v, _ in pairs) if pairs else None

    def max_meta(self, key: str, group: str | None = None) -> float | None:
        pairs = self._numeric_meta_values(key, group)
        return _max(v for v, _ in pairs) if pairs else None

    def best_job(self, key: str, group: str | None = None) -> str | None:
        pairs = self._numeric_meta_values(key, group)
        return _min(pairs)[1] if pairs else None

    def status(self, name: str | None = None, uuid: str | None = None) -> str | None:
        cmd = self._resolve(name, uuid)
        return cmd.get_status().value if cmd else None

    def output_path(self, name: str | None = None, uuid: str | None = None) -> str | None:
        cmd = self._resolve(name, uuid)
        if not cmd:
            return None
        return str(cmd._output_path) if cmd._output_path else None

    def output(self, name: str | None = None, uuid: str | None = None, tail: int = 0) -> str:
        cmd = self._resolve(name, uuid)
        if not cmd or not self._store or not cmd.uuid:
            return ""
        data = self._store.read_full_output(cmd.uuid)
        lines = data.decode(errors="replace").splitlines()
        return "\n".join(lines[-tail:]) if tail else "\n".join(lines)

    def output_tail(self, uuid: str, n: int = 50) -> str:
        if not self._store:
            return ""
        data = self._store.read_full_output(uuid)
        lines = data.decode(errors="replace").splitlines()
        return "\n".join(lines[-n:])

    def exit_code(self, uuid: str) -> int | None:
        cmd = self._queue.resolve_job(uuid)
        return cmd.exit_code if cmd else None

    def cwd(self, name: str | None = None, uuid: str | None = None) -> str | None:
        cmd = self._resolve(name, uuid)
        if not cmd:
            return None
        return cmd._effective_cwd or cmd.cwd or None

    def worktree(self, name: str | None = None, uuid: str | None = None) -> str | None:
        cmd = self._resolve(name, uuid)
        return cmd.worktree_path if cmd else None

    def tags(self, name: str | None = None, uuid: str | None = None) -> dict[str, str]:
        cmd = self._resolve(name, uuid)
        return dict(cmd.tags) if cmd else {}

    def failure_report(self, uuid: str, tail_chars: int = 2000) -> str:
        """Structured failure report for supervisor consults (context on stdin)."""
        cmd = self._queue.resolve_job(uuid)
        if not cmd:
            return f"unknown job: {uuid}"
        from .executables import ShellExec
        from .utils import strip_ansi

        exe = cmd.executable
        full_cmd = exe.shell_string() if isinstance(exe, ShellExec) else str(cmd)
        tail = ""
        if self._store and cmd.uuid:
            total = self._store.get_output_size(cmd.uuid)
            data, _ = self._store.read_output(cmd.uuid, from_offset=max(0, total - tail_chars))
            tail = strip_ansi(data.decode("utf-8", errors="replace"))
        downstream = [
            str(c)
            for c in self._queue.jobs
            if any(d.job in (cmd.name, cmd.uuid) for d in c.depends_on)
        ]
        parts = [
            "A job failed.\n",
            f"Job: {cmd}",
            f"Command: {full_cmd}",
            f"Status: failed (exit code {cmd.exit_code})",
            f"Output (last {tail_chars} chars):",
            "---",
            tail,
            "---",
        ]
        if downstream:
            parts.append(f"\nDownstream jobs waiting: {', '.join(downstream)}")
        parts.append(
            "\nRespond with exactly one of:\n"
            "  RETRY / NEXT -- re-run the failed job\n"
            "  SKIP -- do nothing, let dependents' on_fail policy decide\n"
            "  ABORT / DONE -- cancel everything still pending"
        )
        return "\n".join(parts)

    def _resolve(self, name: str | None, uuid: str | None):
        ref = uuid or name
        return self._queue.resolve_job(ref) if ref else None


class QueueState:
    """Snapshot of queue job counts (the queue's one tally), cached per instance."""

    def __init__(self, queue: JobQueue):
        self._queue = queue

    @functools.cached_property
    def _counts(self) -> Counter[JobStatus]:
        return self._queue.counts()

    def _get(self, *statuses: JobStatus) -> int:
        return sum(self._counts[s] for s in statuses)

    @property
    def pending(self) -> int:
        return self._get(JobStatus.PENDING, JobStatus.WAITING, JobStatus.QUEUED)

    @property
    def running(self) -> int:
        return self._get(JobStatus.RUNNING)

    @property
    def succeeded(self) -> int:
        return self._get(JobStatus.SUCCESS)

    @property
    def failed(self) -> int:
        return self._get(JobStatus.FAILED)

    @property
    def total(self) -> int:
        return self._counts.total()

    @property
    def done(self) -> bool:
        return self.total > 0 and self.total == self._get(*DONE_STATUSES)


class ResourceState:
    """Expression-friendly view of resource pools."""

    def __init__(self, queue: JobQueue):
        self._queue = queue

    def _get(self, name: str) -> tuple[float, float]:
        return self._queue.resources.get(name, (0.0, 0.0))

    def available(self, name: str) -> float:
        used, total = self._get(name)
        return total - used

    def used(self, name: str) -> float:
        return self._get(name)[0]

    def capacity(self, name: str) -> float:
        return self._get(name)[1]

    def utilization(self, name: str) -> float:
        used, total = self._get(name)
        return used / total if total else 0.0

    def hold(self, name: str) -> ResourceHold | None:
        """The pool's hold (`capacity`, `base`, `until`), if it is held."""
        return self._queue.holds.get(name)


class ChannelAPI:
    """Expression-friendly wrapper over store channel methods."""

    def __init__(self, store: BroodmonStore):
        self._store = store

    def last(self, channel: str, msg_type: str | None = None) -> dict | None:
        msgs = self._store.channel_tail(channel, msg_type=msg_type, limit=1)
        return msgs[0] if msgs else None

    def count(self, channel: str, msg_type: str | None = None) -> int:
        return self._store.channel_count(channel, msg_type=msg_type)

    def messages(self, channel: str, msg_type: str | None = None, limit: int = 100) -> list[dict]:
        """The newest `limit` messages, newest first."""
        return self._store.channel_tail(channel, msg_type=msg_type, limit=limit)


def runtime_scope(queue: JobQueue, store: BroodmonStore | None, vars: dict | None = None) -> dict:
    """Names a runtime expression sees: live state, then the lexical `vars`
    (event, extracted captures, the composing fire's scope) on top."""
    ctx: dict = {
        "jobs": JobQueryAPI(queue, store),
        "queue": QueueState(queue),
        "resources": ResourceState(queue),
    }
    if store:
        ctx["channels"] = ChannelAPI(store)
    return {**ctx, **(vars or {})}
