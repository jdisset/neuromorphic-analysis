"""JobQueue -- async runtime for executing jobs."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
import traceback
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from collections.abc import Callable, Iterable, Iterator, Sequence

from dracon import RawExpression, SymbolTable
from pydantic import BaseModel, ConfigDict, PrivateAttr, model_validator

if TYPE_CHECKING:
    from .reactor import WatcherEngine

from typing import Literal

from .admission import Origin, Refused
from .clock import ENV as CLOCK_ENV, Clock
from .commands import (
    ExecutionAttempt,
    Job,
    DataPipe,
    Worktree,
    lineage_done,
    lineage_heads,
    make_attempt,
)
from .events import ClockEvent, OutputEvent, RuntimeEvent, StatusEvent
from .status import DONE_STATUSES, JobStatus, TERMINAL_STATUSES
from .model import Runtime, evaluate
from .protocol import STATE_DIR
from .runtime_ctx import runtime_scope
from .executables import ComposeExec, DraconExec, PipelineExec, ShellExec
from .filters import FilterCallable, resolve_filter
from .hosts import ContainerHost, Host, HostSpec, SSHHost
from .resources import HostScheduler, ResourceHold, ResourceOvercommit
from .store import AttemptRecord, BroodmonStore, load_spec, record_from_attempt
from .utils import strip_ansi

if TYPE_CHECKING:
    from .pipeline import Pipeline
    from .reactor import WatcherEngine

log = logging.getLogger(__name__)

ASYNCIO_SLEEP_INTERVAL = 0.025  # seconds, for asyncio sleep in queue processing
SUSPENDED = 5.0  # real seconds: a longer gap between two looks at an attempt is a suspension

_TIMED_CHECK = """import os, signal, subprocess, sys
p = subprocess.Popen(sys.argv[2], shell=True, start_new_session=True)
try:
    sys.exit(p.wait(timeout=float(sys.argv[1])))
except subprocess.TimeoutExpired:
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    sys.exit(1)
"""


@dataclass
class Plan:
    """A compose before it happens: the jobs to add, the namesakes they replace,
    the edges to register, and what of its settings the daemon lacks (pools,
    channel retentions, named filters); what it keeps or cannot apply is in
    `notes`. `edge_ids` once committed."""

    jobs: list[ExecutionAttempt]
    edges: list
    replaced: list[ExecutionAttempt]
    vars: dict
    clock: Clock | None = None
    hosts: dict[str, Host] = field(default_factory=dict)
    pools: dict[str, float] = field(default_factory=dict)
    retention: dict[str, int] = field(default_factory=dict)
    filters: dict[str, FilterCallable] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    edge_ids: list[str] = field(default_factory=list)


# what a compose brings to a daemon; the other settings are the daemon's own
_COMPOSABLE = frozenset({"parallelism", "resources", "hosts", "filters"})


def _lacking(kind: str, declared: dict, have: dict, notes: list[str]) -> dict:
    """What of `declared` the daemon lacks. One it has keeps its value, with a note."""
    for name in sorted(declared.keys() & have.keys()):
        if declared[name] != have[name]:
            notes.append(f"{kind} {name!r} kept at {have[name]}, not {declared[name]}")
    return {k: v for k, v in declared.items() if k not in have}


@dataclass(frozen=True)
class JobContext:
    uuid: str
    name: str
    tags: dict[str, str]
    group: str
    job_dir: str | None


def _stdin_source(path: str | None, text: str | None) -> bytes | str | None:
    """A job's stdin: a file (relative to the daemon's cwd) or literal text."""
    if path:
        return str(Path(path).absolute())
    return text.encode() if text is not None else None


class _ThreadStdio:
    """A sys.stdout/stderr stand-in: a thread that opened a capture writes into
    its own buffer, every other thread writes through. Per-job output capture
    for concurrent in-process jobs, without swapping the global stream."""

    def __init__(self, real):
        self._real = real
        self._local = threading.local()

    def _target(self):
        return getattr(self._local, "buf", None) or self._real

    def write(self, s: str) -> int:
        return self._target().write(s)

    def flush(self):
        self._target().flush()

    def __getattr__(self, name: str):
        return getattr(self._real, name)

    @contextlib.contextmanager
    def capture(self, buf: io.StringIO):
        self._local.buf = buf
        try:
            yield
        finally:
            self._local.buf = None


def _thread_stdio() -> tuple[_ThreadStdio, _ThreadStdio]:
    for name in ("stdout", "stderr"):
        if not isinstance(getattr(sys, name), _ThreadStdio):
            setattr(sys, name, _ThreadStdio(getattr(sys, name)))
    return sys.stdout, sys.stderr  # type: ignore[return-value]


def _check_branches(jobs: list[ExecutionAttempt]):
    """`Refused` when a job's worktree branch (one known before it runs) is taken:
    it is the job's own, made when it starts."""
    branches = [
        b
        for a in jobs
        if isinstance(a.spec.worktree, Worktree)
        and isinstance(b := a.spec.worktree.branch, str)
        and not isinstance(b, RawExpression)
    ]
    for b in branches:
        git = ["git", "rev-parse", "--verify", "--quiet", f"refs/heads/{b}"]
        if branches.count(b) > 1 or subprocess.run(git, capture_output=True).returncode == 0:
            raise Refused(f"branch {b!r} is taken: a worktree branch is its job's own")


async def _sh(command: str) -> str | None:
    """Run a shell command to completion; returns its stderr on failure."""
    proc = await asyncio.create_subprocess_shell(
        command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    _, stderr = await proc.communicate()
    return None if proc.returncode == 0 else stderr.decode(errors="replace").strip()


class JobQueue(BaseModel):
    """A priority queue for jobs to be executed."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    n_parallel: int = 1
    store: BroodmonStore | None = None
    daemon_name: str | None = None
    socket_dir: str | None = None  # where the daemon's socket is: jobs are told (BROODMON_SOCKET_DIR)
    hosts: dict[str, HostSpec] = {}
    default_env: dict[str, Runtime] = {}
    keep_session: bool = False  # keep finished jobs' tmux sessions for inspection

    _jobs: dict[str, ExecutionAttempt] = {}
    _queue_started: bool = False
    _queue_finished: bool = False
    _queue_paused: bool = False
    _closing: bool = False  # shutting down: nothing new starts, what ran is cleaned up
    _capacities: dict[str, float] = PrivateAttr(default_factory=lambda: {"slots": 1})  # bases
    _holds: dict[str, ResourceHold] = PrivateAttr(default_factory=dict)
    _default_cost: dict[str, float] = PrivateAttr(default_factory=lambda: {"slots": 1})
    _overcommit: Literal["cap", "error"] = PrivateAttr(default="cap")
    _scheduler: HostScheduler | None = PrivateAttr(None)
    _worker_thread: threading.Thread | None = PrivateAttr(None)
    _event_listeners: list[Callable[[RuntimeEvent], object]] = PrivateAttr(default_factory=list)
    _lock: threading.RLock = PrivateAttr(default_factory=threading.RLock)
    _name_index: dict[str, str] = PrivateAttr(default_factory=dict)
    _sorted_cache: list[ExecutionAttempt] | None = PrivateAttr(None)
    _sorted_dirty: bool = PrivateAttr(True)
    _watcher_engine: "WatcherEngine | None" = PrivateAttr(None)
    _artifact_dir: Path | None = PrivateAttr(None)
    _running_containers: set[str] = PrivateAttr(default_factory=set)
    _container_gates: defaultdict[str, asyncio.Lock] = PrivateAttr(
        default_factory=lambda: defaultdict(asyncio.Lock)
    )
    _job_dirs: dict[str, Path] = PrivateAttr(default_factory=dict)
    _vocabulary: SymbolTable | None = PrivateAttr(default=None)
    _transitions: int = PrivateAttr(0)  # terminal transitions whose reactions are still being wired
    _clock: Clock = PrivateAttr(default_factory=Clock)
    _ticks: Callable[[], float] = PrivateAttr(default=time.monotonic)  # real seconds, for what a job has run

    @model_validator(mode="after")
    def _sync_n_parallel(self):
        self._capacities = {"slots": float(self.n_parallel)}
        self._default_cost = {"slots": 1.0}
        if self._vocabulary is None:
            from .protocol import BROODMON_VOCABULARY

            self._vocabulary = BROODMON_VOCABULARY
        return self

    @classmethod
    def from_config(
        cls,
        pipeline: Pipeline,
        store: BroodmonStore | None = None,
        *,
        snapshot: Pipeline | None = None,
        vocabulary: SymbolTable | None = None,
        daemon_name: str | None = None,
        socket_dir: str | None = None,
        keep_session: bool = False,
    ) -> JobQueue:
        """The one way an execution config becomes a queue: pool, hosts, env,
        artifact dir and the edge engine, wired together for every runner."""
        from .reactor import WatcherEngine

        exc = pipeline.execution
        q = cls(
            store=store,
            hosts=exc.hosts,
            default_env=exc.default_env,
            daemon_name=daemon_name,
            socket_dir=socket_dir,
            keep_session=keep_session,
        )
        if vocabulary is not None:
            q._vocabulary = vocabulary
        q.configure_resources(exc.resources, exc.default_cost, exc.overcommit)
        if store and (kept := store.clock()):  # a restart keeps the world's time
            q._clock = Clock.model_validate_json(kept)
        elif pipeline.clock:
            q.set_clock(pipeline.clock)
        if exc.artifact_dir:
            q.setup_artifact_dir(exc.artifact_dir, pipeline=snapshot)
        q._watcher_engine = WatcherEngine(
            q,
            store=store,
            named_filters=exc.filters,
            channel_retention={c.name: c.retention for c in pipeline.channels},
            review=exc.review,
        )
        return q

    def add_event_listener(self, cb: Callable[[RuntimeEvent], object]):
        self._event_listeners.append(cb)

    def remove_event_listener(self, cb: Callable[[RuntimeEvent], object]):
        try:
            self._event_listeners.remove(cb)
        except ValueError:
            log.debug("remove_event_listener: listener not found (already removed?)")

    def emit_event(self, event: RuntimeEvent):
        """Fan an event out to every listener -- the one in-process event bus.
        Listener failures are isolated: one bad listener must not kill the
        emitting job task or starve the others."""
        for cb in list(self._event_listeners):
            try:
                cb(event)
            except Exception:
                log.exception("event listener failed for %s", event.event)

    def configure_resources(
        self,
        capacities: dict[str, float],
        default_cost: dict[str, float] | None = None,
        overcommit: Literal["cap", "error"] = "cap",
    ):
        """Set resource pool configuration (must be called before start_queue)."""
        self._capacities = dict(capacities)
        self._default_cost = dict(default_cost or {})
        self._overcommit = overcommit

    def setup_artifact_dir(
        self,
        artifact_dir: str,
        pipeline: object | None = None,
    ):
        from .pipeline import Pipeline, dump_pipeline_snapshot

        path = Path(artifact_dir)
        path.mkdir(parents=True, exist_ok=True)
        self._artifact_dir = path
        if pipeline is not None and isinstance(pipeline, Pipeline):
            dump_pipeline_snapshot(pipeline, path / "pipeline.yaml")

    @property
    def clock(self) -> Clock:
        return self._clock

    def set_clock(self, clock: Clock):
        self._clock = clock
        if self.store:
            self.store.put_clock(clock.model_dump_json())
        self.emit_event(ClockEvent(clock=clock))

    def set_resource(self, name: str, capacity: float, until: float | None = None):
        """The one way a pool's capacity changes, from any thread. Untimed, it is
        the pool's new base and any hold ends. Timed, a hold: the pool grants
        `capacity` until then, its base after. Of overlapping holds the one
        ending last wins; a hold already over changes nothing."""
        with self._lock:
            held = self._holds.get(name)
            if until is None:
                self._capacities[name] = capacity
                self._holds.pop(name, None)
            elif name not in self._capacities:
                raise ValueError(f"unknown resource {name!r}: a hold returns a pool to its base")
            elif until <= time.time() or (held and until < held.until):
                return
            else:
                base = self._capacities[name]
                self._holds[name] = ResourceHold(capacity=capacity, base=base, until=until)
            if self.store and (hold := self._holds.get(name)):
                self.store.put_hold(name, hold.capacity, hold.until)
            elif self.store:
                self.store.drop_hold(name)
            self._sync_gate(name)

    def _sync_gate(self, name: str):
        """Under the lock: the running pool grants what the queue holds."""
        gate = self._scheduler._gates.get("local") if self._scheduler else None
        if gate is not None:
            hold = self._holds.get(name)
            gate.set_capacity(name, self._capacities[name], hold.capacity if hold else None)

    def expire_holds(self):
        """Pools whose hold is over grant their base again."""
        now = time.time()
        with self._lock:
            for name, hold in list(self._holds.items()):
                if hold.until <= now:
                    self.set_resource(name, hold.base)
                    log.info("resource %s hold over, back to %s", name, hold.base)

    def restore_holds(self):
        """A restarted daemon's holds, over its own bases; those that ended
        while it was down are over."""
        assert self.store, "restoring needs the store it reads"
        for rec in self.store.holds():
            self.store.drop_hold(rec.name)
            try:
                self.set_resource(rec.name, rec.capacity, rec.until)
            except ValueError as e:
                log.warning("hold dropped at restart: %s", e)

    @property
    def holds(self) -> dict[str, ResourceHold]:
        with self._lock:
            return dict(self._holds)

    @property
    def resources(self) -> dict[str, tuple[float, float]]:
        """Returns {resource: (used, total)} -- current usage snapshot."""
        if self._scheduler:
            return self._scheduler.usage
        with self._lock:
            return {
                k: (0.0, h.capacity if (h := self._holds.get(k)) else v)
                for k, v in self._capacities.items()
            }

    @property
    def pool_size(self) -> int:
        """Slot count derived from resources, for display."""
        usage = self.resources
        return int(usage["slots"][1]) if "slots" in usage else 1

    def _register_job(self, cmd: ExecutionAttempt) -> None:
        cmd._on_cancel = self._on_cancelled
        if self.store:
            cmd._store = self.store
            self.store.insert_job(record_from_attempt(cmd))

    def _ensure_watcher_engine(self) -> WatcherEngine:
        if self._watcher_engine is None:
            from .reactor import WatcherEngine

            self._watcher_engine = WatcherEngine(self, store=self.store)
        return self._watcher_engine  # type: ignore[return-value]

    def _register_own_edges(self, cmd: ExecutionAttempt):
        """A job's own edges (then:, after:) bind to its identity, never its name:
        no namesake or sibling feeds them. Inline edges bind once per lineage, so
        retries keep them and a relaunch starts fresh. Each edge catches up on
        what already settled; a dependency's Ready decides once."""
        from .conditions import StatusCondition
        from .edges import Edge
        from .operations import ReadyOperation
        from .selectors import Selector

        inline = cmd.spec.then if cmd.lineage == cmd.uuid else []
        if not (cmd.depends_on or inline):
            return
        engine = self._ensure_watcher_engine()
        own = Selector(jobs=[cmd.uuid])
        origin = Origin.of(cmd)  # its own edges act as the job
        for edge in inline:  # a copy: the engine mutates what it holds
            edge = edge.model_copy(update={"source": edge.source or own, "origin": origin})
            engine.add(edge, vars=cmd._vars)
        done = list(DONE_STATUSES)
        for dep in cmd.depends_on:
            engine.add(
                Edge(
                    name=f"dep:{cmd.uuid}<-{dep.job}",
                    source=Selector(jobs=[dep.job], status_in=done),
                    condition=StatusCondition(status=done),
                    target=[ReadyOperation(job=cmd.uuid, dep_source=dep.job, on_fail=dep.on_fail)],
                    max_fires=None,
                )
            )

    def _resolve_job_unlocked(self, ref: str) -> ExecutionAttempt | None:
        """Resolve a job ref without locking (caller must hold _lock)."""
        if ref in self._jobs:
            return self._jobs[ref]
        uid = self._name_index.get(ref)
        if uid and uid in self._jobs:
            return self._jobs[uid]
        name_match = None
        prefix_matches: list[ExecutionAttempt] = []
        for cmd in self._jobs.values():
            if cmd.name == ref:
                name_match = cmd
            elif cmd.uuid and cmd.uuid.startswith(ref):
                prefix_matches.append(cmd)
        if name_match:
            return name_match
        return prefix_matches[0] if len(prefix_matches) == 1 else None

    def resolve_job(self, ref: str) -> ExecutionAttempt | None:
        """Resolve a job reference (UUID first, then name -- last match wins)."""
        with self._lock:
            return self._resolve_job_unlocked(ref)

    def restore(self, records: Iterable[AttemptRecord]):
        """A restarted daemon's history, from the store: each attempt settled and never run
        again (its lexical scope is not persisted). One the old daemon left unsettled was
        lost with it, and settles as failed."""
        assert self.store, "restoring needs the store it reads"
        for rec in records:
            status = JobStatus(rec.status)
            if status not in DONE_STATUSES:
                status = JobStatus.FAILED
                self.store.update_status(rec.uuid, status.value, finished_at=time.time())
                self.store.add_event(rec.uuid, "lost", f"daemon restarted while {rec.status}")
            try:
                spec = load_spec(rec.spec_dump)
            except Exception as e:  # a record from another vocabulary still lists
                log.warning("restoring %s without its spec: %s", rec.uuid, e)
                spec = Job()
            cmd = make_attempt(spec.model_copy(update={"name": rec.name}), uuid_val=rec.uuid)
            cmd._store, cmd._on_cancel = self.store, self._on_cancelled
            cmd._forced_status, cmd._picked, cmd._settled = status, True, True
            cmd._started_at, cmd._finished_at, cmd.elapsed = rec.started_at, rec.finished_at, rec.elapsed
            cmd.created_at, cmd.created_by, cmd.launch = rec.created_at, rec.created_by, rec.launch
            cmd._exit_code = rec.exit_code
            cmd._output_path = Path(rec.output_path) if rec.output_path else None
            with self._lock:
                self._jobs[cmd.uuid] = cmd
                if cmd.name:
                    self._name_index[cmd.name] = cmd.uuid
                self._sorted_dirty = True

    def add_jobs(self, commands: Sequence[ExecutionAttempt | Job | str]):
        for cmd in commands:
            self.add_job(cmd)

    def _dep_adjacency(self) -> dict[str, list[str]]:
        """Build adjacency: job ref -> list of upstream refs. Caller must hold _lock."""
        adj: dict[str, list[str]] = {}
        for cmd in self._jobs.values():
            ref = cmd.name or cmd.uuid
            if cmd.depends_on:
                adj[ref] = [d.job for d in cmd.depends_on]
        return adj

    def _bind_identity(self, cmd: ExecutionAttempt):
        """name/group/tags are a job's identity in the graph: their runtime
        expressions resolve at registration, in the job's captured scope."""
        spec = cmd.spec
        ident = {"name": spec.name, "group": spec.group, "tags": spec.tags}
        bound = evaluate(ident, runtime_scope(self, self.store, cmd._vars))
        if bound is not ident:
            cmd.spec = spec.model_copy(update=bound)  # type: ignore[arg-type]

    def add_job(self, command: ExecutionAttempt | Job | str):
        if isinstance(command, str):
            command = make_attempt(command)
        elif isinstance(command, Job):
            command = make_attempt(command)
        self._bind_identity(command)

        has_deps = bool(command.depends_on)
        with self._lock:
            if command.uuid in self._jobs:
                raise ValueError(f"Job with UUID {command.uuid} already exists in queue")
            self._jobs[command.uuid] = command
            if command.name:
                self._name_index[command.name] = command.uuid
            self._sorted_dirty = True

            if has_deps:
                from .edges import has_blocking_cycle

                adj = self._dep_adjacency()
                ref = command.name or command.uuid
                for dep in command.depends_on:
                    if has_blocking_cycle(adj, dep.job, ref):
                        del self._jobs[command.uuid]
                        if command.name and self._name_index.get(command.name) == command.uuid:
                            del self._name_index[command.name]
                        raise ValueError(f"Adding '{command}' would create a dependency cycle")

                command._required_deps = {d.job for d in command.depends_on}
                command._dep_status = JobStatus.WAITING

            self._register_job(command)

            if self._queue_started and self._queue_finished:
                self._queue_finished = False
                self._start_worker_thread()

        # outside the lock: engine._execute_operation -> resolve_job reacquires it
        self._register_own_edges(command)

    def start_queue(self):
        if self._queue_started:
            return

        self._queue_started = True
        self._queue_finished = False

        for cmd in self._jobs.values():
            if not cmd._picked and not cmd.cancelled:
                self._set_status(cmd, cmd.get_status())

        self._start_worker_thread()

    def _start_worker_thread(self):
        def worker():
            asyncio.run(self._async_run_queue())

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        self._worker_thread = thread

    def close(self):
        """Take no more jobs. Once those running have ended (each removing its worktree) the worker returns,
        whatever still waits: a waiting job is restored by the next daemon."""
        with self._lock:
            self._closing = True

    @property
    def closed(self) -> bool:
        return self._closing

    async def end_work(self):
        self.close()
        self.pause_queue()
        active = [cmd for cmd in self.jobs if not cmd.get_status().is_done]
        for cmd in active:
            cmd.pause()
        for cmd in active:
            cmd.cancel()
        await asyncio.to_thread(self.join_worker, None)
        # A docker exec client can die while its descendants keep running inside the container.
        for host in self.hosts.values():
            if isinstance(host, ContainerHost) and host._cname() in self._running_containers:
                if err := await _sh(f"{shlex.quote(host.runtime)} restart -t 0 {host._cname()}"):
                    raise RuntimeError(err)

    def join_worker(self, timeout: float | None = 5.0):
        t = self._worker_thread
        if t is not None and t.is_alive():
            t.join(timeout=timeout)

    def _set_status(self, cmd: ExecutionAttempt, status: JobStatus, **store_kwargs: object):
        """Every status change: persisted first, so reactions read a consistent store."""
        if self.store:
            self.store.update_status(cmd.uuid, status.value, elapsed=cmd.elapsed, **store_kwargs)
        self.emit_event(StatusEvent(uuid=cmd.uuid, status=status))

    @contextlib.contextmanager
    def _transition(self):
        """A job reads as terminal before the event its edges react to has been
        emitted; all_done waits until every such transition has completed."""
        with self._lock:
            self._transitions += 1
        try:
            yield
        finally:
            with self._lock:
                self._transitions -= 1

    def _finish(self, cmd: ExecutionAttempt, status: JobStatus, **store_kwargs: object):
        """The terminal transition, exactly once per attempt."""
        with self._transition():
            with self._lock:
                if cmd._settled:
                    return
                cmd._settled = True
            self._set_status(cmd, status, **store_kwargs)

    def _on_cancelled(self, cmd: ExecutionAttempt):
        """A cancel is the status change, whatever the attempt was doing; its
        run task, if any, winds down without starting anything."""
        self._finish(cmd, JobStatus.CANCELLED, finished_at=time.time())

    def block(self, cmd: ExecutionAttempt):
        cmd._dep_status = JobStatus.BLOCKED
        self._finish(cmd, JobStatus.BLOCKED)

    def lineage_head(self, cmd: ExecutionAttempt) -> ExecutionAttempt:
        with self._lock:
            return lineage_heads(
                [cmd, *(c for c in self._jobs.values() if c.lineage == cmd.lineage)]
            )[0]

    def clone_attempt(
        self, cmd: ExecutionAttempt, delay: float = 0.0, actor: str = "broodmon"
    ) -> ExecutionAttempt:
        """Add the next attempt of cmd's lineage: same spec and name, next
        generation. A lineage runs one attempt at a time: `Refused` while it is live."""
        with self._lock:
            head = self.lineage_head(cmd)
            if (status := head.get_status()) not in DONE_STATUSES:
                raise Refused(
                    f"{head} is still {status.value}: a lineage runs one attempt at a time"
                )
            clone = head.clone()
            clone.created_by = actor
            tags = {
                **head.tags,
                "_lineage": head.lineage,
                "_clone_gen": str(head.generation + 1),
                "_prev_uuid": head.uuid,
            }
            clone.spec = head.spec.model_copy(update={"tags": tags})
            clone._start_after = time.time() + delay
            self.add_job(clone)
        return clone

    def counts(self, jobs: Iterable[ExecutionAttempt] | None = None) -> Counter[JobStatus]:
        """The one status tally (all jobs by default)."""
        with self._lock:
            return Counter(c.get_status() for c in (self._jobs.values() if jobs is None else jobs))

    def _emit_output(self, cmd: ExecutionAttempt, data: bytes):
        if not data:
            return
        if cmd._store and cmd.uuid:
            cmd._store.append_output(cmd.uuid, data)
        if cmd._output_file:
            cmd._output_file.write(strip_ansi(data.decode("utf-8", errors="replace")))
            cmd._output_file.flush()
        if cmd.uuid:
            size = self.store.get_output_size(cmd.uuid) if self.store else len(data)
            self.emit_event(OutputEvent(uuid=cmd.uuid, size=size, data=data))

    def _drain_output(self, cmd: ExecutionAttempt) -> None:
        if cmd.process:
            self._emit_output(cmd, cmd.process.read_output())

    @staticmethod
    def _close_output_file(cmd: ExecutionAttempt) -> None:
        if cmd._output_file:
            cmd._output_file.close()
            cmd._output_file = None

    def _job_dir(self, cmd: ExecutionAttempt) -> Path:
        """The attempt's artifact dir: artifact_dir/jobs/<name>, uuid-suffixed
        when another attempt with the same name already claimed it."""
        if cmd.uuid not in self._job_dirs:
            if self._artifact_dir:
                path = self._artifact_dir / "jobs" / (cmd.name or cmd.uuid)
                if path in self._job_dirs.values():
                    path = path.with_name(f"{path.name}.{cmd.uuid[:8]}")
            else:
                path = Path(STATE_DIR, "artifacts", cmd.uuid).expanduser()
            self._job_dirs[cmd.uuid] = path
        path = self._job_dirs[cmd.uuid]
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _setup_job_dir(self, cmd: ExecutionAttempt) -> Path | None:
        if not self._artifact_dir:
            return None
        job_dir = self._job_dir(cmd)
        if not cmd._output_file:
            log_path = job_dir / "output.log"
            cmd._output_file = open(log_path, "w")  # noqa: SIM115
            cmd._output_path = log_path
        return job_dir

    def _run_job_extract(self, cmd: ExecutionAttempt) -> None:
        if not cmd.spec.extract or not self.store or not cmd.uuid:
            return
        from .conditions import extract_merged

        full_text = self.store.read_full_output(cmd.uuid).decode(errors="replace")
        meta: dict[str, str] = {}
        for key, extractor in cmd.spec.extract.items():
            meta.update(extract_merged(key, extractor, full_text))
        if meta:
            self.store.meta_set(cmd.uuid, meta)
            from .events import MetaEvent

            for k, v in meta.items():
                self.emit_event(MetaEvent(uuid=cmd.uuid, key=k, value=v))

    def _dump_job_meta(self, cmd: ExecutionAttempt, final_status: JobStatus) -> None:
        if not self._artifact_dir:
            return
        job_dir = self._job_dir(cmd)
        extracted = self.store.meta_get(cmd.uuid) if (self.store and cmd.uuid) else {}
        meta = {
            "uuid": cmd.uuid,
            "name": cmd.name,
            "group": cmd.group,
            "tags": dict(cmd.tags),
            "status": final_status.value,
            "exit_code": cmd.exit_code,
            "started_at": cmd.started_at,
            "finished_at": cmd.finished_at,
            "duration": cmd.elapsed if cmd.started_at else None,
            "host": cmd._assigned_host,
            "worktree": cmd.worktree_path,
            "cwd": cmd._effective_cwd or cmd.cwd,
            "command": cmd.command,
            "args": cmd.args,
            "extracted": extracted,
        }
        (job_dir / "meta.json").write_text(json.dumps(meta, indent=2, default=str))

    def _job_host(self, cmd: ExecutionAttempt) -> Host:
        """The one Host a job runs on, shared by execution, collection and
        cleanup: its inline host, else its assigned alias."""
        if cmd._host is None:
            alias = cmd._assigned_host or "local"
            inline = cmd.spec.host if isinstance(cmd.spec.host, Host) else None
            sched = self._scheduler
            cmd._host = inline or (sched.get_host(alias) if sched else Host())
        return cmd._host

    async def collect_artifacts(self, cmd: ExecutionAttempt, dest: Path | None = None) -> bool:
        """Copy the job's declared artifacts from its host into `dest` (default:
        its job dir). Directory patterns (`src/`) keep their name under `dest`.
        Returns whether every copy succeeded."""
        host = self._job_host(cmd)
        cwd = cmd._effective_cwd or cmd.cwd or host.cwd or "."
        ok = True
        base = dest or self._job_dir(cmd)
        for pattern in cmd.spec.artifacts:
            target = base / pattern.rstrip("/") if pattern.endswith("/") else base
            target.mkdir(parents=True, exist_ok=True)
            shell_cmd = host.copy_command(cwd, pattern, str(target), cmd.uuid)
            if shell_cmd is None:
                continue
            err = await _sh(shell_cmd)
            if err is not None:
                ok = False
                log.warning("artifact collection failed for %s: %s", cmd.name or cmd.uuid, err)
        cmd._collect_failed = not ok
        return ok

    def _lower_dracon_subprocess(self, cmd: ExecutionAttempt, exe: DraconExec) -> ShellExec:
        import sys

        spool = (
            (self._artifact_dir / "dracon") if self._artifact_dir else Path("/tmp/broodmon-dracon")
        )
        spool.mkdir(parents=True, exist_ok=True)
        stem = cmd.uuid or "job"
        # deferred form: pickle (dump() can't carry a DeferredNode's scope). else YAML.
        if exe.deferred is not None:
            import pickle

            preamble_path = spool / f"{stem}.pkl"
            preamble_path.write_bytes(pickle.dumps(exe))
        else:
            from dracon import dump

            preamble_path = spool / f"{stem}.yaml"
            preamble_path.write_text(dump(exe))
        return ShellExec(
            command=sys.executable,
            args=["-m", "broodmon._run_program", str(preamble_path)],
        )

    async def _run_dracon_thread(self, cmd: ExecutionAttempt, exe: DraconExec) -> JobStatus:
        self._mark_running(cmd)
        buf = io.StringIO()
        exc: BaseException | None = None
        out, err = _thread_stdio()

        def _run_sync():
            nonlocal exc
            with contextlib.suppress(ImportError):
                import matplotlib

                matplotlib.use("Agg")
            try:
                program = exe.resolve()
                DraconExec.inject_program_context(program)
                with out.capture(buf), err.capture(buf):
                    program.run()
            except Exception as e:
                exc = e

        run = asyncio.ensure_future(asyncio.to_thread(_run_sync))
        while not run.done() and not self._timed_out(cmd):
            await asyncio.wait([run], timeout=ASYNCIO_SLEEP_INTERVAL)
        if not run.done():
            exc = TimeoutError(f"timed out after {cmd.timeout}s")
        else:
            self._emit_output(cmd, buf.getvalue().encode("utf-8"))
        if exc:
            tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
            self._emit_output(cmd, tb.encode("utf-8"))
        return JobStatus.FAILED if exc else JobStatus.SUCCESS

    def _runnable(self) -> list[ExecutionAttempt]:
        """Jobs a worker should take: never taken, not cancelled, deps met."""
        with self._lock:
            return [
                c
                for c in self._jobs.values()
                if not c._picked and not c.cancelled and c._dep_status is None
            ]

    async def _async_run_queue(self):
        with self._lock:
            all_hosts = {"local": Host(resources=self._capacities), **self.hosts}
            self._scheduler = HostScheduler(all_hosts, self._default_cost, self._overcommit)
            for name in self._holds:
                self._sync_gate(name)
        self._container_gates = defaultdict(asyncio.Lock)  # locks of this run's event loop
        pending: dict[asyncio.Task[None], ExecutionAttempt] = {}

        while True:
            for cmd in () if self._closing else self._runnable():
                cmd._picked = True
                task = asyncio.create_task(self._run_command(cmd))
                pending[task] = cmd
                task.add_done_callback(lambda t: pending.pop(t, None))
            if self._closing:
                # what ran was cancelled by whoever closed the queue and ends by itself; a job that
                # still waits for its slot would wait for ever, and stays queued for the next daemon
                for task, cmd in list(pending.items()):
                    if cmd._process is None:
                        task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=0.5, return_when=asyncio.FIRST_COMPLETED)
                continue
            if not self.all_done() and not self._closing:
                await asyncio.sleep(0.1)
                continue
            if self.daemon_name is None:
                await self.stop_shared_containers()
            await self._end_worktrees()
            if self._closing:
                return
            with self._lock:
                # decided under the lock add_job restarts the worker under: a job
                # added during the cleanup above is picked up, never stranded
                if self._runnable():
                    continue
                self._queue_finished = True
            return

    def satisfy_dep(self, job_uuid: str, dep_source: str, vars: dict[str, str] | None = None):
        cmd = self._jobs.get(job_uuid)
        if not cmd:
            return
        cmd._satisfied_deps.add(dep_source)
        if vars:
            cmd._vars.update(vars)
        if cmd._required_deps and cmd._satisfied_deps >= cmd._required_deps:
            cmd._dep_status = None

    def _wire_data_pipe(self, cmd: ExecutionAttempt):
        """stdin_from: the source's output, stored then live, as bytes into the job's
        feed; the source's end is the job's end of input."""
        pipe = cmd.stdin_from
        if pipe is None or not cmd._process or not (feed := cmd._process.feed):
            return
        if isinstance(pipe, str):
            pipe = DataPipe(from_job=pipe)
        source = self.resolve_job(pipe.from_job)
        if not source:
            return
        filt = resolve_filter(pipe.filter)
        source_done = source._finished_at is not None

        def send(data: bytes):
            if filt:
                data = filt(data.decode("utf-8", errors="replace")).encode("utf-8")
            if data:
                feed.write(data)

        if pipe.replay and self.store and source.uuid:
            send(self.store.read_full_output(source.uuid))
        if source_done:
            if pipe.close_on_finish:
                feed.end()
            return

        def on_event(event):
            if getattr(event, "uuid", None) != source.uuid:
                return
            if event.event == "output" and event.data:
                send(event.data)
            elif event.event == "status" and event.status in TERMINAL_STATUSES:
                self.remove_event_listener(on_event)
                if pipe.close_on_finish:
                    feed.end()

        self.add_event_listener(on_event)

    async def check_host(self, name: str, command: str, cwd: str | None, timeout: float) -> bool:
        """Run an observer's predicate on the named host. Only its exit status leaves the host; one that has not
        ended within `timeout` seconds is killed, with what it started, and does not hold."""
        host = self.hosts[name] if name != "local" else self.hosts.get(name, Host())
        if isinstance(host, ContainerHost):
            if host.lifetime != "shared":
                raise ValueError(f"{name} has no persistent machine to inspect")
            if error := await self._ensure_container(host, ""):
                raise RuntimeError(error)
        remote = isinstance(host, (ContainerHost, SSHHost))
        if remote:
            # Killing docker exec or ssh only kills the transport. Enforce the deadline on its host too.
            command = shlex.join(["python3", "-c", _TIMED_CHECK, str(timeout), command])
        shell = host.wrap(command, cwd=cwd, tty=False, env={CLOCK_ENV: self.clock.model_dump_json()})
        proc = await asyncio.create_subprocess_shell(
            shell, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            return await asyncio.wait_for(proc.wait(), timeout + (1 if remote else 0)) == 0
        except TimeoutError:
            return False
        finally:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
                await proc.wait()

    async def _ensure_container(self, host: ContainerHost, job_uuid: str) -> str | None:
        cname = host._cname(job_uuid)
        async with self._container_gates[
            cname
        ]:  # jobs that start together: the second finds the first's
            if cname in self._running_containers:
                return None
            if host.lifetime == "shared" and await _sh(host.owner_lives()) is None:
                return f"container {cname} belongs to a daemon that is still running"
            if err := await _sh(host.start_container(job_uuid, owner=str(os.getpid()))):
                return f"container {cname} failed to start: {err}"
            self._running_containers.add(cname)
            return None

    async def _cleanup_container(self, host: ContainerHost, job_uuid: str):
        if host.lifetime != "per_job":
            return
        await _sh(host.stop_container(job_uuid))
        self._running_containers.discard(host._cname(job_uuid))

    async def stop_shared_containers(self):
        """Release shared machines when the standalone queue finishes or the daemon shuts down."""
        if not self._running_containers:
            return
        # only stop containers that are still tracked (shared ones)
        # per_job containers are stopped in _cleanup_container
        hosts = list(self.hosts.values())
        shared = {
            h._cname() for h in hosts if isinstance(h, ContainerHost) and h.lifetime == "shared"
        }
        for cname in list(self._running_containers & shared):
            for h in hosts:
                if isinstance(h, ContainerHost) and h._cname() == cname:
                    await _sh(h.stop_container())
                    self._running_containers.discard(cname)
                    break

    async def _setup_worktree(self, cmd: ExecutionAttempt) -> str | None:
        """The attempt's own checkout of the daemon's repository: at HEAD, detached,
        or on its branch, which the lineage's first attempt makes and the next continue."""
        path, branch = f"/tmp/broodmon-wt-{cmd.uuid[:12]}", cmd._worktree_branch
        if not branch:
            where = f"{shlex.quote(path)} --detach"
        elif cmd.generation == 0:
            where = f"-b {shlex.quote(branch)} {shlex.quote(path)}"
        else:
            where = f"{shlex.quote(path)} {shlex.quote(branch)}"
        if err := await _sh(f"git worktree add {where}"):
            return f"worktree setup failed: {err}"
        cmd._worktree_path = cmd._effective_cwd = path
        return None

    async def _end_worktree(self, cmd: ExecutionAttempt, final: JobStatus | None = None):
        """An attempt's worktree, ended once. One with a branch ends with its attempt,
        however that ends (`final`): what it holds is committed to the branch, which is
        from then on the handle on the work. A detached one stays for whatever reacts
        to its job (`jobs.worktree`, `!Collect`, a job run in it) and ends when the queue
        drains. Either is kept when its artifacts or its commit could not be saved."""
        if not (path := cmd._worktree_path) or cmd._worktree_ended:
            return
        cmd._worktree_ended = True
        kept = "its artifacts could not be collected" if cmd._collect_failed else None
        if (branch := cmd._worktree_branch) and final:
            msg = shlex.quote(f"{cmd.name or cmd.uuid}: {final.value}")
            commit = f"git add -A && {{ git diff --cached --quiet || git commit -q -m {msg}; }}"
            if err := await _sh(f"cd {shlex.quote(path)} && {commit}"):
                kept = f"its work could not be committed to {branch}: {err}"
        if kept:
            log.warning("worktree %s of %s kept: %s", path, cmd.name or cmd.uuid, kept)
        else:
            await _sh(f"git worktree remove --force {shlex.quote(path)}")

    async def _end_worktrees(self):
        """When the queue drains: the detached worktrees nothing can react to any more."""
        for cmd in list(self._jobs.values()):
            await self._end_worktree(cmd)

    async def _prepare_host(self, cmd: ExecutionAttempt, host: Host) -> str | None:
        """Bring up the job's workspace and container; an error string means the
        job must fail without running."""
        if cmd.spec.worktree or host.worktree:
            if isinstance(host, SSHHost):
                return "worktree: true needs a local or container host"
            if err := await self._setup_worktree(cmd):
                return err
            if isinstance(host, ContainerHost):
                # the worktree is local: mount it into a container of its own
                host = cmd._host = host.model_copy(
                    update={
                        "volumes": [*host.volumes, f"{cmd._worktree_path}:/workspace"],
                        "lifetime": "per_job",
                    }
                )
                cmd._effective_cwd = "/workspace"
        if isinstance(host, ContainerHost):
            return await self._ensure_container(host, cmd.uuid)
        return None

    async def _run_command(self, cmd: ExecutionAttempt):
        sched = self._scheduler
        assert sched is not None, "HostScheduler not initialized before running a command"

        # dep vars were populated by reactor via _fire_ready -> satisfy_dep
        if (delay := cmd._start_after - time.time()) > 0:
            await asyncio.sleep(delay)

        # placement: the Host resolved here is the one execution, collection and
        # cleanup all use; a placement error fails the job once it is running
        setup_error: str | None = None
        structural = isinstance(cmd.spec.executable, (ComposeExec, PipelineExec))
        alias = cmd.host if isinstance(cmd.host, str) else None
        host_name = "local"
        try:
            host_name = sched.resolve_host({**self._default_cost, **cmd.spec.resources}, alias)
            cmd._demand = {} if structural else sched.resolve_demand_for(cmd.spec, host_name)
        except KeyError as e:
            setup_error = str(e.args[0])
        except ResourceOvercommit as e:
            setup_error = str(e)
        cmd._assigned_host = host_name

        if cmd.cancelled:
            return  # cancelled during its retry delay: the cancel settled it
        cmd._dep_status = JobStatus.QUEUED
        self._set_status(cmd, JobStatus.QUEUED)
        await sched.acquire(cmd._demand, cmd.priority, cmd.uuid, host_name)
        try:
            while self._queue_paused and not cmd.cancelled:
                await asyncio.sleep(ASYNCIO_SLEEP_INTERVAL)
            if cmd.cancelled or self._closing:
                return  # cancelled while queued: the cancel settled it. Or the queue closed: it stays queued
            try:
                final = await self._execute(cmd, setup_error)
            except Exception as e:
                log.exception("job %s failed to run", cmd.name or cmd.uuid)
                self._emit_output(cmd, f"broodmon: {e!r}\n".encode())
                if cmd.process and cmd.process.is_running():
                    cmd.process.terminate()
                final = JobStatus.FAILED
            if cmd._worktree_branch:  # before it reads as finished: its branch holds the work by then
                await self._end_worktree(cmd, final)
            self._settle(cmd, final)
        finally:
            await sched.release(cmd.uuid, host_name)
            if isinstance(cmd._host, ContainerHost):
                await self._cleanup_container(cmd._host, cmd.uuid)

    def _settle(self, cmd: ExecutionAttempt, final: JobStatus):
        with self._transition():
            self._settle_attempt(cmd, final)

    def _settle_attempt(self, cmd: ExecutionAttempt, final: JobStatus):
        """End of an attempt. Extracted meta and the retry attempt are in place
        before the terminal event, so whatever reacts to it sees them."""
        cmd._finished_at = cmd._finished_at or time.time()
        cmd._forced_status = final
        self._close_output_file(cmd)
        if cmd.process:
            cmd.process.cleanup()
        self._run_job_extract(cmd)
        status = cmd.get_status()  # a cancel wins over the run's own verdict
        retry = cmd.spec.retry
        if status == JobStatus.FAILED and retry and self.lineage_head(cmd).generation < retry.max:
            self.clone_attempt(cmd, delay=retry.delay)
        if self.store:
            self.store.add_event(
                cmd.uuid, "finished", detail=json.dumps({"exit_code": cmd.exit_code})
            )
        self._dump_job_meta(cmd, status)
        self._finish(cmd, status, finished_at=cmd.finished_at, exit_code=cmd.exit_code)

    def _timed_out(self, cmd: ExecutionAttempt) -> bool:
        """Count the time since the last look into the attempt's elapsed time, the
        one its timeout and its duration read: real seconds (a process runs in real
        time whatever the world's clock says), never while paused, and a gap longer
        than SUSPENDED (the machine slept, the daemon was stopped) as SUSPENDED.
        Whether the attempt is now past its timeout."""
        now = self._ticks()
        if (gap := max(now - cmd._looked, 0.0)) > SUSPENDED:
            log.info("job %s: %.0fs gap, not counted against it", cmd.name or cmd.uuid, gap)
        cmd.elapsed += 0.0 if cmd.is_paused() else min(gap, SUSPENDED)
        cmd._looked = now
        return cmd.timeout is not None and cmd.elapsed > cmd.timeout

    def _mark_running(self, cmd: ExecutionAttempt):
        """Once its work has started: the attempt reads, persists and announces running at once."""
        cmd._looked = self._ticks()  # its elapsed time counts from here
        cmd._dep_status, cmd._started_at = None, cmd._started_at or time.time()
        self._set_status(
            cmd,
            JobStatus.RUNNING,
            started_at=cmd._started_at,
            pid=cmd.pid,
            launch_json=cmd.launch.model_dump_json() if cmd.launch else None,
        )
        if self.store:
            self.store.add_event(cmd.uuid, "started")

    def _setup_failed(self, cmd: ExecutionAttempt, error: str) -> JobStatus:
        log.error("job %s not started: %s", cmd.name or cmd.uuid, error)
        self._emit_output(cmd, f"broodmon: {error}\n".encode())
        return JobStatus.FAILED

    async def _execute(self, cmd: ExecutionAttempt, setup_error: str | None) -> JobStatus:
        if setup_error is not None:
            return self._setup_failed(cmd, setup_error)
        exe = cmd.executable
        if isinstance(exe, DraconExec) and exe.isolation == "subprocess":
            exe = self._lower_dracon_subprocess(cmd, exe)
        if isinstance(exe, ComposeExec):
            return await self._run_compose(cmd, exe)
        if isinstance(exe, PipelineExec):
            return await self._run_pipeline(cmd, exe)
        if isinstance(exe, DraconExec):
            return await self._run_dracon_thread(cmd, exe)
        return await self._run_shell(cmd, exe)

    async def _run_compose(self, cmd: ExecutionAttempt, exe: ComposeExec) -> JobStatus:
        self._mark_running(cmd)
        ok = await self._compose(cmd, exe.spec, cmd.name or "Compose")
        return JobStatus.SUCCESS if ok else JobStatus.FAILED

    async def _compose(self, cmd: ExecutionAttempt, spec: object, label: str | None) -> bool:
        """A job's own compose, through the one door; a refusal fails the job."""
        from .operations import ComposeOperation
        from .protocol import ErrorResponse

        ctx = self._ensure_watcher_engine()._base_fire_ctx()
        ctx = ctx.with_source(
            label=label or "inline", job_uuid=cmd.uuid, vars={}, origin=Origin.of(cmd)
        )
        resp = await ctx.fire(ComposeOperation(spec=spec))
        if isinstance(resp, ErrorResponse):
            self._emit_output(cmd, f"broodmon: {resp.error}\n".encode())
        return not isinstance(resp, ErrorResponse)

    async def _run_pipeline(self, cmd: ExecutionAttempt, exe: PipelineExec) -> JobStatus:
        """Pipeline-as-job: children merge into THIS queue tagged _pipeline; the
        umbrella settles when every child lineage has, judged by its last attempt."""
        from .selectors import Selector, matches_selector

        program: Pipeline = exe.pipeline  # type: ignore[assignment]
        self._mark_running(cmd)
        tag = {"_pipeline": cmd.uuid}
        sel = Selector(tags=tag)
        specs = [
            s.model_copy(update={"tags": {**s.tags, **tag}})
            for s in (j.spec if isinstance(j, ExecutionAttempt) else j for j in program.jobs)
        ]
        edges = program.startup_edges(source=sel)
        if not await self._compose(cmd, {"jobs": specs, "edges": edges}, cmd.name):
            return JobStatus.FAILED
        children: list[ExecutionAttempt] = []
        while specs:
            children = [c for c in self.iter_jobs() if matches_selector(c, sel, self.store)]
            if cmd.cancelled:
                for c in children:
                    c.cancel()
                return JobStatus.CANCELLED
            if lineage_done(children):
                break
            await asyncio.sleep(ASYNCIO_SLEEP_INTERVAL)
        ok = all(h.get_status() == JobStatus.SUCCESS for h in lineage_heads(children))
        return JobStatus.SUCCESS if ok else JobStatus.FAILED

    async def _run_shell(self, cmd: ExecutionAttempt, exe: ShellExec) -> JobStatus:
        job_dir = self._setup_job_dir(cmd)
        job_ctx = JobContext(
            uuid=cmd.uuid,
            name=cmd.name or cmd.uuid,
            tags=cmd.spec.tags,
            group=cmd.spec.group or "",
            job_dir=str(job_dir) if job_dir else None,
        )
        scope = runtime_scope(
            self,
            self.store,
            {
                **cmd._vars,
                "self": job_ctx,
                "artifact_dir": self._artifact_dir,
                "daemon": self.daemon_name,
                "socket_dir": self.socket_dir,
                "clock": self._clock,
            },
        )
        effective_env = evaluate({**self.default_env, **cmd.env}, scope)
        exe = evaluate(exe, scope)
        if (cwd := evaluate(cmd.cwd, scope)) is not cmd.cwd:
            cmd._effective_cwd = cwd  # type: ignore[assignment]
        stdin_path = evaluate(cmd.spec.stdin, scope)
        stdin_text = evaluate(cmd.spec.stdin_text, scope)
        if isinstance(wt := cmd.spec.worktree, Worktree):
            cmd._worktree_branch = evaluate(wt.branch, scope)
        if err := await self._prepare_host(cmd, self._job_host(cmd)):
            return self._setup_failed(cmd, err)
        try:
            with self._lock:
                if self._closing or cmd.cancelled:
                    return JobStatus.CANCELLED
                cmd.start(
                    effective_env=effective_env,
                    host=cmd._host,
                    executable=exe,
                    keep_session=self.keep_session,
                    stdin=_stdin_source(stdin_path, stdin_text),
                )
        except ValueError as e:
            return self._setup_failed(cmd, str(e))
        self._wire_data_pipe(cmd)
        self._mark_running(cmd)

        timed_out = False
        while cmd.is_running() and not cmd.cancelled:
            await asyncio.sleep(ASYNCIO_SLEEP_INTERVAL)
            self._drain_output(cmd)
            if cmd.is_paused() != cmd._paused_notified:
                cmd._paused_notified = cmd.is_paused()
                self._set_status(cmd, JobStatus.PAUSED if cmd.is_paused() else JobStatus.RUNNING)
            if timed_out := self._timed_out(cmd):
                break
        if cmd.process and cmd.process.is_running():
            cmd.process.terminate()
        self._drain_output(cmd)
        if timed_out:
            self._emit_output(cmd, f"broodmon: timed out after {cmd.timeout}s\n".encode())
        if cmd.cancelled:
            return JobStatus.CANCELLED
        if timed_out or cmd.exit_code != 0:
            return JobStatus.FAILED
        # collect before the job reads as finished: success edges and waiters
        # must find the artifacts in place
        if cmd.spec.artifacts:
            await self.collect_artifacts(cmd)
        return JobStatus.SUCCESS

    def pause_queue(self):
        """Hold queued jobs and stop running ones; each run loop reports PAUSED."""
        with self._lock:
            self._queue_paused = True
        self._apply_to_running(lambda cmd: cmd.pause())

    def resume_queue(self):
        with self._lock:
            self._queue_paused = False
        self._apply_to_running(lambda cmd: cmd.resume())

    def is_paused(self) -> bool:
        with self._lock:
            return self._queue_paused

    def _apply_to_running(self, func):
        with self._lock:
            for cmd in filter(lambda c: c.is_running(), self._jobs.values()):
                func(cmd)

    def all_done(self) -> bool:
        if not self._queue_started or self._transitions:
            return False
        if any(n for s, n in self.counts().items() if s not in DONE_STATUSES):
            return False
        # unfired WhenAllDone watchers may still compose new jobs into the pipeline
        engine = self._watcher_engine
        return not (engine and engine.busy())

    @property
    def jobs(self) -> list[ExecutionAttempt]:
        with self._lock:
            if self._sorted_dirty:
                self._sorted_cache = sorted(
                    self._jobs.values(), key=lambda cmd: cmd.priority, reverse=True
                )
                self._sorted_dirty = False
            return list(self._sorted_cache or [])

    def get_job(self, uuid: str) -> ExecutionAttempt | None:
        with self._lock:
            return self._jobs.get(uuid)

    def iter_jobs(self) -> Iterator[ExecutionAttempt]:
        with self._lock:
            yield from self._jobs.values()

    def remove_job(self, uuid: str) -> bool:
        with self._lock:
            cmd = self._jobs.get(uuid)
            if cmd is None:
                return False
            cmd.cancel()
            del self._jobs[uuid]
            if cmd.name and self._name_index.get(cmd.name) == uuid:
                del self._name_index[cmd.name]
            self._sorted_dirty = True
            return True

    def select(self, selector, self_uuid: str | None = None) -> list[ExecutionAttempt]:
        """The one set-resolution path: every Selector consumer goes through here.

        Job refs resolve like resolve_job (name, uuid, or uuid prefix); "self"
        resolves against self_uuid and raises without one.
        """
        from .selectors import matches_selector

        with self._lock:
            if selector.jobs:
                resolved = []
                for r in selector.jobs:
                    if r == "self":
                        if not self_uuid:
                            raise ValueError("cannot resolve 'self' outside reactor context")
                        r = self_uuid
                    cmd = self._resolve_job_unlocked(r)
                    resolved.append(cmd.uuid if cmd else r)
                selector = selector.model_copy(update={"jobs": resolved})
            return [c for c in self._jobs.values() if matches_selector(c, selector, self.store)]

    def get_by_group(self, group: str) -> list[ExecutionAttempt]:
        with self._lock:
            return [c for c in self._jobs.values() if c.group == group]

    def plan(
        self,
        spec,
        composed_by: str | None = None,
        vars: dict | None = None,
        replace: bool = False,
        origin: Origin | None = None,
    ) -> Plan:
        """What merging `spec` would do, changing nothing; `Refused` if it reuses a
        live job's name without `replace`, or creates a job outside `origin`'s
        scope. Jobs inherit that scope and layer; edges carry the origin. `vars`
        is the composing fire's lexical scope: jobs and edges capture it and
        evaluate their own runtime expressions (identity here, the rest later)."""
        from .edges import _coerce_edge
        from .pipeline import Pipeline, declared_settings

        if isinstance(spec, dict):
            spec = Pipeline.model_validate(spec)
        origin = origin or Origin()
        label = composed_by or "inline"
        stamp = {"_composed_by": label, **({"_layer": origin.layer} if origin.layer else {})}
        jobs = []
        for js in spec.jobs:
            s = (js if isinstance(js, ExecutionAttempt) else make_attempt(js)).spec
            update = {"tags": {**s.tags, **stamp}, "scope": [*origin.scope, *s.scope]}
            attempt = make_attempt(s.model_copy(update=update))
            attempt.created_by = origin.actor
            attempt._vars = dict(vars or {})
            self._bind_identity(attempt)
            jobs.append(attempt)
        origin.check(jobs, self.store)
        names = [a.name for a in jobs if a.name]
        if dup := next((n for n in names if names.count(n) > 1), None):
            raise Refused(f"two jobs named {dup!r} in one compose")
        _check_branches(jobs)
        # a name is exact (never a uuid prefix); a settled namesake stays, as history
        namesakes = (self._jobs.get(self._name_index.get(n, "")) for n in names)
        replaced = [e for e in namesakes if e and e.get_status() not in DONE_STATUSES]
        if replaced and not replace:
            live = ", ".join(f"{e.name!r} ({e.get_status().value})" for e in replaced)
            raise Refused(f"{live} still live; replace: true replaces it")
        edges = [_coerce_edge(e).model_copy(update={"origin": origin}) for e in spec.edges]
        settings = declared_settings(spec.execution)
        notes = [f"{k} not applied: the daemon's own" for k in sorted(settings.keys() - _COMPOSABLE)]
        engine = self._ensure_watcher_engine()
        granted = {k: total for k, (_, total) in self.resources.items()}
        pools = _lacking("pool", settings.get("resources", {}), granted, notes)
        if pools and origin.scope:
            raise Refused(f"resource pools are outside the scope of {origin.actor}")
        notes += [f"pool {k!r} created at {v}" for k, v in pools.items()]
        retention = {c.name: c.retention for c in spec.channels}
        return Plan(
            jobs=jobs,
            edges=edges,
            replaced=replaced,
            vars=dict(vars or {}),
            clock=spec.clock,
            hosts=spec.execution.hosts,
            pools=pools,
            retention=_lacking("channel", retention, engine.channel_retention, notes),
            filters=_lacking("filter", settings.get("filters", {}), engine.named_filters, notes),
            notes=notes,
        )

    def commit(self, plan: Plan) -> Plan:
        if plan.clock:  # before its jobs start, so they read the time it sets
            self.set_clock(plan.clock)
        self.hosts.update(plan.hosts)  # before its jobs, which may name them and their pools
        if self._scheduler:
            self._scheduler.add_hosts(plan.hosts)
        for name, capacity in plan.pools.items():
            self.set_resource(name, capacity)
        engine = self._ensure_watcher_engine()
        engine.channel_retention.update(plan.retention)
        engine.named_filters.update(plan.filters)
        for existing in plan.replaced:
            existing.cancel()
        for attempt in plan.jobs:
            self.add_job(attempt)
            if self.store and attempt.uuid:
                self.store.add_event(attempt.uuid, "composed_from", attempt.tags["_composed_by"])
        plan.edge_ids = [engine.add(edge, vars=plan.vars) for edge in plan.edges]
        return plan

    def merge_pipeline(
        self,
        spec,
        composed_by: str | None = None,
        vars: dict | None = None,
        replace: bool = False,
    ) -> list[str]:
        """Merge jobs and edges into the running graph; returns the new jobs' uuids."""
        plan = self.plan(spec, composed_by, vars, replace)
        return [a.uuid for a in self.commit(plan).jobs if a.uuid]

    def group_summary(self, group: str) -> dict:
        cmds = self.get_by_group(group)
        counts = self.counts(cmds)
        tag_values: dict[str, set[str]] = {}
        for cmd in cmds:
            for k, v in cmd.tags.items():
                tag_values.setdefault(k, set()).add(v)
        return {
            "group": group,
            "total": len(cmds),
            **{s.value: counts[s] for s in JobStatus},
            "tags": {k: sorted(v) for k, v in tag_values.items()},
        }
