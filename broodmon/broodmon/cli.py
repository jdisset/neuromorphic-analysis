from pydantic import BaseModel, Field, PrivateAttr
from dracon import (
    Arg,
    ConfigFile,
    HelpSection,
    Subcommand,
    dracon_program,
    split_layer_args,
    subcommand,
)
import asyncio
import hashlib
import os
import re as _re
import sys
import time
from datetime import datetime
from typing import Annotated, get_args as _get_args
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

from .commands import ExecutionAttempt, Job, Dependency, Schedule, lineage_heads
from .status import DONE_STATUSES, JobStatus
from .pipeline import ExecutionConfig, Pipeline, self_ref
from .protocol import SOCKET_DIR, STATE_DIR
from .queue import JobQueue
from .context import BROODMON_CONTEXT
from .filters import Filter, resolve_filter
from .hosts import SSHHost
from .store import BroodmonStore
from .display import format_duration, status_color, status_icon
from .utils import strip_ansi


_REPORTED = DONE_STATUSES | {JobStatus.RUNNING, JobStatus.WAITING}


def _with_parallelism(exc: ExecutionConfig, n: int | None) -> ExecutionConfig:
    """`-j N` caps concurrent jobs: a slot pool every job draws one slot from."""
    if n is None:
        return exc
    return exc.model_copy(
        update={
            "resources": {**exc.resources, "slots": n},
            "default_cost": {"slots": 1, **exc.default_cost},
        }
    )


def _failed(jobs: list[ExecutionAttempt]) -> bool:
    """A job's final attempt failed (a failure a later retry recovered doesn't count)."""
    return any(c.get_status() in (JobStatus.FAILED, JobStatus.BLOCKED) for c in lineage_heads(jobs))


def _wait_for_socket(path: str, timeout: float = 5.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return
        time.sleep(0.02)


@subcommand('run')
class RunCmd(BaseModel):
    """Run jobs in the board (or --headless)."""

    # bare-string positionals from `broodmon "cmd"` land here -- dracon clears
    # the parent's positionals in subcommand mode, so we mirror jobs on the
    # subcmd. Merged with ctx.jobs (from layered configs) at run time. A
    # command typed on the CLI is shell: raw, never dracon-interpolated.
    jobs: Annotated[list[Job | str], Arg(positional=True, raw=True, help="Jobs to run")] = []
    exit_after: Annotated[int, Arg(help="Delay before auto-exit after completion (seconds)")] = (
        Field(default=2, gt=0)
    )
    no_exit: Annotated[bool, Arg(help="Prevent automatic exit after completion")] = False
    output_dir: Annotated[
        str | None, Arg(help="Directory for per-job log files (ANSI-stripped)")
    ] = None
    headless: Annotated[
        bool,
        Arg(help="Run without the board; print status to console (default without a TTY)"),
    ] = False
    parallelism: Annotated[int | None, Arg(short='j', help="Max concurrent jobs")] = None

    _job_queue: JobQueue = PrivateAttr(default_factory=JobQueue)

    def _setup_output_dir(self, queue: JobQueue) -> Path:
        """Create output directory and open per-job log files."""
        if self.output_dir:
            out = Path(self.output_dir)
        else:
            ts = datetime.now().strftime("%Y-%m-%dT%H-%M-%S")
            h = hashlib.md5(f"{ts}{[str(c) for c in queue.jobs]}".encode()).hexdigest()[:8]
            out = Path(f"/tmp/broodmon-{ts}-{h}")
        out.mkdir(parents=True, exist_ok=True)
        for i, cmd in enumerate(queue.jobs):
            path = out / f"job-{i}.txt"
            f = open(path, 'w')  # noqa: SIM115
            f.write(f"# {cmd}\n\n")
            f.flush()
            cmd._output_file = f
            cmd._output_path = path
        return out

    @staticmethod
    def _tail_output_sync(store: BroodmonStore, uuid: str, n_lines: int = 3) -> Panel | None:
        """Return last N lines of output as a Panel, or None."""
        raw = store.read_full_output(uuid)
        if not raw:
            return None
        text = strip_ansi(raw.decode("utf-8", errors="replace"))
        lines = [ln for ln in text.splitlines() if ln.strip()]
        if not lines:
            return None
        tail = lines[-n_lines:]
        return Panel(
            "\n".join(tail),
            border_style=status_color(JobStatus.FAILED),
            style="dim",
            expand=False,
            padding=(0, 1),
        )

    def _run_headless(self, output_path: Path | None) -> int:
        """Run all jobs without TUI, printing Rich-formatted status lines."""
        console = Console()
        commands = self._job_queue.jobs
        n, pool = len(commands), self._job_queue.pool_size
        wall_start = time.time()
        idx_width = len(str(n - 1))
        store = self._job_queue.store

        # --- header: job table ---
        console.print(Rule(f"broodmon \u2500\u2500 {n} jobs, {pool} parallel", style="dim"))
        table = Table(show_header=False, box=None, padding=(0, 1), style="dim")
        table.add_column("job", style="dim", no_wrap=True)
        table.add_column("cmd", style="dim")
        MAX_LISTED = 15
        if n <= MAX_LISTED:
            for i, cmd in enumerate(commands):
                table.add_row(f"#{i}", str(cmd))
        else:
            for i in range(10):
                table.add_row(f"#{i}", str(commands[i]))
            table.add_row("", f"\u2026 {n - 13} more \u2026")
            for i in range(n - 3, n):
                table.add_row(f"#{i}", str(commands[i]))
        console.print(table)
        if output_path:
            console.print(f"[dim]Output \u2192 {output_path}[/]")
        console.print()

        # --- run ---
        self._job_queue.start_queue()
        statuses: dict[str | None, JobStatus] = {}
        cmd_idx = {cmd.uuid: i for i, cmd in enumerate(commands)}
        n_done = 0

        def report(cmd: ExecutionAttempt, status: JobStatus) -> None:
            nonlocal n_done
            color = {JobStatus.WAITING: "dim", JobStatus.CANCELLED: "yellow"}.get(
                status, status_color(status)
            )
            label = f"[dim]{cmd}[/]" if status == JobStatus.CANCELLED else str(cmd)
            left = Text.from_markup(
                f"[#555555]{datetime.now().strftime('%H:%M:%S')}[/]  [{color}]"
                f"{status_icon(status)}[/]  [bold]#{cmd_idx[cmd.uuid]:<{idx_width}}[/]  {label}"
            )
            if status in DONE_STATUSES:
                n_done += 1
                ok_or_fail = status in (JobStatus.SUCCESS, JobStatus.FAILED)
                dur = (
                    format_duration(cmd.finished_at - cmd.started_at)
                    if cmd.started_at and cmd.finished_at
                    else ""
                )
                exit_info = (
                    f"  [{color}]exit={cmd.exit_code}[/]"
                    if status == JobStatus.FAILED and cmd.exit_code is not None
                    else ""
                )
                right = Text.from_markup(
                    f"[dim]{dur}[/]{exit_info}  [{color if ok_or_fail else 'dim'}]{n_done}/{n}[/]"
                )
                left.append(" " * max(1, console.width - left.cell_len - right.cell_len))
                left.append(right)
            console.print(left)
            if status == JobStatus.FAILED and store and cmd.uuid:
                if panel := self._tail_output_sync(store, cmd.uuid):
                    console.print(panel)

        settle_deadline: float | None = None
        grace = float(self.exit_after)
        while True:
            time.sleep(0.1)
            commands = self._job_queue.jobs
            n = len(commands)
            for cmd in commands:
                cmd_idx.setdefault(cmd.uuid, len(cmd_idx))
                status = cmd.get_status()
                if statuses.get(cmd.uuid) == status:
                    continue
                statuses[cmd.uuid] = status
                if status in _REPORTED:
                    report(cmd, status)

            if self._job_queue.all_done() and not self.no_exit:
                if settle_deadline is None:
                    settle_deadline = time.time() + grace
                elif time.time() >= settle_deadline:
                    break
            else:
                settle_deadline = None

        commands = self._job_queue.jobs
        n = len(commands)

        # --- summary ---
        wall_elapsed = time.time() - wall_start
        n_ok = sum(1 for c in commands if c.get_status() == JobStatus.SUCCESS)
        n_fail = n - n_ok
        parts: list[str] = []
        if n_ok:
            parts.append(f"[{status_color(JobStatus.SUCCESS)}]{n_ok} passed[/]")
        if n_fail:
            parts.append(f"[{status_color(JobStatus.FAILED)}]{n_fail} failed[/]")
        console.print()
        console.print(
            Rule(
                f"{n} jobs in {format_duration(wall_elapsed)} \u2500\u2500 {', '.join(parts)}",
                style="dim",
            )
        )
        return int(_failed(commands))

    def run(self, ctx) -> int:
        """Run all jobs headless, or in the board when attached to a terminal."""
        exc = _with_parallelism(ctx.execution, self.parallelism)
        if self.headless or not (sys.stdin.isatty() and sys.stdout.isatty()):
            return self._run_headless_path(ctx, exc)
        self._run_tui(ctx, exc)
        return 0

    def _run_headless_path(self, ctx, exc: ExecutionConfig) -> int:
        from .program import pipeline_queue

        pipeline = ctx.model_copy(update={"execution": exc})
        self._job_queue = pipeline_queue(pipeline, BroodmonStore(), self.jobs, snapshot=ctx)
        return self._run_headless(self._setup_output_dir(self._job_queue))

    def _run_tui(self, ctx, exc: ExecutionConfig) -> None:
        """Start an in-process daemon (jobs become tmux sessions, finished ones
        kept attachable) in a background thread, and run the board in the
        foreground. The board jumps into jobs as splits of the user's tmux."""
        import concurrent.futures
        import threading

        from .board import run_board
        from .daemon import DaemonServer

        name = f"run-{os.getpid()}"
        spec = ctx.model_copy(update={"execution": exc})
        # the run's state dies with the run: no db left behind
        server = DaemonServer(
            spec=spec, name=name, store_path=":memory:", socket_dir=ctx.socket_dir
        )
        if exc.artifact_dir:
            server.queue.setup_artifact_dir(exc.artifact_dir, pipeline=ctx)

        thread = threading.Thread(target=lambda: asyncio.run(server.start()), daemon=True)
        thread.start()
        _wait_for_socket(server._sock_path)
        # add jobs only once the daemon's engine exists, so dep edges land on it
        server.queue.add_jobs([*self.jobs, *ctx.jobs])
        if self.output_dir:
            self._setup_output_dir(server.queue)

        title = f"{len(server.queue.jobs)} jobs"
        autoexit = None if self.no_exit else float(self.exit_after)
        try:
            run_board(name, socket_dir=ctx.socket_dir, title=title, autoexit=autoexit)
        finally:
            if server._loop and not server._shutdown_event.is_set():
                fut = asyncio.run_coroutine_threadsafe(server.shutdown(), server._loop)
                try:
                    fut.result(timeout=6)
                except (TimeoutError, RuntimeError, asyncio.CancelledError):
                    pass
                except concurrent.futures.CancelledError:
                    pass  # serve loop exits on the shutdown event and cancels the tail
            thread.join(timeout=2)


_BROODMON_SECTIONS = [
    HelpSection(
        title="Jobs",
        body=(
            "broodmon [run] JOBS                   Run jobs in TUI (default)\n"
            "broodmon submit CMD [--chain] [--host H]  Submit to daemon\n"
            "broodmon ls [--group G] [--tag T]     List jobs\n"
            "broodmon status JOB                   Job details\n"
            "broodmon output [-f] JOB              Read/stream output\n"
            "broodmon kill JOB [--group G]         Kill job or group\n"
            "broodmon attach JOB [-r]              Interactive PTY attach\n"
            "broodmon handle JOB [-c]              Print tmux session id / attach command\n"
            "broodmon pause [JOB] [--group G]      Pause job/group/queue\n"
            "broodmon resume [JOB] [--group G]     Resume job/group/queue\n"
            "broodmon restart JOB                  Clone and resubmit a finished job\n"
            "broodmon pool +N|-N|N                 Adjust queue parallelism\n"
            "broodmon summary GROUP                Group stats"
        ),
    ),
    HelpSection(
        title="Communication",
        body=(
            "broodmon interact JOB [--input T] [--wait-pattern P]  Send input, optionally wait\n"
            "broodmon post JOB|--group G|--channel C BODY  Post a message\n"
            "broodmon inbox JOB|--channel C [--unread]  Read messages\n"
            "broodmon meta JOB|--self [key=val ...]  Get/set metadata"
        ),
    ),
    HelpSection(
        title="Watchers",
        body=(
            "broodmon watcher ls                   List active watchers\n"
            "broodmon watcher add +spec.yaml       Add from config\n"
            "broodmon watcher show ID              Show details\n"
            "broodmon watcher rm ID                Remove\n"
            "broodmon watcher reconcile ID         Force reconcile"
        ),
    ),
    HelpSection(
        title="Pipeline",
        body=(
            "broodmon compose +fragment.yaml       Compose into running DAG\n"
            "broodmon schedule ls|cancel           Manage scheduled jobs"
        ),
    ),
    HelpSection(
        title="Daemon",
        body=(
            "broodmon daemon [--bg]                Start background daemon\n"
            "broodmon dashboard                    Open the board for a running daemon\n"
            "broodmon shutdown                     Stop daemon\n"
            "broodmon config print +file.yaml      Print resolved config\n"
            "broodmon config validate +file.yaml   Validate config\n"
            "broodmon mcp                          Start MCP server"
        ),
    ),
    HelpSection(
        title="Examples",
        body=(
            'broodmon "echo hello" "sleep 5" "ls -la"\n'
            'broodmon +pipeline.yaml\n'
            'broodmon --headless -j 4 "make test" "make lint"\n'
            'broodmon +sweep.yaml ++seeds="[1,2,3]" -j 8'
        ),
    ),
]

_BROODMON_EPILOG = "Run 'broodmon SUBCOMMAND --help' for subcommand-specific help."


def _parse_kv_list(items: list[str]) -> dict[str, str]:
    return {k: v for item in items if "=" in item for k, v in [item.split("=", 1)]}


# -- client helper --


def _fail(msg: str):
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(1)


def _run_client(ctx, action):
    """Connect to the daemon, run async `action(client)`, return its result.
    A RuntimeError from the daemon or the action, or a value no model takes, is
    a CLI error: stderr, exit 1."""
    from .client import BroodmonClient

    async def _go():
        async with BroodmonClient(ctx.name, socket_dir=ctx.socket_dir) as c:
            return await action(c)

    try:
        return asyncio.run(_go())
    except (FileNotFoundError, ConnectionRefusedError):
        _fail(
            f"no daemon running (name={ctx.name!r}). "
            f"Start one with: broodmon daemon --name {ctx.name}"
        )
    except (RuntimeError, OSError, ValueError) as e:  # OSError: a socket path too long
        _fail(str(e))


class _DaemonCmd(BaseModel):
    """Base for subcommands that talk to the daemon via _run_client."""

    _ctx: Pipeline = PrivateAttr(default_factory=Pipeline)

    def run(self, ctx):
        self._ctx = ctx
        _run_client(ctx, self.execute)

    async def execute(self, c):
        raise NotImplementedError


async def _group_or_job(c, *, job, group, single, group_fn, verb: str):
    if group:
        count = await group_fn(group)
        print(f"{verb} {count} jobs in group '{group}'")
    elif job:
        await single(job)
        print(f"{verb} {job}")
    else:
        raise RuntimeError("provide job or --group")


# -- subcommands --


@subcommand('daemon')
class DaemonCmd(BaseModel):
    """Start background daemon."""

    bg: Annotated[bool, Arg(help="Fork to background")] = False

    def run(self, ctx):
        from .daemon import DaemonServer
        from .protocol import log_path, pid_path

        def _run():
            server = DaemonServer(
                spec=ctx, name=ctx.name, store_path=ctx.store_path, socket_dir=ctx.socket_dir
            )
            asyncio.run(server.start())

        if not self.bg:
            return _run()
        log = log_path(ctx.name, base_dir=ctx.socket_dir)
        pid = os.fork()
        if pid == 0:
            os.setsid()
            # owning no terminal: a held caller pipe would block its reader until we die
            os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
            out = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            os.dup2(out, 1)
            os.dup2(out, 2)
            return _run()
        # the daemon writes its pid file once its socket is bound: ready
        pid_file = Path(pid_path(ctx.name, base_dir=ctx.socket_dir))
        deadline = time.time() + 10
        while not (pid_file.exists() and pid_file.read_text().strip() == str(pid)):
            if os.waitpid(pid, os.WNOHANG)[0] or time.time() > deadline:
                _fail(f"daemon {ctx.name!r} failed to start, see {log}")
            time.sleep(0.05)
        print(f"broodmon daemon started (pid {pid}, log {log})")


@subcommand('submit')
class SubmitCmd(BaseModel):
    """Submit job(s) to daemon."""

    command: Annotated[list[str], Arg(positional=True, raw=True, help="Commands to submit")]
    cwd: Annotated[str | None, Arg(help="Working directory")] = None
    at: Annotated[str | None, Arg(help="Fixed datetime (ISO format)")] = None
    delay: Annotated[str | None, Arg(help='Delay: duration or "uniform(min,max)"')] = None
    cron: Annotated[str | None, Arg(help="Cron expression")] = None
    jitter: Annotated[str | None, Arg(help="Jitter: duration or random spec")] = None
    job: Annotated[str | None, Arg(help="Human-readable job label")] = None
    repeat: Annotated[int | None, Arg(help="Number of repeats (with --cron)")] = None
    retry: Annotated[int, Arg(help="Retry count on failure")] = 0
    retry_delay: Annotated[str, Arg(help="Delay before each retry")] = "0"
    after: Annotated[list[str], Arg(help="Dependency: name[:cancel|run|block]")] = []
    when: Annotated[str | None, Arg(help="Wait pattern for last --after dep")] = None
    extract: Annotated[list[str], Arg(help="Extract var from last dep: name=pattern")] = []
    chain: Annotated[bool, Arg(help="Auto-chain sequential jobs")] = False
    host: Annotated[str | None, Arg(help="Remote host (user@host:port)")] = None
    filter: Annotated[str | None, Arg(help="Filter name to store on job")] = None
    group: Annotated[str | None, Arg(help="Job group label")] = None
    tag: Annotated[list[str], Arg(help="Tag as key=value")] = []
    stdin_from: Annotated[str | None, Arg(help="Pipe stdin from another job (name or UUID)")] = None
    replace: Annotated[bool, Arg(help="Cancel a live job of the same name")] = False
    layer: Annotated[str | None, Arg(help="Layer it belongs to (undo it with `pop`)")] = None

    def run(self, ctx):
        _run_client(ctx, self._submit)

    def _schedule(self) -> dict | None:
        """As typed: the daemon's Schedule reads durations and random specs."""
        if not (self.at or self.delay or self.cron):
            if self.jitter or self.repeat is not None:
                raise RuntimeError("--jitter/--repeat need --at, --delay or --cron")
            return None
        fields = {
            "at": self.at,
            "delay": self.delay,
            "cron": self.cron,
            "jitter": self.jitter,
            "repeat": self.repeat,
        }
        return {k: v for k, v in fields.items() if v is not None}

    def _deps(self) -> list[dict]:
        if (self.when or self.extract) and not self.after:
            raise RuntimeError("--when/--extract qualify the last --after dependency")
        deps = [Dependency.model_validate(s).model_dump(exclude_none=True) for s in self.after]
        if self.when:
            deps[-1]["when"] = {"type": "output", "pattern": self.when}
        if self.extract:
            deps[-1]["extract"] = {
                name: {"pattern": pat} for name, pat in (e.split("=", 1) for e in self.extract)
            }
        return deps

    async def _submit(self, c):
        spec = {
            "schedule": self._schedule(),
            "name": self.job,
            "cwd": self.cwd,
            "host": self.host,
            "filter": self.filter,
            "group": self.group,
            "tags": _parse_kv_list(self.tag) or None,
            "stdin_from": self.stdin_from,
            "retry": {"max": self.retry, "delay": self.retry_delay} if self.retry else None,
        }
        deps, prev_uuid = self._deps(), None
        for cmd_str in self.command:
            chained = [{"job": prev_uuid, "on_fail": "cancel"}] if self.chain and prev_uuid else []
            prev_uuid = await c.submit(
                cmd_str,
                replace=self.replace,
                layer=self.layer,
                depends_on=[*deps, *chained] or None,
                **spec,
            )
            print(prev_uuid)


_META_FILTER_RE = _re.compile(r"^(\w+)(>=|<=|>|<|=)(.+)$")


def _meta_matches(meta: dict[str, str], expr: str) -> bool:
    m = _META_FILTER_RE.match(expr)
    if not m:
        return expr in meta
    key, op, val = m.group(1), m.group(2), m.group(3)
    if key not in meta:
        return False
    mv = meta[key]
    try:
        a, b = float(mv), float(val)
    except ValueError:
        return mv == val if op == "=" else False
    return {">": a > b, "<": a < b, ">=": a >= b, "<=": a <= b, "=": a == b}[op]


def _sort_key(val: str | None) -> tuple[int, float | str]:
    if val is None:
        return (1, 0.0)
    try:
        return (0, float(val))
    except ValueError:
        return (0, val)


def _auto_columns(metas: dict[str, dict[str, str]], n_jobs: int) -> list[str]:
    if n_jobs == 0:
        return []
    counts: dict[str, int] = {}
    for meta in metas.values():
        for k in meta:
            counts[k] = counts.get(k, 0) + 1
    threshold = n_jobs * 0.2
    return sorted(k for k, c in counts.items() if c >= threshold)


@subcommand('ls')
class LsCmd(_DaemonCmd):
    """List all jobs."""

    group: Annotated[str | None, Arg(help="Filter by group")] = None
    tag: Annotated[str | None, Arg(help="Filter by tag (key or key=value)")] = None
    meta_filter: Annotated[
        str | None,
        Arg(
            long="meta",
            help="Filter by metadata: key, key=val, key>val, key<val, key>=val, key<=val",
        ),
    ] = None
    sort: Annotated[str | None, Arg(help="Sort by metadata key")] = None
    quiet: Annotated[
        bool, Arg(short='q', help="Machine-readable: uuid<TAB>status<TAB>label per line")
    ] = False

    async def execute(self, c):
        from .projections import format_job_line
        from .selectors import Selector

        # equality runs server-side, so quiet listings can skip per-job metadata reads
        selector = None
        meta_filter = self.meta_filter
        if meta_filter and (m := _META_FILTER_RE.match(meta_filter)) and m.group(2) == "=":
            selector = Selector(meta={m.group(1): m.group(3)})
            meta_filter = None
        jobs = await c.list_jobs(group=self.group, tag=self.tag, selector=selector)
        metas: dict[str, dict[str, str]] = {}
        if meta_filter or self.sort or not self.quiet:
            uuids = [j.uuid for j in jobs]
            metas = dict(zip(uuids, await asyncio.gather(*(c.meta_get(uid) for uid in uuids))))
        if meta_filter:
            jobs = [j for j in jobs if _meta_matches(metas[j.uuid], meta_filter)]
        if sort := self.sort:
            jobs.sort(key=lambda j: _sort_key(metas[j.uuid].get(sort)))

        if self.quiet:
            for j in jobs:
                print(f"{j.uuid}\t{j.status.value}\t{j}")
            return
        filtered_metas = {j.uuid: metas[j.uuid] for j in jobs}
        meta_cols = _auto_columns(filtered_metas, len(jobs))
        for j in jobs:
            line = format_job_line(j)
            if meta_cols:
                extras = "  ".join(
                    f"{k}={metas[j.uuid][k]}" for k in meta_cols if k in metas[j.uuid]
                )
                if extras:
                    line = f"{line}  {extras}"
            print(line)


@subcommand('status')
class StatusCmd(_DaemonCmd):
    """Get job details."""

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]

    async def execute(self, c):
        s = await c.get_status(self.job)
        print(s.model_dump_json(indent=2))
        meta = await c.meta_get(s.uuid)
        if meta:
            print("Meta:")
            for k, v in meta.items():
                print(f"  {k}={v}")


@subcommand('output')
class OutputCmd(_DaemonCmd):
    """Read job output."""

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]
    follow: Annotated[bool, Arg(short='f', help="Follow output")] = False
    raw: Annotated[bool, Arg(help="Skip filter processing")] = False
    filter: Annotated[
        Filter | None, Arg(help="Filter: builtin name or loaded via +file.yaml")
    ] = None

    _OUTPUT_CHUNK = 256 * 1024

    async def _drain(self, c, offset: int) -> tuple[bytes, int]:
        """Everything stored from `offset` on, one page at a time."""
        parts: list[bytes] = []
        while True:
            data, offset = await c.get_output(
                self.job, from_offset=offset, max_bytes=self._OUTPUT_CHUNK
            )
            if not data:
                return b"".join(parts), offset
            parts.append(data)

    async def execute(self, c):
        pipeline = None if self.raw else resolve_filter(self.filter)
        seen, offset = b"", 0
        while True:
            data, offset = await self._drain(c, offset)
            if data and pipeline:
                if seen:  # follow mode repaints the whole filtered view
                    sys.stdout.write("\033[2J\033[H")
                seen += data
                sys.stdout.write(pipeline(seen.decode("utf-8", errors="replace")))
                sys.stdout.flush()
            elif data:
                sys.stdout.buffer.write(data)
                sys.stdout.buffer.flush()
            if not self.follow:
                return
            if not data and (await c.get_status(self.job)).status in DONE_STATUSES:
                return
            await asyncio.sleep(0.1)


@subcommand('kill')
class KillCmd(_DaemonCmd):
    """Kill a running job or all jobs in a group."""

    job: Annotated[str | None, Arg(positional=True, help="Job UUID or name")] = None
    group: Annotated[str | None, Arg(help="Kill all jobs in group")] = None

    async def execute(self, c):
        await _group_or_job(
            c, job=self.job, group=self.group, single=c.kill, group_fn=c.kill_group, verb="killed"
        )


@subcommand('interact')
class InteractCmd(_DaemonCmd):
    """Send input to a job and optionally wait for a condition.

    Without any wait condition, sends fire-and-forget.

    Wait conditions (several: whichever holds first):
      --wait-meta KEY[=VAL]  wait for metadata to match
      --wait-post TYPE       wait for mailbox message type
      --wait-pattern PAT     wait for pattern in output stream
      --wait-screen PAT      wait for pattern on rendered tmux screen
      --wait-quiet SECS      wait for N seconds of silence

    Any other condition (e.g. !AllOfCondition) goes in a layered file, under
    `command:`: `broodmon interact JOB +until.yaml` with `command: {until: ...}`.
    """

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]
    input: Annotated[
        str | None, Arg(raw=True, help="Text to send (use +prompt.yaml for complex input)")
    ] = None
    keypress: Annotated[str | None, Arg(short='k', help="Named key (e.g. ctrl+c, enter)")] = None
    wait_meta: Annotated[str | None, Arg(help="Wait for meta key[=value]")] = None
    wait_post: Annotated[str | None, Arg(help="Wait for mailbox msg_type")] = None
    wait_pattern: Annotated[str | None, Arg(help="Wait for pattern in output")] = None
    wait_screen: Annotated[str | None, Arg(help="Wait for pattern on rendered screen")] = None
    wait_quiet: Annotated[float | None, Arg(help="Wait for N seconds of silence")] = None
    not_while: Annotated[
        object | None, Arg(help="Activity filter for --wait-quiet (set via +config.yaml)")
    ] = None
    until: Annotated[
        object | None, Arg(help="Any EdgeCondition (a +file.yaml with command: {until: ...})")
    ] = None
    timeout: Annotated[float, Arg(short='t', help="Timeout in seconds")] = 120
    enter: Annotated[bool, Arg(help="Append enter keypress after input")] = True
    confirm_paste: Annotated[
        bool, Arg(help="Extra enter after multiline input (for TUI paste confirmation)")
    ] = True
    confirm_delay: Annotated[float, Arg(help="Seconds to wait before paste confirmation Enter")] = (
        1.0
    )
    filter: Annotated[
        Filter | None, Arg(help="Filter: builtin name or loaded via +file.yaml")
    ] = None
    raw: Annotated[bool, Arg(help="Output raw bytes")] = False

    def _resolve_until(self):
        """The condition the --wait-* flags and a layer's `until` spell: several
        wait for whichever holds first."""
        from .conditions import (
            AnyOfCondition,
            MetaCondition,
            OutputCondition,
            PostCondition,
            QuietCondition,
            ScreenCondition,
        )

        waits = [] if self.until is None else [self.until]
        if self.wait_meta is not None:
            key, sep, value = self.wait_meta.partition("=")
            waits.append(MetaCondition(key=key, value=value if sep else None))
        if self.wait_post is not None:
            waits.append(PostCondition(msg_type=self.wait_post))
        if self.wait_pattern is not None:
            waits.append(OutputCondition(pattern=self.wait_pattern))
        if self.wait_screen is not None:
            waits.append(ScreenCondition(match=self.wait_screen))
        if self.wait_quiet is not None:
            waits.append(QuietCondition(seconds=self.wait_quiet, not_while=self.not_while))
        if len(waits) > 1:
            return AnyOfCondition(conditions=waits)
        return waits[0] if waits else None

    async def execute(self, c):
        data, _, _ = await c.interact(
            job=self.job,
            until=self._resolve_until(),
            input=self.input,
            keypress=self.keypress,
            timeout=self.timeout,
            enter=self.enter,
            confirm_paste=self.confirm_paste,
            confirm_delay=self.confirm_delay,
        )
        if self.raw:
            sys.stdout.buffer.write(data)
        elif data:
            text = data.decode("utf-8", errors="replace")
            pipeline = resolve_filter(self.filter)
            sys.stdout.write(pipeline(text) if pipeline else text)
        sys.stdout.flush()


@subcommand('post')
class PostCmd(_DaemonCmd):
    """Post a message to a job's mailbox, a group, or a channel.

    `post JOB BODY`, `post --group G BODY`, `post --channel C BODY`; with no
    BODY, the body is read from stdin."""

    job: Annotated[str | None, Arg(positional=True, help="Job name or UUID")] = None
    body: Annotated[str | None, Arg(positional=True, help="Message body (or pipe via stdin)")] = (
        None
    )
    sender: Annotated[str | None, Arg(long="from", help="Sender identity")] = None
    type: Annotated[str, Arg(help="Message type hint")] = ""
    meta: Annotated[list[str], Arg(help="Metadata key=value (repeatable)")] = []
    priority: Annotated[int, Arg(help="Priority (higher = more urgent)")] = 0
    group: Annotated[str | None, Arg(help="Broadcast to all running jobs in group")] = None
    channel: Annotated[str | None, Arg(help="Post to a channel instead of a job mailbox")] = None

    async def execute(self, c):
        # with --group/--channel there is no job: the lone positional is the body
        job, body = (
            (None, self.body or self.job)
            if self.group or self.channel
            else (
                self.job,
                self.body,
            )
        )
        if body is None:
            body = "" if sys.stdin.isatty() else sys.stdin.read()
        kwargs: dict[str, object] = {
            "msg_type": self.type,
            "priority": self.priority,
            "meta": _parse_kv_list(self.meta),
            "from_name": self.sender or "cli",
        }
        if self.channel:
            print(f"seq={await c.channel_post(self.channel, body, **kwargs)}")
            return
        if self.group:
            print(f"posted to {len(await c.post_group(self.group, body, **kwargs))} jobs")
        elif job:
            print(await c.post(job, body, **kwargs))
        else:
            raise RuntimeError("provide job, --group or --channel")


@subcommand('inbox')
class InboxCmd(_DaemonCmd):
    """Read messages from a job's mailbox or a channel."""

    job: Annotated[str | None, Arg(positional=True, help="Job name or UUID")] = None
    channel: Annotated[str | None, Arg(help="Read from a channel instead of a job mailbox")] = None
    unread: Annotated[bool, Arg(help="Only undelivered messages (mailbox only)")] = False
    mark_read: Annotated[bool, Arg(help="Mark returned messages as delivered (mailbox only)")] = (
        False
    )
    type: Annotated[str | None, Arg(help="Filter by msg_type")] = None
    since: Annotated[
        str | None, Arg(help="After this seq (channel) or time/ISO date (mailbox)")
    ] = None
    json_output: Annotated[bool, Arg(long="json", help="Machine-readable output")] = False
    follow: Annotated[bool, Arg(short="f", help="Stream new channel messages (channel only)")] = (
        False
    )
    limit: Annotated[int, Arg(help="Max messages")] = 100

    async def execute(self, c):
        if self.channel:
            await self._channel(c)
        elif self.job:
            await self._mailbox(c)
        else:
            raise RuntimeError("provide job or --channel")

    async def _channel(self, c):
        since_seq = int(self.since or 0)
        while True:
            msgs = await c.channel_inbox(
                self.channel, since_seq=since_seq, msg_type=self.type, limit=self.limit
            )
            for m in msgs:
                type_str = f" [{m.msg_type}]" if m.msg_type else ""
                print(
                    m.model_dump_json()
                    if self.json_output
                    else f"#{m.seq}  from={m.sender}{type_str}  {m.body[:120]}"
                )
                since_seq = max(since_seq, m.seq)
            if not self.follow:
                if since_seq == int(self.since or 0):
                    print("no messages")
                return
            await asyncio.sleep(1)

    async def _mailbox(self, c):
        since = None
        if self.since:
            try:
                since = float(self.since)
            except ValueError:
                since = datetime.fromisoformat(self.since).timestamp()
        msgs = await c.inbox(
            self.job,
            unread_only=self.unread,
            mark_read=self.mark_read,
            msg_type=self.type,
            since=since,
            limit=self.limit,
        )
        if not msgs:
            print("no messages")
            return
        if self.json_output:
            import json

            print(json.dumps([m.model_dump() for m in msgs], indent=2))
            return
        for m in msgs:
            flag = "" if m.delivered else " [new]"
            type_str = f" [{m.msg_type}]" if m.msg_type else ""
            print(f"#{m.id}  from={m.from_name}{type_str}{flag}  {m.body[:120]}")


@subcommand('meta')
class MetaCmd(_DaemonCmd):
    """Get or set mutable job metadata: `meta JOB [key=val ...]`, `meta --self key=val`."""

    args: Annotated[list[str], Arg(positional=True, help="JOB then key=value pairs to set")] = []
    self_job: Annotated[bool, Arg(long="self", help="The job this runs in")] = False
    delete: Annotated[str | None, Arg(help="Remove a metadata key")] = None

    async def execute(self, c):
        args = list(self.args)
        job = self_ref() if self.self_job else args.pop(0) if args else None
        if not job:
            raise RuntimeError("provide job or --self")
        if self.delete:
            await c.meta_delete(job, self.delete)
            print(f"deleted {self.delete}")
        elif values := _parse_kv_list(args):
            await c.meta_set(job, values)
            for k, v in values.items():
                print(f"{k}={v}")
        else:
            meta = await c.meta_get(job)
            print("\n".join(f"{k}={v}" for k, v in meta.items()) or "no metadata")


@subcommand("approve")
class ApproveCmd(_DaemonCmd):
    """Apply a write held for review (its `#seq` in `history`), admitted afresh."""

    seq: Annotated[int, Arg(positional=True, help="Ledger seq of the held write")]

    async def execute(self, c):
        await c.approve(self.seq)
        print(f"approved #{self.seq}")


@subcommand("deny")
class DenyCmd(_DaemonCmd):
    """Drop a write held for review."""

    seq: Annotated[int, Arg(positional=True, help="Ledger seq of the held write")]

    async def execute(self, c):
        await c.deny(self.seq)
        print(f"denied #{self.seq}")


@subcommand("pop")
class PopCmd(_DaemonCmd):
    """Undo a layer: cancel its live jobs and retract its edges (finished jobs stay)."""

    layer: Annotated[str, Arg(positional=True, help="Layer label")]

    async def execute(self, c):
        jobs = await c.pop(self.layer)
        print(f"popped {self.layer}: cancelled {len(jobs)} jobs")


@subcommand("history")
class HistoryCmd(_DaemonCmd):
    """The ledger: the last writes, oldest first (`+` created, `~` touched)."""

    job: Annotated[str | None, Arg(positional=True, help="Only writes about this job")] = None
    layer: Annotated[str | None, Arg(help="Only writes in this layer")] = None
    n: Annotated[int, Arg(short="n", help="How many")] = 50
    json_output: Annotated[bool, Arg(long="json", help="One JSON object per line")] = False

    async def execute(self, c):
        _print_operations(await c.history(self.job, self.layer, self.n), self.json_output)


@subcommand("explain")
class ExplainCmd(_DaemonCmd):
    """Why a job exists: the chain of writes that made it, oldest first."""

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]
    json_output: Annotated[bool, Arg(long="json", help="One JSON object per line")] = False

    async def execute(self, c):
        _print_operations(await c.explain(self.job), self.json_output)


def _print_operations(ops, json_output: bool):
    from .projections import format_operation

    for op in ops:
        print(op.model_dump_json() if json_output else format_operation(op))


def _tmux_attach(ctx, job: str, readonly: bool = False):
    """Resolve a job to its tmux session and attach (or print output if finished)."""
    from .processpty import TMUX_SOCKET

    async def _session(c):
        resp = await c.attach(job)
        if resp.session:
            return resp.session
        data, _ = await c.get_output(resp.uuid)
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
        return None

    session = _run_client(ctx, _session)
    if session:
        args = ["tmux", "-L", TMUX_SOCKET, "attach-session"]
        if readonly:
            args.append("-r")
        args += ["-t", session]
        # broodmon sessions live on their own server, so a nested attach from
        # inside the user's tmux is always cross-server -- clear $TMUX so tmux
        # doesn't refuse to nest.
        os.environ.pop("TMUX", None)
        os.environ.pop("TMUX_PANE", None)
        os.execvp("tmux", args)


@subcommand('attach')
class AttachCmd(BaseModel):
    """Interactive PTY attach (native tmux). Use --readonly for watch-only mode."""

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]
    readonly: Annotated[bool, Arg(short='r', help="Read-only (watch mode)")] = False

    def run(self, ctx):
        _tmux_attach(ctx, self.job, readonly=self.readonly)


@subcommand('dashboard')
class DashboardCmd(BaseModel):
    """Open the board for a running daemon."""

    def run(self, ctx):
        from .board import run_board

        run_board(ctx.name, socket_dir=ctx.socket_dir, title=ctx.name)


@subcommand('shutdown')
class ShutdownCmd(_DaemonCmd):
    """Stop the daemon."""

    async def execute(self, c):
        await c.shutdown()
        print("daemon shutting down")


@subcommand('pause')
class PauseCmd(_DaemonCmd):
    """Pause a job, group, or the queue."""

    job: Annotated[str | None, Arg(positional=True, help="Job UUID or name")] = None
    group: Annotated[str | None, Arg(help="Pause all jobs in group")] = None

    async def execute(self, c):
        if self.group:
            count = await c.pause_group(self.group)
            print(f"paused {count} jobs in group '{self.group}'")
        else:
            await c.pause(self.job)


@subcommand('resume')
class ResumeCmd(_DaemonCmd):
    """Resume a paused job, group, or queue."""

    job: Annotated[str | None, Arg(positional=True, help="Job UUID or name")] = None
    group: Annotated[str | None, Arg(help="Resume all jobs in group")] = None

    async def execute(self, c):
        if self.group:
            count = await c.resume_group(self.group)
            print(f"resumed {count} jobs in group '{self.group}'")
        else:
            await c.resume(self.job)


@subcommand('pool')
class PoolCmd(_DaemonCmd):
    """Set or adjust queue parallelism. Accepts N, +N, or -N."""

    amount: Annotated[str, Arg(positional=True, help="Absolute (8) or relative (+1, -1)")]

    async def execute(self, c):
        n = self.amount.strip()
        if n[:1] in "+-":
            state = await c.get_queue_state()
            new = max(1, state["n_parallel"] + int(n))
        else:
            new = max(1, int(n))
        await c.set_pool_size(new)
        print(f"pool: {new}")


@subcommand('restart')
class RestartCmd(_DaemonCmd):
    """Clone a finished job and resubmit it."""

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]

    async def execute(self, c):
        new_uuid = await c.clone_and_resubmit(self.job)
        print(f"restarted {self.job} -> {new_uuid}")


@subcommand('handle')
class HandleCmd(_DaemonCmd):
    """Print a job's tmux session handle (or -c: the full attach command).

    The job runs as a detached session on the broodmon tmux server, so this
    handle is a durable identifier: attach a client from anywhere, close it,
    and the job keeps running."""

    job: Annotated[str, Arg(positional=True, help="Job UUID or name")]
    command: Annotated[bool, Arg(short='c', help="Print the full attach command")] = False

    async def execute(self, c):
        from .processpty import TMUX_SOCKET

        session = (await c.attach(self.job)).session
        if not session:
            raise RuntimeError(f"{self.job} has no live tmux session")
        if self.command:
            print(f"tmux -L {TMUX_SOCKET} attach -t {session}")
        else:
            print(session)


@subcommand('summary')
class SummaryCmd(_DaemonCmd):
    """Show aggregate stats for a job group."""

    group: Annotated[str, Arg(positional=True, help="Group name")]

    async def execute(self, c):
        from .projections import format_group_summary

        data = await c.group_summary(self.group)
        print("\n".join(format_group_summary(data)))


# -- schedule nested subcommands --


@subcommand('ls')
class ScheduleLsCmd(_DaemonCmd):
    """List scheduled jobs."""

    async def execute(self, c):
        for sj in await c.schedule_list():
            print(f"{sj.id[:8]}  runs={sj.runs_completed}  active={sj.active}  {sj}")


@subcommand('cancel')
class ScheduleCancelCmd(_DaemonCmd):
    """Cancel a scheduled job."""

    schedule_id: Annotated[str, Arg(positional=True, help="Schedule ID")]

    async def execute(self, c):
        await c.schedule_cancel(self.schedule_id)
        print(f"cancelled {self.schedule_id}")


@subcommand('schedule')
class ScheduleCmd(BaseModel):
    """Manage scheduled jobs."""

    sub: Subcommand(ScheduleLsCmd, ScheduleCancelCmd)  # type: ignore[valid-type]

    def run(self, ctx):
        self.sub.run(ctx)


@subcommand('print')
class ConfigPrintCmd(BaseModel):
    """Print the composed pipeline: `broodmon config print +file.yaml`."""

    select: Annotated[str | None, Arg(short='s', help="Subtree keypath (a.b.c)")] = None
    json_output: Annotated[bool, Arg(long="json", help="Output as JSON")] = False

    def run(self, ctx):
        import json

        from dracon import dump

        data = ctx.model_dump(
            mode="json", include=set(Pipeline.model_fields), exclude_defaults=True
        )
        for key in self.select.split(".") if self.select else []:
            data = data[int(key) if isinstance(data, list) else key]
        print(json.dumps(data, indent=2) if self.json_output else dump(data))


@subcommand('validate')
class ConfigValidateCmd(BaseModel):
    """Validate a config: `broodmon config validate +file.yaml`. Composition and
    model validation already ran to get here; errors exit non-zero before."""

    def run(self, ctx):
        print(f"Valid: {len(ctx.jobs)} jobs, {len(ctx.edges)} edges.")


@subcommand('config')
class ConfigCmd(BaseModel):
    """Inspect and validate broodmon configurations."""

    sub: Subcommand(ConfigPrintCmd, ConfigValidateCmd)  # type: ignore[valid-type]

    def run(self, ctx=None):
        self.sub.run(ctx)


@subcommand('compose')
class ComposeCmd(_DaemonCmd):
    """Compose a YAML fragment into the running DAG.

    Usage: ``broodmon compose +fragment.yaml``. The ``+file.yaml`` token is
    layered onto the parent Pipeline by the top-level CLI; this command
    forwards the parent's jobs, edges, channels and pools to the running daemon
    and prints the new jobs' uuids; what it created, kept or did not apply goes
    to stderr (the client's warnings).
    """

    replace: Annotated[bool, Arg(help="Cancel live jobs of the same names")] = False
    layer: Annotated[str | None, Arg(help="Layer it belongs to (undo it with `pop`)")] = None

    async def execute(self, c):
        from .pipeline import declared_settings

        ctx = self._ctx
        if not (ctx.jobs or ctx.edges or ctx.channels or declared_settings(ctx.execution)):
            raise RuntimeError("provide a +file.yaml fragment with jobs, edges, channels or pools")
        pipeline = Pipeline.model_construct(**{k: getattr(ctx, k) for k in Pipeline.model_fields})
        for u in await c.compose(pipeline, replace=self.replace, layer=self.layer):
            print(u)


@subcommand('mcp')
class McpCmd(BaseModel):
    """Start MCP server."""

    def run(self, ctx):
        from .mcp import start_mcp_server

        start_mcp_server(name=ctx.name, socket_dir=ctx.socket_dir)


@subcommand('ls')
class WatcherLsCmd(_DaemonCmd):
    """List active watchers."""

    async def execute(self, c):
        watchers = await c.watcher_list()
        if not watchers:
            print("no active watchers")
            return
        table = Table(title="Watchers", show_header=True)
        table.add_column("ID", max_width=12)
        table.add_column("Name")
        table.add_column("Policy")
        table.add_column("Watches")
        table.add_column("Fired")
        table.add_column("Last Reconciled")
        for w in watchers:
            table.add_row(
                w.id[:12],
                w.name or "-",
                w.policy_mode,
                ", ".join(w.watch_types),
                "yes" if w.fired else "no",
                f"{format_duration(time.time() - w.last_reconciled_at)} ago"
                if w.last_reconciled_at
                else "-",
            )
        Console().print(table)


@subcommand('add')
class WatcherAddCmd(_DaemonCmd):
    """Add a watcher from a +config.yaml spec.

    Usage: ``broodmon watcher add +spec.yaml``. The ``+file.yaml`` token is
    layered onto the parent Pipeline by the top-level CLI, so the spec lands
    on ``ctx.edges`` — which is what we forward.
    """

    async def execute(self, c):
        if not self._ctx.edges:
            raise RuntimeError("provide a +file.yaml spec describing one or more edges")
        for edge in self._ctx.edges:
            print(await c.watcher_add(edge))


@subcommand('show')
class WatcherShowCmd(_DaemonCmd):
    """Show watcher details."""

    watcher_id: Annotated[str, Arg(positional=True, help="Watcher ID")]

    async def execute(self, c):
        import json as _json

        detail = await c.watcher_show(self.watcher_id)
        Console().print_json(_json.dumps(detail.model_dump(), default=str))


@subcommand('rm')
class WatcherRemoveCmd(_DaemonCmd):
    """Remove a watcher."""

    watcher_id: Annotated[str, Arg(positional=True, help="Watcher ID")]

    async def execute(self, c):
        await c.watcher_remove(self.watcher_id)
        print(f"removed {self.watcher_id}")


@subcommand('reconcile')
class WatcherReconcileCmd(_DaemonCmd):
    """Force reconcile a watcher."""

    watcher_id: Annotated[str, Arg(positional=True, help="Watcher ID")]

    async def execute(self, c):
        await c.watcher_reconcile(self.watcher_id)
        print(f"reconciled {self.watcher_id}")


@subcommand('watcher')
class WatcherCmd(BaseModel):
    """Manage watchers (output triggers and declarative controllers)."""

    sub: Subcommand(  # type: ignore[valid-type]
        WatcherLsCmd,
        WatcherAddCmd,
        WatcherShowCmd,
        WatcherRemoveCmd,
        WatcherReconcileCmd,
    )

    def run(self, ctx):
        self.sub.run(ctx)


# -- root program --


@dracon_program(
    name="broodmon",
    description="Spawn and monitor parallel jobs",
    context_types=[Job, Schedule, SSHHost, Pipeline, ExecutionConfig],
    context=BROODMON_CONTEXT,
    config_files=[
        ConfigFile(f'{STATE_DIR}/config.yaml'),
        ConfigFile('.broodmon.yaml', search_parents=True),
    ],
    sections=_BROODMON_SECTIONS,
    epilog=_BROODMON_EPILOG,
)
class BroodmonCLI(Pipeline):
    jobs: Annotated[
        list[Job | ExecutionAttempt | str], Arg(positional=True, help="Jobs to run")
    ] = []
    name: Annotated[str, Arg(help="Daemon name")] = "default"
    store_path: Annotated[
        str | None, Arg(help=f"SQLite store path (default {STATE_DIR}/<name>.db)")
    ] = None
    socket_dir: Annotated[str, Arg(help="Directory for socket/pid files (inside a job: its own daemon's)")] = SOCKET_DIR
    command: Subcommand(  # type: ignore[valid-type]
        RunCmd,
        DaemonCmd,
        SubmitCmd,
        LsCmd,
        StatusCmd,
        OutputCmd,
        KillCmd,
        InteractCmd,
        AttachCmd,
        DashboardCmd,
        ShutdownCmd,
        PauseCmd,
        ResumeCmd,
        PoolCmd,
        RestartCmd,
        HandleCmd,
        SummaryCmd,
        ScheduleCmd,
        ConfigCmd,
        ComposeCmd,
        McpCmd,
        PostCmd,
        InboxCmd,
        MetaCmd,
        HistoryCmd,
        ExplainCmd,
        PopCmd,
        ApproveCmd,
        DenyCmd,
        WatcherCmd,
    )


_SUBCMD_NAMES = {
    cls.model_fields['action'].default
    for cls in _get_args(BroodmonCLI.model_fields['command'].annotation)
    if hasattr(cls, 'model_fields') and 'action' in cls.model_fields
}

# subcommands whose positional arg is a job name
_JOB_SUBCMDS = {
    "output",
    "kill",
    "attach",
    "interact",
    "post",
    "meta",
    "compose",
    "restart",
    "handle",
    "history",
    "explain",
}
# subset that should only complete running (non-terminal) jobs
_RUNNING_ONLY = {"kill", "attach", "interact"}


def _list_daemons(prefix: str, socket_dir: str = SOCKET_DIR) -> list[str]:
    """List running daemon names by scanning socket files."""
    import glob as _glob

    names = []
    for sock in _glob.glob(f"{socket_dir}/broodmon-*.sock"):
        name = sock.rsplit("/broodmon-", 1)[-1].removesuffix(".sock")
        if name.startswith(prefix):
            names.append(name)
    return names


def _query_daemon_jobs(prefix: str, *, running_only: bool = False) -> list[str]:
    """Query the default daemon for job names matching prefix."""
    from .client import BroodmonClient
    from .status import TERMINAL_STATUSES

    async def _go():
        try:
            async with BroodmonClient() as c:
                jobs = await c.list_jobs()
                names = []
                for j in jobs:
                    if not j.name or not j.name.startswith(prefix):
                        continue
                    if running_only and j.status in TERMINAL_STATUSES:
                        continue
                    names.append(j.name)
                return names
        except Exception:
            return []

    return asyncio.run(_go())


def __dracon_complete__(prefix: str, tokens: list[str]) -> list[str]:
    """Dynamic shell completions for broodmon."""
    # --name completion: list running daemons
    if len(tokens) >= 2 and tokens[-2] == "--name":
        return _list_daemons(prefix)

    # find the subcommand in the token stream
    subcmd = next((t for t in tokens[1:] if t in _SUBCMD_NAMES), None)

    # --channel completion: no daemon API yet, skip
    if len(tokens) >= 2 and tokens[-2] == "--channel":
        return []

    # job name completion for subcommands that take a positional job
    if subcmd in _JOB_SUBCMDS:
        return _query_daemon_jobs(prefix, running_only=subcmd in _RUNNING_ONLY)

    return []


BroodmonCLI.__dracon_complete__ = staticmethod(__dracon_complete__)  # type: ignore[attr-defined]


_SIGNED = _re.compile(r"^[+-]\d+$")
_HELP = {"--help", "-h", "--_complete"}


def _first_positional(argv: list[str]) -> str | None:
    """The token dracon will read as the subcommand: skip root options and
    their values (unknown options are flags of the implied `run`)."""
    from dracon.commandline import make_program

    root = make_program(BroodmonCLI, name="broodmon")._arg_map
    tokens = iter(argv)
    for tok in tokens:
        if not tok.startswith("-"):
            return tok
        arg = root.get(tok.split("=", 1)[0])
        if arg and arg.is_flag is False and "=" not in tok:
            next(tokens, None)
    return None


def _normalize_argv(argv: list[str]) -> list[str]:
    """`+layer` / `++var` tokens (with a space-separated value) move to root
    scope; `run` is implied when the first positional isn't a subcommand;
    pool's signed amount is bound by name (dracon would read `-1` as a flag
    and `+2` as a config layer)."""
    if not argv:
        return ["run", "--help"]
    argv = [
        f"--amount={tok}" if prev == "pool" and _SIGNED.match(tok) else tok
        for prev, tok in zip(["", *argv], argv)
    ]
    layers, rest = split_layer_args(argv)
    first = _first_positional(rest)
    if first not in _SUBCMD_NAMES and not (first is None and _HELP & set(rest)):
        rest = ["run", *rest]
    return layers + rest


def main():
    """CLI entry point."""
    code = BroodmonCLI.cli(_normalize_argv(sys.argv[1:]))  # type: ignore[attr-defined]
    sys.exit(code if isinstance(code, int) else 0)


if __name__ == "__main__":
    main()
