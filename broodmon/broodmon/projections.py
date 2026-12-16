"""Canonical projections of the runtime model -- SSOT for all read surfaces."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pydantic import BaseModel, Field, TypeAdapter

from .commands import ExecutionAttempt, Job, ShellLaunch, SPEC_FIELDS, shell_launch
from .status import JobStatus
from .executables import ExecutableSpec
from .filters import resolve_filter
from .utils import strip_ansi

_EXE_ADAPTER = TypeAdapter(ExecutableSpec)

if TYPE_CHECKING:
    from .events import OperationEvent
    from .reactor import ActiveWatcher
    from .store import AttemptRecord


class JobSnapshot(Job):
    """Read-only projection of a job's current state."""

    uuid: str
    created_at: float | None = None
    created_by: str | None = None
    launch: ShellLaunch = Field(
        default_factory=lambda data: shell_launch(data["uuid"], data["host"], data["cwd"])
    )
    status: JobStatus = JobStatus.PENDING
    started_at: float | None = None
    finished_at: float | None = None
    elapsed: float = 0.0  # real seconds it could run: its timeout's measure
    exit_code: int | None = None
    pid: int | None = None
    output_size: int = 0
    demand: dict[str, float] = {}
    session: str | None = None  # tmux session name, the job's attach handle

    @classmethod
    def from_attempt(cls, cmd: ExecutionAttempt) -> JobSnapshot:
        return cls(
            **cmd.spec.model_dump(include=SPEC_FIELDS),
            uuid=cmd.uuid or "",
            launch=cmd.launch or shell_launch(cmd.uuid, cmd.host, cmd.cwd),
            created_at=cmd.created_at,
            created_by=cmd.created_by,
            status=cmd.get_status(),
            started_at=cmd.started_at,
            finished_at=cmd.finished_at,
            elapsed=cmd.elapsed,
            exit_code=cmd.exit_code,
            pid=cmd.pid,
            output_size=cmd.output_size,
            demand=cmd._demand,
            session=cmd.process.session_name if cmd.process else None,
        )

    @classmethod
    def from_record(cls, rec: AttemptRecord) -> JobSnapshot:
        from .store import load_spec

        spec = load_spec(rec.spec_dump)
        return cls(
            **{f: getattr(spec, f) for f in SPEC_FIELDS},
            uuid=rec.uuid,
            launch=rec.launch or shell_launch(rec.uuid, spec.host, spec.cwd),
            created_at=rec.created_at,
            created_by=rec.created_by,
            status=JobStatus(rec.status),
            started_at=rec.started_at,
            finished_at=rec.finished_at,
            elapsed=rec.elapsed,
            exit_code=rec.exit_code,
            pid=rec.pid,
            output_size=rec.output_size,
        )


class WatcherSummary(BaseModel):
    id: str
    name: str | None = None
    status: str = "active"
    policy_mode: str
    watch_types: list[str] = []
    max_fires: int | None = 1
    debounce: float = 0
    fired: bool = False
    last_reconciled_at: float | None = None
    last_fired_at: float | None = None


class WatcherDetail(WatcherSummary):
    spec: dict = {}
    state: dict[str, object] = {}


class ScheduledJobSummary(BaseModel):
    id: str
    name: str | None = None
    command: str
    args: list[str] = []
    cron: str | None = None
    next_fire_at: float | None = None
    runs_completed: int = 0
    active: bool = True
    created_at: float = 0

    def __str__(self):
        if self.name:
            return self.name
        return f"{self.command} {' '.join(self.args)}".strip()


class MailboxMessage(BaseModel):
    id: int
    job_uuid: str
    from_name: str
    body: str
    msg_type: str
    meta: dict[str, str]
    priority: int
    sent_at: float
    delivered: bool


class ChannelMessage(BaseModel):
    id: int
    channel: str
    sender: str
    body: str
    msg_type: str
    ts: float
    seq: int
    meta: dict[str, str] = {}


def summary_from_active_watcher(aw: ActiveWatcher) -> WatcherSummary:
    return WatcherSummary(
        id=aw.id,
        name=aw.spec.name,
        status="disabled" if aw.spec.disabled else "active",
        policy_mode=aw.spec.condition.type,
        watch_types=[aw.spec.condition.type],
        max_fires=aw.spec.max_fires,
        debounce=aw.spec.debounce,
        fired=aw.fired,
        last_reconciled_at=aw.last_reconciled_at or None,
        last_fired_at=aw.last_fired_at or None,
    )


def detail_from_active_watcher(aw: ActiveWatcher) -> WatcherDetail:
    return WatcherDetail(
        **summary_from_active_watcher(aw).model_dump(),
        spec=aw.spec.model_dump(),
        state=aw.state,
    )


def summary_from_time_edge(aw: ActiveWatcher) -> ScheduledJobSummary:
    """A schedule is a time-condition edge; summarize it for the schedule views."""
    from .conditions import CondContext

    cond = aw.spec.condition
    op = aw.spec.operations[0] if aw.spec.operations else None
    spec = getattr(op, "spec", None)
    if isinstance(spec, dict):
        command = spec.get("run") or spec.get("command") or ""
    else:
        command = str(spec) if spec is not None else ""
    state = cond._state(CondContext(queue=None, state=aw.state)) if hasattr(cond, "_state") else {}
    return ScheduledJobSummary(
        id=aw.id,
        name=aw.spec.name,
        command=str(command),
        cron=getattr(cond, "cron", None),
        next_fire_at=state.get("next"),
        runs_completed=int(aw.state.get("_fire_count", 0)),
        active=not aw.spec.disabled,
    )


# -- display helpers (shared by CLI, MCP, TUI) --

STATUS_DISPLAY_ORDER = [
    s.value
    for s in (
        JobStatus.RUNNING,
        JobStatus.PENDING,
        JobStatus.WAITING,
        JobStatus.PAUSED,
        JobStatus.SUCCESS,
        JobStatus.FAILED,
        JobStatus.CANCELLED,
    )
]


def format_group_summary(data: dict) -> list[str]:
    group = data.get("group", "?")
    lines = [f"Group '{group}' -- {data.get('total', 0)} total jobs"]
    for s in STATUS_DISPLAY_ORDER:
        val = data.get(s, 0)
        if val:
            lines.append(f"  {s}: {val}")
    tags = data.get("tags", {})
    if tags:
        lines.append("  tags:")
        for k, vals in tags.items():
            lines.append(f"    {k}: {', '.join(str(v) for v in vals)}")
    return lines


def format_output(
    data: bytes,
    offset: int,
    *,
    filter: str | None = None,
    raw: bool = False,
    max_bytes: int = 32768,
) -> str:
    """Decode, filter, truncate output data. Shared by MCP and CLI surfaces."""
    text = data.decode("utf-8", errors="replace")
    if not raw:
        pipeline = resolve_filter(filter) if filter else None
        text = pipeline(text) if pipeline else strip_ansi(text)
    if len(text) > max_bytes:
        text = text[:max_bytes] + "\n... [truncated]"
    return f"{text}\n---\noffset: {offset}"


def format_job_line(j: JobSnapshot) -> str:
    """Format a single job as a one-line summary."""
    name_str = f" ({j.name})" if j.name else ""
    group_str = f" [{j.group}]" if j.group else ""
    host_str = f" @{j.host}" if j.host else ""
    return f"{j.uuid[:8]}  {j.status.value:<10} {j.command}{name_str}{group_str}{host_str}"


def format_operation(op: OperationEvent) -> str:
    """One ledger entry as one line: who did what, and what it touched."""
    import time

    parts = [
        f"#{op.seq}",
        time.strftime("%H:%M:%S", time.localtime(op.timestamp)),
        op.actor,
        op.source,
        op.type,
        op.status,
        *(f"{mark}{u[:8]}" for mark, ids in (("+", op.created), ("~", op.affected)) for u in ids),
        *(f"+edge:{e[:8]}" for e in op.edges),
        *([f"[{op.layer}]"] if op.layer else []),
    ]
    return " ".join(parts) + (f" -- {op.error}" if op.error else "")


def format_status_counts(jobs: list[JobSnapshot], daemon_name: str = "default") -> str:
    """Format job counts by status."""
    counts: dict[str, int] = {}
    for j in jobs:
        counts[j.status.value] = counts.get(j.status.value, 0) + 1
    parts = [f"Daemon '{daemon_name}' -- {len(jobs)} total jobs"]
    for status in STATUS_DISPLAY_ORDER:
        if status in counts:
            parts.append(f"  {status}: {counts[status]}")
    return "\n".join(parts)
