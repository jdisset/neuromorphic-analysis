from __future__ import annotations

import random
import re
import signal
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import IO, Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from .clock import REAL, Clock
from .conditions import EdgeCondition, OutputCondition, assert_retrospective, parse_duration
from .edges import Edge
from .status import DONE_STATUSES, JobStatus

from .executables import (
    ComposeExec,
    DraconExec,
    PipelineExec,
    ShellExec,
    coerce_executable,
)
from .processpty import Process
from .hosts import ContainerHost, Host, SSHHost
from .model import Model, Runtime
from .selectors import Selector
from .store import BroodmonStore
from .conditions import OutputExtractor
from .filters import Filter


# -- random distribution models --


class Uniform(Model):
    type: Literal["uniform"] = "uniform"
    min: float
    max: float

    def sample(self) -> float:
        return random.uniform(self.min, self.max)


class Normal(Model):
    type: Literal["normal"] = "normal"
    mean: float
    std: float
    clamp_to_max_std: float = 3.0

    def sample(self) -> float:
        lo = self.mean - self.std * self.clamp_to_max_std
        hi = self.mean + self.std * self.clamp_to_max_std
        return max(lo, min(hi, random.gauss(self.mean, self.std)))


RandomSpec = Annotated[Uniform | Normal, Field(discriminator="type")]


def resolve(val: float | Uniform | Normal) -> float:
    return val if isinstance(val, (int, float)) else val.sample()


_RANDOM_RE = re.compile(r"^(uniform|normal)\((.+)\)$")


def parse_random_spec(v: object) -> object:
    """Seconds as written: a number, a duration ("5m"), "uniform(60,600)" or
    "normal(300,60[,clamp])". What is none of them is left for validation to refuse."""
    m = _RANDOM_RE.match(v.strip()) if isinstance(v, str) else None
    if not m:
        return parse_duration(v)
    kind, parts = m.group(1), [float(x.strip()) for x in m.group(2).split(",")]
    if kind == "uniform":
        return Uniform(min=parts[0], max=parts[1])
    if len(parts) >= 3:
        return Normal(mean=parts[0], std=parts[1], clamp_to_max_std=parts[2])
    return Normal(mean=parts[0], std=parts[1])


Seconds = Annotated[float | RandomSpec, BeforeValidator(parse_random_spec)]


# -- schedule model --


class Schedule(Model):
    at: datetime | None = None
    delay: Seconds | None = None
    cron: str | None = None
    jitter: Seconds | None = None
    repeat: int | None = None
    retry_on_fail: int = 0
    retry_delay: Seconds = 60.0
    min_interval: Seconds = 0.0

    @model_validator(mode="after")
    def _require_temporal(self):
        if self.at is None and self.delay is None and self.cron is None:
            raise ValueError("Schedule requires at least one of: at, delay, cron")
        return self

    def to_edge(self, spec: dict | Job, clock: Clock = REAL):
        """A schedule IS a time-condition edge that submits the spec when due: a
        delay counts from now on `clock`, the one its edge fires by."""
        from .conditions import TimeCondition
        from .edges import Edge
        from .operations import SubmitOperation

        if self.cron is not None:
            cond = TimeCondition(
                cron=self.cron, jitter=resolve(self.jitter) if self.jitter else None
            )
            max_fires = self.repeat
        else:
            due = (
                self.at
                if self.at is not None
                else datetime.fromtimestamp(
                    clock.now() + resolve(self.delay)  # type: ignore[arg-type]
                )
            )
            cond = TimeCondition(at=due)
            max_fires = 1
        if self.retry_on_fail > 0:
            retry = {"max": self.retry_on_fail, "delay": resolve(self.retry_delay)}
            spec = {**(spec.model_dump() if isinstance(spec, Job) else spec), "retry": retry}
        name = spec.get("name") if isinstance(spec, dict) else spec.name
        return Edge(
            name=f"schedule:{name}" if name else None,
            condition=cond,
            target=[SubmitOperation(spec=spec)],
            max_fires=max_fires,
        )


_ON_FAIL_VALUES = frozenset({"cancel", "run", "always", "block"})
_GROUP_RE = re.compile(r"(?<!\\)\((?:\?P<|(?!\?))")


def _has_groups(pattern: str) -> bool:
    return bool(_GROUP_RE.search(pattern))


def _retrospective(cond: EdgeCondition | None) -> EdgeCondition | None:
    if cond is not None:
        assert_retrospective(cond)
    return cond


class Dependency(Model):
    job: str  # UUID or name
    on_fail: Literal["cancel", "run", "always", "block"] = "cancel"
    when: Annotated[EdgeCondition | None, AfterValidator(_retrospective)] = None
    extract: dict[str, OutputExtractor] | None = None

    @model_validator(mode="before")
    @classmethod
    def _string_shorthand(cls, data):
        if isinstance(data, str):
            if ":" in data:
                ref, suffix = data.rsplit(":", 1)
                if suffix in _ON_FAIL_VALUES:
                    return {"job": ref, "on_fail": suffix}
            return {"job": data}
        return data


class DataPipe(Model):
    from_job: str
    filter: Filter | None = None
    replay: bool = True
    close_on_finish: bool = True

    @model_validator(mode="before")
    @classmethod
    def _string_shorthand(cls, data):
        if isinstance(data, str):
            return {"from_job": data}
        return data


def _as_list(v: object) -> list[object]:
    return v if isinstance(v, list) else [] if v is None else [v]


def _sugar_map(data: dict[str, object], key: str) -> Mapping[str, object]:
    val = data.pop(key, None) or {}
    if not isinstance(val, Mapping):
        raise ValueError(f"{key}: maps a pattern/status to operations")
    return val


class Worktree(Model):
    """The job's own git worktree of the daemon's repository. With a `branch`, the
    lineage's first attempt makes it and later attempts continue it; what the
    worktree holds when an attempt ends, however it ends, is committed there."""

    branch: Runtime | None = None


class Retry(Model):
    """Retry budget: a failed attempt is re-run (same name, next generation)
    until `max` retries are spent; `delay` holds each retry back."""

    max: int
    delay: Annotated[float, BeforeValidator(parse_duration)] = 0


def _inline_edges(data: dict[str, object]) -> list[dict[str, object]]:
    """Pop on_output/on_status/on_fail into the job's own edge specs.
    Patterns stay verbatim: conditions are built, not parsed."""
    edges: list[dict[str, object]] = []
    for pattern, val in _sugar_map(data, "on_output").items():
        entry = {**val} if isinstance(val, Mapping) and "do" in val else {"do": val}
        entry["condition"] = OutputCondition(pattern=pattern)
        if _has_groups(pattern):
            entry.setdefault("extract", {"match": {"pattern": pattern}})
        edges.append(entry)
    for status, ops in _sugar_map(data, "on_status").items():
        edges.append({"on": status, "do": ops})
    if (on_fail := data.pop("on_fail", None)) is not None:
        edges.append({"on": "fail", "do": on_fail})
    return edges


class Job(Model):
    """Immutable specification of a job to execute."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    executable: ShellExec | PipelineExec | DraconExec | ComposeExec = ShellExec(command="")
    run: str | None = Field(default=None, exclude=True)
    env: dict[str, Runtime] = {}
    cwd: Runtime | None = None
    pty: bool = True
    timeout: Annotated[float | None, BeforeValidator(parse_duration)] = None
    priority: int = 0
    name: Runtime | None = None
    depends_on: list[Dependency] = []
    host: ContainerHost | SSHHost | Host | str | None = None
    filter: Filter | None = None
    group: Runtime | None = None
    tags: dict[str, Runtime] = {}
    resources: dict[str, float] = {}
    stdin_from: DataPipe | str | None = None
    stdin: Runtime | None = None
    stdin_text: Runtime | None = None
    worktree: bool | Worktree = False
    # the jobs this one may touch and create (each selector must match); its children inherit it
    scope: Annotated[list[Selector], BeforeValidator(_as_list)] = []
    artifacts: list[str] = []
    extract: dict[str, OutputExtractor] = {}
    retry: Annotated[
        Retry | None, BeforeValidator(lambda v: {"max": v} if isinstance(v, int) else v)
    ] = None
    # the job's own edges, bound to its lineage when added; `{}` is a dracon !if without else
    then: Annotated[list[Edge], BeforeValidator(lambda v: [e for e in _as_list(v) if e])] = []

    @model_validator(mode="before")
    @classmethod
    def _desugar(cls, data):
        """Authoring sugar into fields: run:/command: (+args:) build the
        executable, image:/worktree: the host, after: extends depends_on, and
        on_output/on_status/on_fail become inline edges (then:)."""
        if isinstance(data, str) or (isinstance(data, BaseModel) and hasattr(data, "run")):
            return {"executable": data}
        if not isinstance(data, Mapping):
            return data
        data: dict[str, object] = dict(data)
        image, volumes, runtime = (data.pop(k, None) for k in ("image", "volumes", "runtime"))
        if image:
            if "host" in data:
                raise ValueError("image: is sugar for a per-job container host:; pass one")
            data["host"] = ContainerHost.model_validate(
                {
                    "image": image,
                    "volumes": volumes or [],
                    "runtime": runtime or "docker",
                    "lifetime": "per_job",
                }
            )
        elif volumes or runtime:
            raise ValueError("volumes:/runtime: need image:")
        if data.get("worktree") and "host" not in data:
            data["host"] = Host(worktree=True)
        if after := data.pop("after", None):
            data["depends_on"] = [*_as_list(data.get("depends_on")), *_as_list(after)]
        if "run" in data and "command" in data:
            raise ValueError("run: and command: are one field; pass one")
        if (cmd := data.pop("run", data.pop("command", None))) is not None:
            if "executable" in data:
                raise ValueError("run:/command: and executable: are one field; pass one")
            args = data.pop("args", [])
            data["executable"] = (
                ShellExec.model_validate({"command": cmd, "args": args}) if args else cmd
            )
        if inline := _inline_edges(data):
            data["then"] = [*_as_list(data.get("then")), *inline]
        return data

    @field_validator("executable", mode="before")
    @classmethod
    def _coerce_executable(cls, v):
        return coerce_executable(v)

    @model_validator(mode="after")
    def _stdin_exclusive(self):
        if sum(x is not None for x in (self.stdin, self.stdin_from, self.stdin_text)) > 1:
            raise ValueError("stdin, stdin_from and stdin_text are mutually exclusive")
        return self

    @property
    def command(self) -> str:
        if isinstance(self.executable, ShellExec):
            return self.executable.command
        return f"[{type(self.executable).__name__}]"

    @property
    def args(self) -> list[str]:
        if isinstance(self.executable, ShellExec):
            return self.executable.args
        return []

    def __str__(self):
        if self.name:
            return self.name
        if isinstance(self.executable, ShellExec):
            return self.executable.shell_string()
        if isinstance(self.executable, PipelineExec):
            p = self.executable.pipeline
            jobs = getattr(p, "jobs", None)
            if jobs is not None:
                return f"[Pipeline:{len(jobs)} jobs]"
        return f"[{type(self.executable).__name__}]"


SPEC_FIELDS = {k for k, v in Job.model_fields.items() if not v.exclude}


class ShellLaunch(BaseModel):
    cwd: str | None
    host: str | None
    executable: ShellExec | None = None  # only if evaluation changed the command


def shell_launch(
    uuid: str,
    host: Host | str | None,
    cwd: str | None,
    alias: str | None = None,
    executable: ShellExec | None = None,
) -> ShellLaunch:
    if isinstance(host, Host):
        cwd = cwd or host.cwd
        if isinstance(host, ContainerHost):
            label = host._cname(uuid)
        elif isinstance(host, SSHHost):
            label = str(host)
        else:
            label, cwd = "local", str(Path.cwd() / (cwd or "."))
    else:
        label = host  # before scheduling, only the declared alias is known
    return ShellLaunch(host=alias or label, cwd=cwd, executable=executable)


@dataclass
class ExecutionAttempt:
    """Mutable runtime state for one run of one Job."""

    spec: Job
    uuid: str = field(default_factory=lambda: str(uuid.uuid4()))
    created_at: float | None = field(default_factory=time.time, init=False)
    created_by: str | None = field(default=None, init=False)
    launch: ShellLaunch | None = field(default=None, init=False)

    cancelled: bool = False
    _paused: bool = field(default=False, repr=False)
    _paused_notified: bool = field(default=False, repr=False)
    _dep_status: JobStatus | None = field(default=None, repr=False)
    _forced_status: JobStatus | None = field(default=None, repr=False)
    _process: Process | None = field(default=None, repr=False)
    _started_at: float | None = field(default=None, repr=False)
    _finished_at: float | None = field(default=None, repr=False)
    elapsed: float = 0.0  # seconds it could run: its timeout and its duration (JobQueue._timed_out)
    _looked: float = field(default=0.0, repr=False)  # when its elapsed time was last counted
    _exit_code: int | None = field(default=None, init=False, repr=False)
    _demand: dict[str, float] = field(default_factory=dict, repr=False)
    _assigned_host: str | None = field(default=None, repr=False)
    _host: Host | None = field(default=None, repr=False)  # the one resolved Host it runs on
    _output_file: IO[str] | None = field(default=None, repr=False)
    _output_path: Path | None = field(default=None, repr=False)
    _store: BroodmonStore | None = field(default=None, repr=False)
    _required_deps: set[str] = field(default_factory=set, repr=False)
    _satisfied_deps: set[str] = field(default_factory=set, repr=False)
    _vars: dict[str, object] = field(default_factory=dict, repr=False)  # lexical scope
    _worktree_path: str | None = field(default=None, repr=False)
    _worktree_branch: str | None = field(default=None, repr=False)
    _effective_cwd: str | None = field(default=None, repr=False)
    _collect_failed: bool = field(default=False, repr=False)
    _worktree_ended: bool = field(default=False, repr=False)  # committed and removed, or kept, once
    _picked: bool = field(default=False, repr=False)  # a worker took it: never run twice
    _settled: bool = field(default=False, repr=False)  # terminal status emitted
    _start_after: float = field(default=0.0, repr=False)  # retry delay
    _on_cancel: Callable[[ExecutionAttempt], None] | None = field(default=None, repr=False)

    # -- spec delegation --

    @property
    def executable(self) -> ShellExec | PipelineExec | DraconExec | ComposeExec:
        return self.spec.executable

    @property
    def command(self) -> str:
        return self.spec.command

    @property
    def args(self) -> list[str]:
        return self.spec.args

    @property
    def env(self) -> dict[str, str]:
        return self.spec.env

    @property
    def cwd(self) -> str | None:
        return self.spec.cwd

    @property
    def timeout(self) -> int | None:
        return self.spec.timeout

    @property
    def priority(self) -> int:
        return self.spec.priority

    @property
    def name(self) -> str | None:
        return self.spec.name

    @property
    def depends_on(self) -> list[Dependency]:
        return self.spec.depends_on

    @property
    def host(self) -> ContainerHost | SSHHost | Host | str | None:
        return self.spec.host

    @property
    def filter(self) -> Filter | None:
        return self.spec.filter

    @property
    def group(self) -> str | None:
        return self.spec.group

    @property
    def tags(self) -> dict[str, str]:
        return self.spec.tags

    @property
    def stdin_from(self) -> DataPipe | str | None:
        return self.spec.stdin_from

    @property
    def stdin(self) -> str | None:
        return self.spec.stdin

    # -- runtime properties --

    @property
    def process(self) -> Process | None:
        return self._process

    @property
    def started_at(self) -> float | None:
        return self._started_at

    @property
    def finished_at(self) -> float | None:
        return self._finished_at

    @property
    def exit_code(self) -> int | None:
        return self._process.exit_code if self._process else self._exit_code

    @property
    def pid(self) -> int | None:
        return self._process.pid if self._process else None

    @property
    def output_size(self) -> int:
        return self._store.get_output_size(self.uuid) if self._store and self.uuid else 0

    @property
    def worktree_path(self) -> str | None:
        return self._worktree_path

    def get_status(self) -> JobStatus:
        if self.cancelled:
            return JobStatus.CANCELLED
        if self._forced_status is not None:
            return self._forced_status
        if self._dep_status is not None:
            return self._dep_status
        if self.is_finished():
            return (
                JobStatus.SUCCESS
                if self._process and self._process.exit_code == 0
                else JobStatus.FAILED
            )
        if self.is_paused():
            return JobStatus.PAUSED
        if self._started_at is not None:
            return JobStatus.RUNNING
        return JobStatus.PENDING

    def start(
        self,
        effective_env: dict[str, str] | None = None,
        host: Host | None = None,
        executable: ShellExec | None = None,
        keep_session: bool = False,
        stdin: bytes | str | None = None,
    ):
        if self._process is not None or self.cancelled:
            return
        exe = executable or self.executable
        if not isinstance(exe, ShellExec):
            raise TypeError(f"cannot start non-shell executable: {type(exe).__name__}")

        env = effective_env if effective_env is not None else self.env
        h = host or Host()
        cwd = self._effective_cwd or self.cwd
        fed = self.stdin_from is not None
        full_command = h.wrap(
            exe.shell_string(),
            env=env or None,
            cwd=cwd,
            tty=self.spec.pty and stdin is None and not fed,  # redirected stdin passes no tty
            job_uuid=self.uuid,
        )

        proc = Process(
            command=full_command,
            pty=self.spec.pty,
            session_name=f"bm-{self.uuid}",
            keep_session=keep_session,
            stdin=stdin,
            fed=fed,
        )
        proc.start()
        self.launch = shell_launch(
            self.uuid,
            h,
            cwd,
            alias=None if isinstance(self.host, Host) else self._assigned_host,
            executable=exe if exe != self.executable else None,
        )
        self._started_at = time.time()
        self._process = proc

    def pause(self):
        if self.is_running() and not self._paused:
            assert self._process is not None
            self._process.send_signal(signal.SIGSTOP)
            self._paused = True

    def resume(self):
        if self._paused and self._process:
            self._process.send_signal(signal.SIGCONT)
            self._paused = False

    def resize(self, cols: int, rows: int):
        if self._process:
            self._process.resize_terminal(cols, rows)

    def cancel(self):
        """Cancel and tell the owning queue, which makes it a status change."""
        if self.is_finished() or self.cancelled:
            return  # terminal is terminal; cancelling a done job is a no-op
        self.cancelled = True
        if self._process:
            if self._paused:
                self._process.send_signal(signal.SIGKILL)  # frozen, it is killed without first waking to act
            if self._process.is_running():
                self._process.terminate()
            self._process.cleanup()
        if self._on_cancel:
            self._on_cancel(self)

    def is_running(self) -> bool:
        return self._process is not None and self._process.is_running()

    def is_paused(self) -> bool:
        return self._paused

    def is_finished(self) -> bool:
        if self.cancelled:
            return False
        if self._finished_at is not None:
            return True
        if self._store is not None:
            return False
        return self._process is not None and not self.is_running()

    def clone(self) -> ExecutionAttempt:
        return ExecutionAttempt(spec=self.spec)

    @property
    def lineage(self) -> str:
        """An attempt and its retries/clones share one lineage: the first uuid."""
        return self.tags.get("_lineage", self.uuid)

    @property
    def generation(self) -> int:
        return int(self.tags.get("_clone_gen", "0"))

    def __str__(self):
        return str(self.spec)


def lineage_heads(attempts: Iterable[ExecutionAttempt]) -> list[ExecutionAttempt]:
    """The latest attempt of each lineage: what a job's outcome is judged by."""
    heads: dict[str, ExecutionAttempt] = {}
    for a in attempts:
        if a.lineage not in heads or a.generation > heads[a.lineage].generation:
            heads[a.lineage] = a
    return list(heads.values())


def lineage_done(attempts: Iterable[ExecutionAttempt]) -> bool:
    heads = lineage_heads(attempts)
    return bool(heads) and all(h.get_status() in DONE_STATUSES for h in heads)


def make_attempt(
    spec_or_data: Job | str | dict, *, uuid_val: str | None = None
) -> ExecutionAttempt:
    """Create an ExecutionAttempt from a Job, string, or dict."""
    if isinstance(spec_or_data, Job):
        spec = spec_or_data
    elif isinstance(spec_or_data, str):
        spec = Job.model_validate(spec_or_data)
    else:
        data = dict(spec_or_data)
        for transient in ("uuid", "schedule", "cancelled"):
            data.pop(transient, None)
        spec = Job.model_validate(data)

    attempt = ExecutionAttempt(spec=spec)
    if uuid_val is not None:
        attempt.uuid = uuid_val
    return attempt


def job(command_or_data=None, /, **kwargs) -> ExecutionAttempt:
    """Convenience constructor: creates ExecutionAttempt from Job-like arguments.

    Supports: job("echo hello"), job(command="echo", args=["hello"]),
    job({"command": "echo"}), job(executable=ShellExec(...)).
    """
    if command_or_data is None:
        data = kwargs
    elif isinstance(command_or_data, str):
        data = {"command": command_or_data, **kwargs}
    elif isinstance(command_or_data, dict):
        data = {**command_or_data, **kwargs}
    else:
        data = kwargs
        data["command"] = command_or_data

    uuid_val = data.pop("uuid", None)
    for transient in ("schedule", "cancelled"):
        data.pop(transient, None)

    return make_attempt(data, uuid_val=uuid_val)
