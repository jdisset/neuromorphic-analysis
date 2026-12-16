"""Canonical operation algebra: the single family of broodmon write verbs.

Operations are pure pydantic data describing state mutations, executed by
FireContext (broodmon.fire). Both wire clients and the reactor produce the
same Operation objects through the same dispatch path.
"""

from __future__ import annotations

import json
import shlex
from collections.abc import Mapping
from typing import Annotated, Literal, get_args

from dracon import RawExpression
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from .conditions import parse_duration, parse_until
from .model import Model, Runtime
from .selectors import Selector


def _select_shorthand(queue_wide_on_none: bool = False, int_field: str | None = None):
    """Factory: coerce authoring sugar into select:. A bare tag targets self, a
    bare number fills `int_field`, a string names a job, job:/group: are sugar."""

    @model_validator(mode="before")
    @classmethod
    def _validate(cls, data):
        if data is None:
            return {}
        if int_field and (isinstance(data, int) or (isinstance(data, str) and data.isdigit())):
            return {int_field: int(data)}
        if isinstance(data, str):
            return {"select": {"jobs": [data or "self"]}}
        if not isinstance(data, Mapping):
            return data
        data = dict(data)
        if "select" in data:
            if data.get("job") or data.get("group"):
                raise ValueError(f"{cls.__name__}: pass select: or job:/group:, not both")
            return data
        had_job = "job" in data
        job, group = data.pop("job", None), data.pop("group", None)
        if job and group:
            raise ValueError(f"{cls.__name__}: job: and group: are exclusive; use select:")
        if group:
            data["select"] = {"groups": [group]}
        elif job:
            data["select"] = {"jobs": [job]}
        elif had_job and queue_wide_on_none:
            data["select"] = None  # explicit job: null targets the whole queue
        return data

    return _validate


class _Selecting(Model):
    """Mixin for operations that target jobs through a Selector."""

    select: Selector = Selector(jobs=["self"])

    @property
    def single_job(self) -> str | None:
        s = self.select
        if s and len(s.jobs) == 1 and not (s.groups or s.tags or s.status_in or s.meta):
            return s.jobs[0]
        return None

    @property
    def single_group(self) -> str | None:
        s = self.select
        if s and len(s.groups) == 1 and not (s.jobs or s.tags or s.status_in or s.meta):
            return s.groups[0]
        return None


def _append_flags(
    parts: list[str],
    items: dict[str, object],
    *,
    short_opts: bool = False,
):
    for key, val in items.items():
        if val is None or val is False:
            continue
        if short_opts:
            flag = f"-{key}" if len(key) == 1 else f"--{key}"
        else:
            flag = f"--{key.replace('_', '-')}"
        if val is True:
            parts.append(flag)
        elif isinstance(val, list):
            for v in val:
                parts.extend([flag, shlex.quote(str(v))])
        else:
            parts.extend([flag, shlex.quote(str(val))])


# -- generic shell helpers (not broodmon verbs) --


class Cmd(BaseModel):
    """Generic structured shell command for any CLI tool."""

    bin: str
    args: list[str] = []
    model_config = ConfigDict(extra="allow")

    def to_shell(self) -> str:
        parts = shlex.split(self.bin)
        _append_flags(parts, self.model_extra or {}, short_opts=True)
        parts.extend(shlex.quote(a) for a in self.args)
        return " ".join(parts)


class Shell(Model):
    """Raw shell command passthrough."""

    type: Literal["shell"] = "shell"
    command: str

    def to_shell(self) -> str:
        return self.command


# -- canonical operations --


class SubmitOperation(Model):
    type: Literal["submit"] = "submit"
    spec: object  # Job spec dict | Job | DeferredNode
    daemon: str | None = None
    replace: bool = False  # cancel a live job of the same name instead of refusing
    layer: str | None = None  # the layer it grows (default: the writer's)

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        """`!Submit "cmd"` and `!Submit {run: .., any Job field}` are the spec itself."""
        if isinstance(data, str):
            return {"spec": {"run": data}}
        if isinstance(data, Mapping) and "spec" not in data:
            op = {k: data[k] for k in ("type", "daemon", "replace", "layer") if k in data}
            spec = {k: v for k, v in data.items() if k not in op and v is not None}
            if not spec:
                raise ValueError("Submit requires a job spec")
            return {**op, "spec": spec}
        return data


class KillOperation(_Selecting):
    type: Literal["kill"] = "kill"

    _select_shorthand = _select_shorthand()


class PauseOperation(_Selecting):
    type: Literal["pause"] = "pause"
    select: Selector | None = Selector(jobs=["self"])  # None pauses the whole queue

    _select_shorthand = _select_shorthand(queue_wide_on_none=True)


class ResumeOperation(_Selecting):
    type: Literal["resume"] = "resume"
    select: Selector | None = Selector(jobs=["self"])  # None resumes the whole queue

    _select_shorthand = _select_shorthand(queue_wide_on_none=True)


class CloneOperation(_Selecting):
    type: Literal["clone"] = "clone"
    max: int | None = None
    delay: Annotated[float | None, BeforeValidator(parse_duration)] = None

    _select_shorthand = _select_shorthand(int_field="max")


class InteractOperation(_Selecting):
    type: Literal["interact"] = "interact"
    input: Runtime | None = None
    keypress: Runtime | None = None
    until: object | None = (
        None  # WaitCondition — typed at use site, object here to avoid circular import
    )
    timeout: Annotated[float, BeforeValidator(parse_duration)] = 120
    enter: bool = True
    confirm_paste: bool = True
    confirm_delay: float = 1.0

    _select_shorthand = _select_shorthand()


class PostOperation(_Selecting):
    type: Literal["post"] = "post"
    channel: Runtime | None = None
    body: Runtime = ""
    msg_type: Runtime = ""
    from_name: Runtime | None = None
    meta: dict[str, Runtime] = {}
    priority: int = 0  # ranks a mailbox; a channel is read in order

    _select_shorthand = _select_shorthand()

    @model_validator(mode="after")
    def _priority_ranks_a_mailbox(self):
        if self.channel and self.priority:
            raise ValueError("priority ranks a mailbox: a channel is read in order")
        return self

    @model_validator(mode="before")
    @classmethod
    def _serialize_body(cls, values: dict) -> dict:
        if not isinstance(values, dict):
            return values
        body = values.get("body", "")
        if isinstance(body, BaseModel):
            if not values.get("msg_type") and hasattr(body, "type"):
                values["msg_type"] = body.type  # type: ignore[attr-defined]
            values["body"] = body.model_dump_json()
        elif isinstance(body, dict):
            if not values.get("msg_type") and "type" in body:
                values["msg_type"] = body["type"]
            values["body"] = json.dumps(body)
        return values


class MetaOperation(_Selecting):
    type: Literal["meta"] = "meta"
    values: dict[str, Runtime] = {}
    delete_keys: list[str] = []

    _select_shorthand = _select_shorthand()

    @model_validator(mode="after")
    def _nonempty(self):
        if not self.values and not self.delete_keys:
            raise ValueError("Meta requires values or delete_keys")
        return self


class ComposeOperation(Model):
    type: Literal["compose"] = "compose"
    spec: object | None = None
    ops: list["Operation | object"] | None = None
    max_depth: int = 10
    replace: bool = False  # cancel live jobs of the same names instead of refusing
    layer: str | None = None  # the layer it grows (default: the writer's)

    @model_validator(mode="before")
    @classmethod
    def _coerce_inline(cls, data):
        if not isinstance(data, dict):
            return data
        if "spec" not in data and "ops" not in data:
            jobs = data.pop("jobs", None)
            edges = data.pop("edges", None)
            if jobs or edges:
                spec: dict = {}
                if jobs:
                    spec["jobs"] = jobs
                if edges:
                    spec["edges"] = edges
                data["spec"] = spec
        return data

    @model_validator(mode="after")
    def _nonempty(self):
        if self.spec is None and not self.ops:
            raise ValueError("Compose requires spec or ops")
        return self


class RetractOperation(Model):
    """Remove edges, each by id, unique id prefix or name; all of them or none."""

    type: Literal["retract"] = "retract"
    edges: list[str]

    @model_validator(mode="before")
    @classmethod
    def _shorthand(cls, data):
        return {"edges": [data]} if isinstance(data, str) else data


class PopOperation(Model):
    """A layer's structural inverse: cancel its live jobs and retract its edges.
    Finished jobs stay, as history."""

    type: Literal["pop"] = "pop"
    layer: str

    @model_validator(mode="before")
    @classmethod
    def _shorthand(cls, data):
        return {"layer": data} if isinstance(data, str) else data


class _Decision(Model):
    seq: int  # the held write's ledger seq

    @model_validator(mode="before")
    @classmethod
    def _shorthand(cls, data):
        return {"seq": data} if isinstance(data, (int, str)) else data


class ApproveOperation(_Decision):
    """Apply a held write: admitted afresh now, review skipped. Unscoped origins only."""

    type: Literal["approve"] = "approve"


class DenyOperation(_Decision):
    """Drop a held write. Unscoped origins only."""

    type: Literal["deny"] = "deny"


class LogOperation(Model):
    type: Literal["log"] = "log"
    message: Runtime

    @model_validator(mode="before")
    @classmethod
    def _string_shorthand(cls, data):
        return {"message": data} if isinstance(data, str) else data


class SleepOperation(Model):
    type: Literal["sleep"] = "sleep"
    duration: Annotated[float, BeforeValidator(parse_duration)]

    @model_validator(mode="before")
    @classmethod
    def _numeric_shorthand(cls, data):
        if isinstance(data, (int, float)):
            return {"duration": data}
        if isinstance(data, str):
            parsed = parse_duration(data)
            if isinstance(parsed, (int, float)):
                return {"duration": parsed}
        return data


class CollectOperation(_Selecting):
    type: Literal["collect"] = "collect"
    dest: Literal["archive", "project"] = "project"

    _select_shorthand = _select_shorthand()


class SetResourceOperation(Model):
    """A pool's capacity: for good (its base, ending any hold), or held `until`
    a time, an epoch or a duration from the fire, then back to its base."""

    type: Literal["set_resource"] = "set_resource"
    name: Runtime
    capacity: Annotated[float, Field(ge=0)]
    until: Annotated[
        float | Runtime | None,
        BeforeValidator(lambda v: v if isinstance(v, RawExpression) else parse_until(v)),
    ] = None


class ReadyOperation(Model):
    type: Literal["ready"] = "ready"
    job: str
    dep_source: str
    on_fail: Literal["cancel", "run", "always", "block"] = "cancel"


Operation = Annotated[
    # lifecycle
    SubmitOperation
    | KillOperation
    | PauseOperation
    | ResumeOperation
    | CloneOperation
    | CollectOperation
    # resources
    | SetResourceOperation
    # communication
    | InteractOperation
    | PostOperation
    | MetaOperation
    # structure
    | ComposeOperation
    | RetractOperation
    | PopOperation
    # review
    | ApproveOperation
    | DenyOperation
    # diagnostic
    | LogOperation
    | SleepOperation
    # dependency
    | ReadyOperation,
    Field(discriminator="type"),
]


ComposeOperation.model_rebuild()

_OP_TYPES = get_args(get_args(Operation)[0])
OPERATION_CONTEXT: dict[str, type] = {"Cmd": Cmd, "Shell": Shell}
for _cls in _OP_TYPES:
    _short = _cls.__name__.removesuffix("Operation")
    if _short != _cls.__name__:
        OPERATION_CONTEXT[_short] = _cls
    OPERATION_CONTEXT[_cls.__name__] = _cls
