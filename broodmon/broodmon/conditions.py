"""Conditions -- the one predicate algebra, with extraction helpers.

Every condition owns its evaluation:
  matches(event, ctx)      -- incremental check against one RuntimeEvent (reactor)
  holds(ctx)               -- retrospective "is it satisfied now" (deps, until, waits)
  plan(event, ctx, targets) -- operations to fire after a match (default: targets)
Conditions that cannot answer retrospectively raise UnevaluableCondition.
Policy conditions (desired_count, relay, state_machine) override plan().
"""

from __future__ import annotations

import functools
import hashlib
import re
import time
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Annotated, ClassVar, Literal, get_args

import pytimeparse2
from datetime import datetime
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PrivateAttr,
    field_validator,
    model_validator,
)

from .model import Model
from .filters import (
    Filter,
    FilterCallable,
    Pattern,
    RegexString,
    VtRender,
    match_line,
    resolve_filter,
)
from .selectors import Selector, matches_selector
from .status import DONE_STATUSES, JobStatus, TERMINAL_STATUSES

if TYPE_CHECKING:
    from .events import RuntimeEvent


def parse_duration(val: object) -> object:
    """Coerce duration strings like '1h', '30s', '5m' to float seconds."""
    if val is None or isinstance(val, (int, float)):
        return val
    if not isinstance(val, str):
        return val
    parsed = pytimeparse2.parse(val)
    if parsed is None:
        return val
    return parsed.total_seconds() if isinstance(parsed, timedelta) else float(parsed)


def parse_until(val: object) -> object:
    """A time bound: an epoch or a datetime (or ISO string) becomes epoch seconds;
    a duration string stays relative, its clock starting when the bound does."""
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, datetime):
        return val.timestamp()
    if not isinstance(val, str) or pytimeparse2.parse(val) is not None:
        return val
    return datetime.fromisoformat(val).timestamp()


def until_deadline(until: object, now: float) -> float | None:
    """Absolute end of a bound starting at `now` (None: not time-bounded)."""
    if isinstance(until, float):
        return until
    if isinstance(until, str):
        parsed = pytimeparse2.parse(until)
        return now + (parsed.total_seconds() if isinstance(parsed, timedelta) else float(parsed))
    return None


def _filtered(
    text: str,
    f: Filter | None,
    named: dict[str, FilterCallable] | None = None,
) -> str:
    filt = resolve_filter(f, named)
    return filt(text) if filt else text


class OutputExtractor(Model):
    model_config = ConfigDict(ignored_types=(functools.cached_property,))

    type: Literal["output_extractor"] = "output_extractor"
    filter: Filter | None = None
    pattern: RegexString
    mode: Literal["first", "last"] = "last"

    @model_validator(mode="before")
    @classmethod
    def _string_shorthand(cls, data):
        if isinstance(data, str):
            return {"pattern": data}
        return data

    @functools.cached_property
    def _compiled(self) -> re.Pattern[str]:
        return re.compile(self.pattern)

    def extract(
        self, text: str, named_filters: dict[str, FilterCallable] | None = None
    ) -> dict[str, str]:
        text = _filtered(text, self.filter, named_filters)
        if self.mode == "first":
            hit = next(self._compiled.finditer(text), None)
        else:
            hit = None
            for m in self._compiled.finditer(text):
                hit = m
        if hit is None:
            return {}
        named = {k: v for k, v in hit.groupdict().items() if v is not None}
        if named:
            return named
        groups = hit.groups()
        if not groups:
            return {}
        if len(groups) == 1 and groups[0] is not None:
            return {"match": groups[0]}
        return {str(i + 1): g for i, g in enumerate(groups) if g is not None}


def extract_merged(
    name: str,
    extractor: OutputExtractor,
    text: str,
    named_filters: dict[str, FilterCallable] | None = None,
) -> dict[str, str]:
    """SSOT merge policy for extraction: a single unnamed capture (or the
    ?P<value> convention) lands under `name`; named/numbered groups pass through."""
    groups = extractor.extract(text, named_filters)
    if not groups:
        return {}
    for key in ("value", "match"):
        if key in groups:
            return {name: groups[key]}
    return groups


# -- activity / idleness detection (shared by QuietCondition and interaction) --


def _identity(text: str) -> str:
    return text


def _strip_vt_from_callable(f: FilterCallable) -> FilterCallable:
    """Return a filter that skips VtRender stages (for pre-rendered screen text)."""
    if isinstance(f, VtRender):
        return _identity
    steps = getattr(f, "_steps", None)
    if steps is None:
        return f
    from .filters import compose_filters

    stripped = [s for s in steps if not isinstance(s, VtRender)]
    if len(stripped) == len(steps):
        return f
    return compose_filters(*stripped) if stripped else _identity


def _live_pty(cmd) -> bool:
    return bool(cmd.process and cmd.process.is_running())


def visible_text(cmd, store) -> str:
    """Currently visible/relevant text -- screen capture for live PTYs,
    last 64 KiB of stored output otherwise."""
    if _live_pty(cmd):
        from .vt import tmux_capture_pane_plain

        return tmux_capture_pane_plain(cmd.process.session_name, history=False)
    if not store:
        return ""
    total = store.get_output_size(cmd.uuid or "")
    if not total:
        return ""
    raw, _ = store.read_output(cmd.uuid or "", from_offset=max(0, total - 65_536))
    return raw.decode("utf-8", errors="replace")


def is_idle(cmd, store, activity_filter: FilterCallable) -> bool:
    text = visible_text(cmd, store)
    filt = _strip_vt_from_callable(activity_filter) if _live_pty(cmd) else activity_filter
    return not filt(text).strip()


def activity_marker(cmd, store) -> str:
    """Stable token that changes iff the job produced visible activity.

    Live PTY: hash of rendered pane text (cursor blinks/repaints don't change it).
    Non-PTY or finished: total output byte count."""
    if _live_pty(cmd):
        return hashlib.md5(visible_text(cmd, store).encode()).hexdigest()
    return str(store.get_output_size(cmd.uuid or "") if store else 0)


# -- evaluation context --


class UnevaluableCondition(ValueError):
    """Raised when a condition cannot answer holds() retrospectively."""


@dataclass
class CondContext:
    """Everything a condition may consult: runtime handles, the edge's source
    selector and per-edge persistent state; matches record what they saw."""

    queue: object
    store: object | None = None
    scope_uuid: str = ""
    selector: Selector | None = None
    state: dict = field(default_factory=dict)
    vars: dict = field(default_factory=dict)
    named_filters: dict[str, FilterCallable] | None = None
    matched: list[str] = field(default_factory=list)  # leaf types that matched, in order
    hits: list[str] = field(default_factory=list)  # matching output lines, each fires once
    transition: Transition | None = None  # a state machine's arc: matches() finds, plan() takes

    def gate(self, event) -> bool:
        """Edge source gating for uuid-scoped events."""
        if self.selector is None:
            return True
        cmd = self.queue.resolve_job(event.uuid)
        return bool(cmd) and matches_selector(cmd, self.selector, self.store)

    def job(self):
        return self.queue.resolve_job(self.scope_uuid) if self.scope_uuid else None


def _text_matches(pattern: Pattern, text: str) -> bool:
    return any(match_line(pattern, ln) for ln in text.splitlines())


class Condition(Model):
    """Base condition: subclasses set `events` and implement matches/holds."""

    events: ClassVar[frozenset[str]] = frozenset()
    retrospective: ClassVar[bool] = False

    _state_key: str | None = PrivateAttr(default=None)

    def matches(self, event: RuntimeEvent, ctx: CondContext) -> bool:
        return event.event in self.events

    def holds(self, ctx: CondContext) -> bool:
        raise UnevaluableCondition(f"{self.type} cannot be evaluated retrospectively")  # type: ignore[attr-defined]

    def plan(self, event: RuntimeEvent, ctx: CondContext, targets: list) -> list:
        """Operations to fire after a match. Default: the edge's targets."""
        return list(targets)

    def _state(self, ctx: CondContext) -> dict:
        """Per-condition slice of the edge state, so stateful conditions nested
        in combinators (two output cursors, quiet markers, ...) don't collide."""
        if self._state_key is None:
            try:
                seed = self.model_dump_json()
            except Exception:  # unserializable fields (e.g. callable not_while)
                seed = repr(self)
            self._state_key = f"{self.type}:{hashlib.md5(seed.encode()).hexdigest()[:8]}"  # type: ignore[attr-defined]
        return ctx.state.setdefault(self._state_key, {})


class OutputCondition(Condition):
    type: Literal["output"] = "output"
    pattern: Pattern

    events: ClassVar[frozenset[str]] = frozenset({"output"})
    retrospective: ClassVar[bool] = True

    def matches(self, event, ctx) -> bool:
        """Each matching line is a hit, seen once: a per-job cursor consumes
        complete lines; an unterminated tail is consumed only when it matches
        (a prompt), else it waits for the rest of its line."""
        if event.event != "output" or not ctx.gate(event) or not ctx.store:
            return False
        cursors = self._state(ctx).setdefault("offsets", {})
        cursor = cursors.get(event.uuid, 0)
        data, _ = ctx.store.read_output(event.uuid, from_offset=cursor)
        hits = []
        for raw in data.splitlines(keepends=True):
            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            hit = match_line(self.pattern, line)
            if not (hit or raw.endswith((b"\n", b"\r"))):
                break
            cursor += len(raw)
            if hit:
                hits.append(line)
        cursors[event.uuid] = cursor
        if not hits:
            return False
        ctx.hits.extend(hits)
        ctx.matched.append(self.type)
        return True

    def holds(self, ctx) -> bool:
        if not ctx.store:
            return False
        text = ctx.store.read_full_output(ctx.scope_uuid).decode("utf-8", errors="replace")
        return _text_matches(self.pattern, text)


class StatusCondition(Condition):
    type: Literal["status"] = "status"
    status: list[JobStatus]

    events: ClassVar[frozenset[str]] = frozenset({"status"})
    retrospective: ClassVar[bool] = True

    @model_validator(mode="before")
    @classmethod
    def _scalar_to_list(cls, data):
        if isinstance(data, dict) and isinstance(data.get("status"), (str, JobStatus)):
            data = {**data, "status": [data["status"]]}
        return data

    def matches(self, event, ctx) -> bool:
        if event.event != "status" or not ctx.gate(event):
            return False
        if not self.status or event.status in self.status:
            ctx.matched.append(self.type)
            return True
        return False

    def holds(self, ctx) -> bool:
        cmd = ctx.job()
        return bool(cmd) and cmd.get_status() in self.status


class AllDoneCondition(Condition):
    type: Literal["all_done"] = "all_done"

    events: ClassVar[frozenset[str]] = frozenset({"status"})
    retrospective: ClassVar[bool] = True

    def matches(self, event, ctx) -> bool:
        if event.event == "status" and self.holds(ctx):
            ctx.matched.append(self.type)
            return True
        return False

    def holds(self, ctx) -> bool:
        if not ctx.selector:
            return ctx.queue.all_done()
        matching = [
            c for c in ctx.queue.iter_jobs() if matches_selector(c, ctx.selector, ctx.store)
        ]
        return bool(matching) and all(c.get_status() in DONE_STATUSES for c in matching)


class TimeCondition(Condition):
    """Due-based time source: periodic (interval/cron) or one-shot (at), on the
    daemon's clock. A match sets `now`, that clock's time, as an ISO string."""

    type: Literal["time"] = "time"
    interval: Annotated[float | None, BeforeValidator(parse_duration)] = None
    at: datetime | None = None
    cron: str | None = None
    jitter: Annotated[float | None, BeforeValidator(parse_duration)] = None

    events: ClassVar[frozenset[str]] = frozenset({"tick"})

    @model_validator(mode="after")
    def _one_source(self):
        if self.interval is None and self.at is None and self.cron is None:
            raise ValueError("TimeCondition needs one of: interval, at, cron")
        return self

    def matches(self, event, ctx) -> bool:
        if event.event != "tick":
            return False
        state = self._state(ctx)
        now = ctx.queue.clock.now()
        nxt = state.get("next")
        if nxt is None:
            nxt = state["next"] = self._first_due(now)
        if now < nxt:
            return False
        state["next"] = self._advance(now)
        ctx.vars["now"] = datetime.fromtimestamp(now).isoformat(timespec="minutes")
        ctx.matched.append(self.type)
        return True

    def _first_due(self, now: float) -> float:
        if self.at is not None:
            return self.at.timestamp()
        if self.cron is not None:
            from croniter import croniter

            return croniter(self.cron, start_time=now).get_next(float)
        return now  # interval: first due immediately

    def _advance(self, now: float) -> float:
        if self.at is not None:
            return float("inf")  # one-shot
        if self.cron is not None:
            from croniter import croniter

            nxt = croniter(self.cron, start_time=now).get_next(float)
        else:
            nxt = now + (self.interval or 0)
        if self.jitter:
            import random

            nxt += random.uniform(0, self.jitter)
        return nxt


class PostCondition(Condition):
    type: Literal["post"] = "post"
    channel: str | None = None
    msg_type: str | None = None
    poll_interval: float = 0.5

    events: ClassVar[frozenset[str]] = frozenset({"channel_post", "mailbox"})
    retrospective: ClassVar[bool] = True

    def matches(self, event, ctx) -> bool:
        """The post is the event: its fires read `event.sender`, `event.body`, ..."""
        if event.event == "channel_post":
            mine = not self.channel or self.channel == event.channel
        elif event.event == "mailbox":
            to = not ctx.scope_uuid or event.uuid == ctx.scope_uuid
            mine = not self.channel and to and ctx.gate(event)
        else:
            return False
        if mine and (not self.msg_type or event.msg_type == self.msg_type):
            ctx.matched.append(self.type)
            return True
        return False

    def holds(self, ctx) -> bool:
        if not ctx.store:
            return False
        if self.channel:
            return bool(ctx.store.channel_read(self.channel, msg_type=self.msg_type))
        return bool(ctx.store.read_inbox(ctx.scope_uuid, msg_type=self.msg_type))


class MetaCondition(Condition):
    type: Literal["meta"] = "meta"
    key: str
    value: str | None = None
    poll_interval: float = 0.5

    events: ClassVar[frozenset[str]] = frozenset({"meta"})
    retrospective: ClassVar[bool] = True

    def matches(self, event, ctx) -> bool:
        if event.event != "meta" or not ctx.gate(event):
            return False
        if event.key == self.key and (self.value is None or event.value == self.value):
            ctx.matched.append(self.type)
            return True
        return False

    def holds(self, ctx) -> bool:
        if not ctx.store:
            return False
        meta = ctx.store.meta_get(ctx.scope_uuid, self.key)
        if self.key not in meta:
            return False
        return self.value is None or meta[self.key] == self.value


class DesiredCountCondition(Condition):
    type: Literal["desired_count"] = "desired_count"
    min: int = 1
    max: int | None = None

    events: ClassVar[frozenset[str]] = frozenset({"tick"})

    def plan(self, event, ctx, targets) -> list:
        if ctx.selector is None:
            return []
        alive = [
            c
            for c in ctx.queue.iter_jobs()
            if matches_selector(c, ctx.selector, ctx.store)
            and c.get_status() not in TERMINAL_STATUSES
        ]
        if len(alive) < self.min:
            return list(targets) * (self.min - len(alive))
        if self.max is not None and len(alive) > self.max:
            from .operations import KillOperation

            return [KillOperation(job=c.uuid) for c in alive[self.max :] if c.uuid]
        return []


class RelayCondition(Condition):
    type: Literal["relay"] = "relay"
    channel: str
    exclude_self: bool = True
    turn_signal: str | None = None

    events: ClassVar[frozenset[str]] = frozenset({"channel_post"})

    def matches(self, event, ctx) -> bool:
        if event.event != "channel_post" or event.channel != self.channel:
            return False
        return not self.turn_signal or event.msg_type == self.turn_signal

    def plan(self, event, ctx, targets) -> list:
        if not ctx.store:
            return []
        from .operations import InteractOperation

        cursors = self._state(ctx).setdefault("seq", {})
        ops: list = []
        for cmd in ctx.queue.iter_jobs():
            if not cmd.uuid or not cmd.is_running():
                continue
            if ctx.selector and not matches_selector(cmd, ctx.selector, ctx.store):
                continue
            last_seq = int(cursors.get(cmd.uuid, 0))
            lines: list[str] = []
            for m in ctx.store.channel_read(self.channel, since_seq=last_seq):
                last_seq = max(last_seq, m["seq"])
                if self.exclude_self and cmd.name and m["sender"] == cmd.name:
                    continue
                lines.append(f"[{m['sender']}]: {m['body']}")
            cursors[cmd.uuid] = last_seq
            if lines:
                ops.append(InteractOperation(job=cmd.uuid, input="\n".join(lines)))
        return ops


class Transition(Model):
    """State-machine arc: fires on any event its condition matches (None: always)."""

    from_state: str
    to_state: str
    when: EdgeCondition | None = None
    operations: list[object] = []

    @field_validator("when", mode="before")
    @classmethod
    def _shorthand(cls, v):
        return _parse_condition_shorthand(v) if isinstance(v, str) else v

    @model_validator(mode="after")
    def _coerce_operations(self):
        from pydantic import TypeAdapter

        from .operations import Operation

        self.operations = [
            TypeAdapter(Operation).validate_python(o) if isinstance(o, dict) else o
            for o in self.operations
        ]
        return self

    def matches(self, event: RuntimeEvent, ctx: CondContext) -> bool:
        return self.when is None or self.when.matches(event, ctx)


class StateMachineCondition(Condition):
    type: Literal["state_machine"] = "state_machine"
    transitions: list[Transition]

    events: ClassVar[frozenset[str]] = frozenset(
        {"output", "status", "tick", "channel_post", "mailbox", "meta", "queue"}
    )

    def matches(self, event, ctx) -> bool:
        """Each arc out of the current state is asked once per event: a match
        consumes what it saw (an output line), so the arc is kept for plan()."""
        current = str(self._state(ctx).get("state", "initial"))
        arcs = (t for t in self.transitions if t.from_state == current)
        ctx.transition = next((t for t in arcs if t.matches(event, ctx)), None)
        return ctx.transition is not None

    def plan(self, event, ctx, targets) -> list:
        """The arc matches() found, taken once: an event moves the machine one step."""
        t, ctx.transition = ctx.transition, None
        if t is None:
            return []
        self._state(ctx)["state"] = t.to_state
        return list(t.operations)


class QuietCondition(Condition):
    """Holds when the job's visible activity has been stable for `seconds`.

    Activity is a marker comparison: rendered pane text for live PTYs (repaint
    safe), stored output size otherwise. A `not_while` filter instead treats
    "filter output is empty" as idle. Terminal jobs are quiet by definition.
    """

    type: Literal["quiet"] = "quiet"
    seconds: Annotated[float, BeforeValidator(parse_duration)]
    not_while: Filter | None = None

    events: ClassVar[frozenset[str]] = frozenset({"tick"})
    retrospective: ClassVar[bool] = True

    def matches(self, event, ctx) -> bool:
        if event.event == "tick" and self.holds(ctx):
            ctx.matched.append(self.type)
            return True
        return False

    def holds(self, ctx) -> bool:
        cmd = ctx.job()
        if cmd is None:
            return False
        if cmd.get_status() in TERMINAL_STATUSES:
            return True
        state = self._state(ctx).setdefault(ctx.scope_uuid, {})  # each job is quiet on its own
        filt = resolve_filter(self.not_while, ctx.named_filters)
        if filt is not None and ctx.store:
            active = not is_idle(cmd, ctx.store, filt)
        else:
            marker = activity_marker(cmd, ctx.store)
            active = marker != state.get("marker")
            state["marker"] = marker
        now = time.time()  # wall clock: state is persisted and restored across processes
        if active:
            state["since"] = now
            return False
        since = state.setdefault("since", now)
        return now - since >= self.seconds


class ScreenCondition(Condition):
    type: Literal["screen"] = "screen"
    match: str
    warmup: float = 0
    poll_interval: float = 5

    events: ClassVar[frozenset[str]] = frozenset({"tick"})
    retrospective: ClassVar[bool] = True

    def matches(self, event, ctx) -> bool:
        if event.event != "tick":
            return False
        state = self._state(ctx).setdefault(ctx.scope_uuid, {})  # each job polled on its own
        now = time.time()  # wall clock: state is persisted and restored across processes
        started = state.setdefault("started", now)
        if now - started < self.warmup:
            return False
        if now - state.get("last_poll", 0.0) < self.poll_interval:
            return False
        state["last_poll"] = now
        if self.holds(ctx):
            ctx.matched.append(self.type)
            return True
        return False

    def holds(self, ctx) -> bool:
        cmd = ctx.job()
        if not cmd or not _live_pty(cmd):
            return False
        from .processpty import TmuxCommandError

        try:
            return _text_matches(self.match, visible_text(cmd, None))
        except TmuxCommandError:  # the pane went away between check and capture
            return False


class AllOfCondition(Condition):
    """Latches each sub-condition as it matches across events; fires once all
    have matched, then resets. holds() is the non-latching "all hold now"."""

    type: Literal["all_of"] = "all_of"
    conditions: list[EdgeCondition]

    def matches(self, event, ctx) -> bool:
        # dict keyed by index: idempotent under concurrent latching from two threads
        latched: dict = self._state(ctx).setdefault("latched", {})
        for i, c in enumerate(self.conditions):
            if str(i) not in latched and c.matches(event, ctx):
                latched[str(i)] = True
        if len(latched) >= len(self.conditions) > 0:
            latched.clear()
            return True
        return False

    def holds(self, ctx) -> bool:
        return all(c.holds(ctx) for c in self.conditions)

    @property
    def event_kinds(self) -> frozenset[str]:
        return frozenset().union(*(c.event_kinds for c in self.conditions))


class AnyOfCondition(Condition):
    type: Literal["any_of"] = "any_of"
    conditions: list[EdgeCondition]

    def matches(self, event, ctx) -> bool:
        return any(c.matches(event, ctx) for c in self.conditions)

    def holds(self, ctx) -> bool:
        return any(c.holds(ctx) for c in self.conditions)

    @property
    def event_kinds(self) -> frozenset[str]:
        return frozenset().union(*(c.event_kinds for c in self.conditions))


# non-combinator conditions report their own class-level events
Condition.event_kinds = property(lambda self: type(self).events)  # type: ignore[attr-defined]


EdgeCondition = Annotated[
    OutputCondition
    | StatusCondition
    | AllDoneCondition
    | AllOfCondition
    | AnyOfCondition
    | TimeCondition
    | PostCondition
    | MetaCondition
    | QuietCondition
    | ScreenCondition
    | DesiredCountCondition
    | RelayCondition
    | StateMachineCondition,
    Field(discriminator="type"),
]

_CONDITION_TYPES: tuple[type[Condition], ...] = get_args(get_args(EdgeCondition)[0])
for _cls in (AllOfCondition, AnyOfCondition, Transition, StateMachineCondition):
    _cls.model_rebuild()


def condition_contains(cond, typ: str) -> bool:
    if cond.type == typ:
        return True
    if cond.type in ("all_of", "any_of"):
        return any(condition_contains(c, typ) for c in cond.conditions)
    return False


def assert_retrospective(cond) -> None:
    """Fail loudly when a condition is used where holds() is required."""
    if not isinstance(cond, Condition):
        raise ValueError(f"not a condition: {cond!r}")
    if cond.type in ("all_of", "any_of"):
        for c in cond.conditions:
            assert_retrospective(c)
        return
    if not type(cond).retrospective:
        raise ValueError(f"condition '{cond.type}' cannot be evaluated retrospectively")


def _parse_condition_shorthand(v: str) -> EdgeCondition:
    """Parse terse condition strings into typed EdgeCondition."""
    if v == "success":
        return StatusCondition(status=[JobStatus.SUCCESS])
    if v in ("fail", "failed"):
        return StatusCondition(status=[JobStatus.FAILED])
    if v == "done":
        return StatusCondition(status=list(TERMINAL_STATUSES))
    if v.startswith("output "):
        pattern = v.removeprefix("output ").strip()
        quoted = len(pattern) > 1 and pattern[0] == pattern[-1] and pattern[0] in "\"'"
        return OutputCondition(pattern=pattern[1:-1] if quoted else pattern)
    try:
        return StatusCondition(status=[JobStatus(v)])
    except ValueError:
        raise ValueError(f"unknown condition shorthand: {v!r}") from None


def _coerce_condition(v: object) -> EdgeCondition:
    """Validate a dict or pass through an EdgeCondition."""
    if isinstance(v, dict):
        from pydantic import TypeAdapter

        return TypeAdapter(EdgeCondition).validate_python(v)
    return v  # type: ignore[return-value]


class WaitResult(BaseModel):
    """Outcome of a wait condition evaluation."""

    offset: int
    matched_type: str
    meta: dict[str, str] | None = None
    message: dict | None = None


CONDITION_CONTEXT: dict[str, type] = {
    "OutputExtractor": OutputExtractor,
    "Selector": Selector,
    "Transition": Transition,
    **{cls.__name__: cls for cls in _CONDITION_TYPES},
}
