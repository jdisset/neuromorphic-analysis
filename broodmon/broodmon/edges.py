"""Edge -- a reactive relationship: source -> condition -> operations."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated

from pydantic import BeforeValidator, TypeAdapter, model_validator

from .conditions import (
    AllDoneCondition,
    DesiredCountCondition,
    EdgeCondition,
    OutputCondition,
    OutputExtractor,
    PostCondition,
    RelayCondition,
    StatusCondition,
    TimeCondition,
    _coerce_condition,
    _parse_condition_shorthand,
    parse_duration,
    parse_until,
)
from .admission import Origin
from .model import Model
from .operations import InteractOperation, Operation, SubmitOperation
from .selectors import Selector


def _parse_until(val):
    """A retrospective condition, or a time bound (a duration counts from registration)."""
    return _coerce_condition(val) if isinstance(val, dict) else parse_until(val)


Duration = Annotated[float, BeforeValidator(parse_duration)]


class Edge(Model):
    source: Selector | None = None
    condition: EdgeCondition
    target: Operation | list[Operation | object] | object
    then: list[Operation | object] = []
    extract: dict[str, OutputExtractor] | None = None
    when: str | None = None
    until: Annotated[float | str | object | None, BeforeValidator(_parse_until)] = None
    max_fires: int | None = 1
    cooldown: Duration = 0
    debounce: Duration = 0
    disabled: bool = False
    name: str | None = None
    origin: Origin | None = None  # stamped by the gate when admitted, never taken from input

    @model_validator(mode="before")
    @classmethod
    def _desugar(cls, data):
        """`do:` is target; `on: <shorthand>` is the condition; `submit: spec`
        is a Submit target; `once:` is max_fires 1/None."""
        if not isinstance(data, Mapping):
            return data
        data = dict(data)
        if "on" in data:
            data["condition"] = _parse_condition_shorthand(str(data.pop("on")))
        if "submit" in data:
            data["do"] = SubmitOperation(spec=data.pop("submit"))
        if "do" in data:
            do = data.pop("do")
            data["target"] = do if isinstance(do, list) else [do]
        if "once" in data:
            data["max_fires"] = 1 if data.pop("once") else None
        if "then" in data and not isinstance(data["then"], list):
            data["then"] = [] if data["then"] is None else [data["then"]]
        for key in ("target", "then"):
            if key in data:
                val = data[key]
                data[key] = (
                    [_coerce_op(o) for o in val] if isinstance(val, list) else _coerce_op(val)
                )
        return data

    @property
    def operations(self) -> list[Operation | object]:
        return self.target if isinstance(self.target, list) else [self.target]


def _coerce_op(v: object) -> object:
    """Coerce mapping-authored operations to typed Operations; smart unions would
    silently keep them as dicts. A bad operation fails here, loudly."""
    return TypeAdapter(Operation).validate_python(dict(v)) if isinstance(v, Mapping) else v


def _coerce_edge(v: object) -> Edge:
    """Coerce dict or Edge into Edge."""
    if isinstance(v, Edge):
        return v
    if isinstance(v, dict):
        return Edge.model_validate(dict(v))
    return v  # type: ignore[return-value]


def has_blocking_cycle(deps: dict[str, list[str]], new_source: str, new_target: str) -> bool:
    """DFS cycle check on the dependency adjacency graph.

    deps maps job name/uuid -> list of upstream job refs it depends on.
    Returns True if adding new_source as a dependency of new_target creates a cycle.
    """
    adj = {k: list(v) for k, v in deps.items()}
    adj.setdefault(new_target, []).append(new_source)
    visited: set[str] = set()
    stack: set[str] = set()

    def dfs(node: str) -> bool:
        if node in stack:
            return True
        if node in visited:
            return False
        visited.add(node)
        stack.add(node)
        for upstream in adj.get(node, []):
            if dfs(upstream):
                return True
        stack.discard(node)
        return False

    return dfs(new_target)


# -- sugar tags: each is an Edge with its condition filled in. The envelope
# (name, when, until, then, max_fires, cooldown, ...) passes straight to Edge,
# so its fields and defaults live in one place and typos fail validation --


def _sugar(condition: object, do: object, **edge: object) -> Edge:
    return Edge.model_validate({"condition": condition, "do": do, **edge})


def OnOutput(source: Selector | str, match: str, do: object, **edge: object) -> Edge:
    return _sugar(OutputCondition(pattern=match), do, source=source, **edge)


def OnStatus(source: Selector | str, status: object, do: object, **edge: object) -> Edge:
    return _sugar(StatusCondition.model_validate({"status": status}), do, source=source, **edge)


def WhenAllDone(source: Selector | str, do: object, **edge: object) -> Edge:
    return _sugar(AllDoneCondition(), do, source=source, **edge)


def KeepRunning(
    source: Selector | str, spawn: object, min: int = 1, max: int | None = None, **edge: object
) -> Edge:
    cond = DesiredCountCondition(min=min, max=max)
    return _sugar(cond, spawn, source=source, **{"max_fires": None, **edge})


def Every(interval: object, do: object, **edge: object) -> Edge:
    cond = TimeCondition.model_validate({"interval": interval})
    return _sugar(cond, do, **{"max_fires": None, **edge})


def At(at: object, do: object, **edge: object) -> Edge:
    """Fires once, when the daemon's clock reaches `at`."""
    return _sugar(TimeCondition.model_validate({"at": at}), do, **edge)


def OnPost(channel: str, do: object, msg_type: str | None = None, **edge: object) -> Edge:
    cond = PostCondition(channel=channel, msg_type=msg_type)
    return _sugar(cond, do, **{"max_fires": None, **edge})


def Relay(
    source: Selector | str,
    channel: str,
    exclude_self: bool = True,
    turn_signal: str | None = None,
    **edge: object,
) -> Edge:
    cond = RelayCondition(channel=channel, exclude_self=exclude_self, turn_signal=turn_signal)
    interact = InteractOperation(input="")
    return _sugar(cond, interact, source=source, **{"max_fires": None, **edge})


EDGE_CONTEXT: dict[str, object] = {
    "Edge": Edge,
    **{f.__name__: f for f in (OnOutput, OnStatus, WhenAllDone, KeepRunning, Every, At, OnPost, Relay)},
}
