"""Canonical pipeline model -- the single root object for all broodmon pipelines."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated, Literal

from dracon import RawExpression
from pydantic import AfterValidator, BaseModel, ConfigDict, field_validator, model_validator

from .channels import Channel
from .clock import Clock
from .commands import ExecutionAttempt, Job
from .edges import Edge, _coerce_edge
from .selectors import Selector
from .filters import FilterCallable
from .hosts import HostSpec
from .model import Model, Runtime


_BUILTIN_ENV: dict[str, str] = {
    k: RawExpression(v)
    for k, v in {
        "BROODMON_JOB_NAME": "${self.name or self.uuid}",
        "BROODMON_JOB_UUID": "${self.uuid}",
        "BROODMON_PREV_UUID": "${self.tags.get('_prev_uuid', '')}",
        "BROODMON_ATTEMPT": "${self.tags.get('_clone_gen', '0')}",
        "BROODMON_DAEMON": "${daemon or ''}",
        "BROODMON_SOCKET_DIR": "${socket_dir or ''}",
        "BROODMON_ARTIFACT_DIR": "${str(artifact_dir) if artifact_dir else ''}",
        "BROODMON_JOB_DIR": "${self.job_dir or ''}",
        "BROODMON_CLOCK": "${clock.model_dump_json()}",
    }.items()
}


def self_ref() -> str:
    """The job this process runs in, by identity: its name may already be a relaunch's."""
    if uuid := os.environ.get("BROODMON_JOB_UUID"):
        return uuid
    raise RuntimeError("'self' needs $BROODMON_JOB_UUID (not running inside a job?)")


class ExecutionConfig(Model):
    parallelism: int = 8
    resources: dict[str, float] = {}
    default_cost: dict[str, float] = {}
    overcommit: Literal["cap", "error"] = "cap"
    hosts: dict[str, HostSpec] = {}
    filters: dict[str, FilterCallable] = {}
    supervisor: str | None = None  # failure-consult command; becomes a !Supervised edge
    max_retries: int = 2
    # held for approval when it holds: !raw "${...}" over `op` and `origin` (who writes)
    review: Runtime | None = None
    artifact_dir: str | None = None
    # user entries add to (or override) the built-in BROODMON_* vars
    default_env: Annotated[dict[str, Runtime], AfterValidator(lambda v: {**_BUILTIN_ENV, **v})] = (
        _BUILTIN_ENV
    )

    @model_validator(mode="after")
    def _parallelism_is_sugar(self):
        if not self.resources:
            self.resources = {"slots": self.parallelism}
            self.default_cost.setdefault("slots", 1)
        unknown = sorted(set(self.default_cost) - set(self.resources))
        if unknown:
            raise ValueError(
                f"default_cost references resources not in the pool: {unknown}; "
                f"declare them in `resources:`"
            )
        return self


_EXEC_KEYS = frozenset(ExecutionConfig.model_fields)
_DEFAULTS = ExecutionConfig()


def declared_settings(exc: ExecutionConfig) -> dict[str, object]:
    """The settings it was given that differ from the defaults (a framed document
    carries no others)."""
    return {k: v for k in exc.model_fields_set if (v := getattr(exc, k)) != getattr(_DEFAULTS, k)}


class Pipeline(Model):
    """The single canonical root pipeline model."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    channels: list[Channel] = []
    jobs: list[Job | ExecutionAttempt | str] = []
    edges: list[Edge] = []
    execution: ExecutionConfig = ExecutionConfig()
    clock: Clock | None = None  # the world's time; composed, it resets the daemon's clock

    def startup_edges(self, source: Selector | None = None) -> list[Edge]:
        """Declared edges plus the `execution.supervisor` sugar edge."""
        from .supervisor import supervised_edge

        exc = self.execution
        if not exc.supervisor:
            return list(self.edges)
        sup = supervised_edge(exc.supervisor, source=source, max_retries=exc.max_retries)
        return [*self.edges, sup]

    @model_validator(mode="before")
    @classmethod
    def _absorb_execution_aliases(cls, data):
        if not isinstance(data, dict):
            from collections.abc import Mapping

            if not isinstance(data, Mapping):
                return data
            data = dict(data)
        found = {k: data.pop(k) for k in _EXEC_KEYS if k in data}
        if not found:
            return data
        exec_dict = data.get("execution", {})
        if isinstance(exec_dict, BaseModel):
            exec_dict = exec_dict.model_dump()
        elif not isinstance(exec_dict, dict):
            exec_dict = dict(exec_dict)
        for k, v in found.items():
            exec_dict.setdefault(k, v)
        data["execution"] = exec_dict
        return data

    @field_validator("jobs", mode="before")
    @classmethod
    def _coerce_jobs(cls, v):
        if not isinstance(v, list):
            return v
        out = []
        for item in v:
            if isinstance(item, str):
                out.append({"command": item})
            elif isinstance(item, ExecutionAttempt):
                out.append(item.spec)
            else:
                out.append(item)
        return out

    @field_validator("edges", mode="before")
    @classmethod
    def _coerce_edges(cls, v):
        if not isinstance(v, (list, tuple)):
            from collections.abc import Sequence

            if isinstance(v, Sequence):
                v = list(v)
            else:
                return v
        return [_coerce_edge(w) for w in v]


def dump_pipeline_snapshot(pipeline: Pipeline, path: Path):
    """Re-runnable record of the composed pipeline, in vocabulary tags."""
    from dracon import dump

    from .protocol import framing_loader

    path.write_text(dump(pipeline, loader=framing_loader()))
