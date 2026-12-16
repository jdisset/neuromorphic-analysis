"""Selector -- the one way to reference sets of jobs."""

from __future__ import annotations

from dracon import RawExpression
from pydantic import model_validator

from .model import Model, Runtime
from .status import JobStatus


class Selector(Model):
    jobs: list[Runtime] = []
    groups: list[Runtime] = []
    tags: dict[str, Runtime | None] = {}  # None value = key present, any value
    status_in: list[JobStatus] = []
    meta: dict[str, Runtime] = {}

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, v):
        if isinstance(v, str):
            is_raw = isinstance(v, RawExpression)
            if v.startswith("group:"):
                name = v[6:]
                if not name:
                    raise ValueError("selector 'group:' requires a group name")
                return {"groups": [RawExpression(name) if is_raw else name]}
            if v.startswith("tag:"):
                body = v[4:]
                if not body:
                    raise ValueError("selector 'tag:' requires a tag key (or key=value)")
                if "=" in body:
                    k, val = body.split("=", 1)
                    if not k:
                        raise ValueError("selector 'tag:' requires a non-empty tag key")
                    return {"tags": {k: RawExpression(val) if is_raw else val}}
                return {"tags": {body: None}}
            return {"jobs": [v]}
        return v


def matches_selector(cmd, selector: Selector, store=None) -> bool:
    # a job ref (name, or its first attempt's uuid) covers every attempt of the lineage
    refs = (cmd.uuid, cmd.name, cmd.tags.get("_lineage"))
    if selector.jobs and not any(r in refs for r in selector.jobs):
        return False
    if selector.groups and (cmd.group or "") not in selector.groups:
        return False
    if selector.tags:
        for k, v in selector.tags.items():
            if k not in cmd.tags or (v is not None and cmd.tags[k] != v):
                return False
    if selector.status_in and cmd.get_status() not in selector.status_in:
        return False
    if selector.meta and store and cmd.uuid:
        stored = store.meta_get(cmd.uuid)
        for k, v in selector.meta.items():
            if stored.get(k) != v:
                return False
    return True
