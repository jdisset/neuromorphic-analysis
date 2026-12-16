"""Admission: who may change the graph, and what a change touches.

Every write passes `FireContext.fire`: resolve, review, apply, record. Applying
refuses, whole, at two choke points (the jobs a write selects, the plan it would
merge). The `Origin` says who is acting; the `Effect` is what the write touched,
kept by the ledger.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .model import Model
from .selectors import Selector, matches_selector

if TYPE_CHECKING:
    from .commands import ExecutionAttempt
    from .reactor import ActiveWatcher


class Refused(Exception):
    """A write the gate turned away, whole: nothing changed."""


class Origin(Model):
    """Who is writing, the jobs they may touch (a job is in `scope` when it
    matches every selector; no selector, no limit), and the layer of what they
    create. Edges carry the origin they were admitted under and fire with it."""

    actor: str = "user"
    scope: list[Selector] = []
    layer: str | None = None

    @classmethod
    def of(cls, job: ExecutionAttempt) -> Origin:
        """A job acting for itself."""
        return cls(actor=f"job:{job.uuid}", scope=job.spec.scope, layer=job.tags.get("_layer"))

    def check(self, jobs: Iterable[ExecutionAttempt], store=None):
        """`Refused` if any of `jobs` is out of scope."""
        out = [j for j in jobs if not all(matches_selector(j, s, store) for s in self.scope)]
        if out:
            names = ", ".join(j.name or j.uuid for j in out)
            raise Refused(f"{names} outside the scope of {self.actor}")

    def check_edges(self, edges: Iterable[ActiveWatcher]):
        """`Refused` if any edge was admitted outside this scope. Scopes only
        narrow by appending, so an edge admitted under this scope or a narrower
        one carries a scope that starts with this one."""
        n = len(self.scope)
        out = [aw.label for aw in edges if (aw.spec.origin or Origin()).scope[:n] != self.scope]
        if out:
            raise Refused(f"edges {', '.join(out)} outside the scope of {self.actor}")


@dataclass
class Effect:
    """One write's identity and what it touched: jobs created, edges created or
    removed, jobs affected."""

    id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    created: list[str] = field(default_factory=list)
    edges: list[str] = field(default_factory=list)
    affected: list[str] = field(default_factory=list)
