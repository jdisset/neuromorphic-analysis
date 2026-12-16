"""Resource-based scheduling: priority-ordered gates with reservation."""

from __future__ import annotations

import asyncio
import threading
import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from .hosts import Host
from .model import Model

if TYPE_CHECKING:
    from .commands import Job


@dataclass
class _Waiter:
    priority: float
    demand: dict[str, float]
    future: asyncio.Future[None]
    uuid: str


class ResourceHold(Model):
    """A pool granting `capacity` until `until` (epoch seconds), then its `base` again."""

    capacity: float
    base: float
    until: float


def _fits(demand: dict[str, float], available: dict[str, float]) -> bool:
    return all(available.get(k, 0) >= v for k, v in demand.items())


class ResourceGate:
    """Named resource pools, granted by priority. Lower-priority jobs fill in
    around a waiting higher-priority one only with capacity it can't use yet,
    so a stream of small jobs never starves a big one. Thread-safe: capacity
    may change from any thread; waiters are woken on their own loop."""

    def __init__(self, capacities: dict[str, float]):
        self._capacities = dict(capacities)  # the bases, which demands are judged against
        self._holds: dict[str, float] = {}  # what a held pool grants instead
        self._available = dict(capacities)
        self._waiters: list[_Waiter] = []
        self._held: dict[str, dict[str, float]] = {}
        self._lock = threading.Lock()

    def _grant(self, uuid: str, demand: dict[str, float]):
        for k, v in demand.items():
            self._available[k] -= v
        self._held[uuid] = demand

    def _schedule(self):
        """Grant in priority order. A waiter that doesn't fit reserves what it
        needs: nothing behind it may take capacity it is waiting on."""
        self._waiters.sort(key=lambda w: -w.priority)
        free = dict(self._available)
        for w in list(self._waiters):
            if w.future.done():  # cancelled while waiting
                self._waiters.remove(w)
            elif _fits(w.demand, free):
                self._waiters.remove(w)
                self._grant(w.uuid, w.demand)
                for k, v in w.demand.items():
                    free[k] -= v
                w.future.get_loop().call_soon_threadsafe(_resolve, w.future)
            else:
                for k, v in w.demand.items():
                    free[k] = free.get(k, 0) - v

    async def acquire(self, demand: dict[str, float], priority: float, uuid: str):
        with self._lock:
            if not self._waiters and _fits(demand, self._available):
                self._grant(uuid, demand)
                return
            w = _Waiter(priority, demand, asyncio.get_running_loop().create_future(), uuid)
            self._waiters.append(w)
            self._schedule()
        try:
            await w.future
        except asyncio.CancelledError:
            with self._lock:
                self._release(uuid)  # a grant racing the cancel goes back too
                if w in self._waiters:
                    self._waiters.remove(w)
                self._schedule()
            raise

    def _release(self, uuid: str):
        for k, v in self._held.pop(uuid, {}).items():
            self._available[k] += v

    async def release(self, uuid: str):
        with self._lock:
            self._release(uuid)
            self._schedule()

    def _granting(self, name: str) -> float:
        return self._holds.get(name, self._capacities.get(name, 0.0))

    def set_capacity(self, name: str, base: float, hold: float | None = None):
        """A pool's base, and what it grants meanwhile when held: a closed pool
        queues demands instead of capping them."""
        with self._lock:
            old = self._granting(name)
            self._capacities[name] = base
            if hold is None:
                self._holds.pop(name, None)
            else:
                self._holds[name] = hold
            self._available[name] = self._available.get(name, 0.0) + self._granting(name) - old
            self._schedule()

    @property
    def capacities(self) -> dict[str, float]:
        return dict(self._capacities)

    @property
    def usage(self) -> dict[str, tuple[float, float]]:
        """Returns {resource: (used, total)}."""
        with self._lock:
            return {
                k: (self._granting(k) - self._available[k], self._granting(k))
                for k in self._capacities
            }


def _resolve(future: asyncio.Future[None]):
    if not future.done():
        future.set_result(None)


class ResourceOvercommit(Exception):
    def __init__(self, job_name: str | None, resource: str, demanded: float, capacity: float):
        self.job_name = job_name
        self.resource = resource
        self.demanded = demanded
        self.capacity = capacity
        super().__init__(
            f"job {job_name!r}: {resource}={demanded} exceeds pool capacity {capacity}"
        )


def resolve_demand(
    job: Job,
    capacities: dict[str, float],
    default_cost: dict[str, float],
    overcommit: Literal["cap", "error"] = "cap",
) -> dict[str, float]:
    """Merge default_cost with job.resources, cap overcommits, warn on unknowns."""
    raw = {**default_cost, **job.resources}
    resolved: dict[str, float] = {}
    for k, v in raw.items():
        cap = capacities.get(k)
        if cap is None:
            warnings.warn(
                f"job {job.name!r}: resource {k!r} not in pool, ignoring",
                stacklevel=2,
            )
            continue
        if v > cap:
            if overcommit == "error":
                raise ResourceOvercommit(job.name, k, v, cap)
            warnings.warn(
                f"job {job.name!r}: {k}={v} exceeds pool {cap}, capping to {cap}",
                stacklevel=2,
            )
            v = cap
        if v > 0:
            resolved[k] = v
    return resolved


class HostScheduler:
    """Routes jobs to per-host resource gates."""

    def __init__(
        self,
        hosts: dict[str, Host],
        default_cost: dict[str, float] | None = None,
        overcommit: Literal["cap", "error"] = "cap",
    ):
        self._hosts: dict[str, Host] = {}
        self._gates: dict[str, ResourceGate] = {}
        self._default_cost = dict(default_cost or {})
        self._overcommit: Literal["cap", "error"] = overcommit
        self.add_hosts(hosts)

    def add_hosts(self, hosts: dict[str, Host]):
        """Hosts join, or replace their namesakes; a resource gate already in use is kept."""
        self._hosts.update(hosts)
        for name, h in hosts.items():
            if h.resources and name not in self._gates:
                self._gates[name] = ResourceGate(h.resources)

    def resolve_host(self, demand: dict[str, float], host: str | None) -> str:
        if host:
            if host not in self._hosts:
                raise KeyError(f"unknown host {host!r}; declared: {sorted(self._hosts)}")
            return host
        for name, gate in self._gates.items():
            if name == "local":
                continue
            if _fits(demand, gate.capacities):
                return name
        return "local"

    def get_host(self, name: str) -> Host:
        return self._hosts.get(name, Host())

    def resolve_demand_for(self, job: Job, host_name: str) -> dict[str, float]:
        gate = self._gates.get(host_name)
        if gate is None:
            return {}
        return resolve_demand(job, gate.capacities, self._default_cost, self._overcommit)

    async def acquire(
        self,
        demand: dict[str, float],
        priority: float,
        uuid: str,
        host_name: str,
    ):
        gate = self._gates.get(host_name)
        if gate is not None:
            await gate.acquire(demand, priority, uuid)

    async def release(self, uuid: str, host_name: str):
        gate = self._gates.get(host_name)
        if gate is not None:
            await gate.release(uuid)

    @property
    def usage(self) -> dict[str, tuple[float, float]]:
        gate = self._gates.get("local")
        return gate.usage if gate is not None else {}
