"""BroodmonRunner for declair_core: memoized pool jobs waited via events (zero polling)."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
from pathlib import Path
from typing import Any

from declair_core.run import BaseRunner, RunContext, RunnerInterface
from declair_core.spec.models import NodeSpec

from ..client import BroodmonClient
from ..operations import Cmd


class MemoizedJobs:
    """Runs commands as memoized Broodmon jobs on a pool using event-driven completion."""

    def __init__(
        self,
        client: BroodmonClient,
        cache: Path,
        pool: str = "compaction",
        priority: int = -10,
        group: str = "organism",
        cwd: Path | None = None,
    ):
        self.client = client
        self.cache = cache
        self.pool = pool
        self.priority = priority
        self.group = group
        self.cwd = cwd  # where the jobs run; None: the daemon's own directory
        self.cache.mkdir(parents=True, exist_ok=True)
        self.inflight: dict[str, asyncio.Task[str]] = {}

    @classmethod
    async def create(
        cls,
        client: BroodmonClient,
        cache: Path,
        pool: str = "compaction",
        slots: int = 4,
        priority: int = -10,
        group: str = "organism",
    ) -> MemoizedJobs:
        await client.set_resource(pool, slots)
        return cls(client, cache, pool=pool, priority=priority, group=group)

    async def run(
        self,
        cmd: Cmd,
        stdin: str = "",
        env: dict[str, str] | None = None,
        label: str = "organism",
    ) -> str:
        key = hashlib.sha256(f"{cmd.to_shell()}\0{stdin}".encode()).hexdigest()
        cached = self.cache / key
        if cached.exists():
            return cached.read_text()
        if key not in self.inflight:
            self.inflight[key] = asyncio.create_task(
                self._submit(f"{label}-{key[:12]}", cmd, stdin, dict(env or {}))
            )
        try:
            out = await self.inflight[key]
        finally:
            self.inflight.pop(key, None)
        cached.write_text(out)
        return out

    async def _submit(self, name: str, cmd: Cmd, stdin: str, env: dict[str, str]) -> str:
        uuid = await self.client.submit(
            cmd.to_shell(),
            name=name,
            group=self.group,
            stdin_text=stdin,
            env=env,
            cwd=str(self.cwd) if self.cwd else None,
            pty=False,
            priority=self.priority,
            resources={self.pool: 1},
        )
        try:
            snap = await self.client.wait_job(uuid)
        except asyncio.CancelledError:  # nobody waits for it any more: it must not keep its slot
            await asyncio.shield(self.client.kill(uuid))
            raise
        out = await self._output(uuid)
        if snap.status.value != "success":
            raise RuntimeError(f"{cmd.bin} job {uuid} {snap.status.value}: {out[-500:]}")
        return out

    async def _output(self, uuid: str) -> str:
        chunks, offset = [], 0
        while True:
            data, offset = await self.client.get_output(uuid, from_offset=offset)
            if not data:
                return b"".join(chunks).decode(errors="replace")
            chunks.append(data)


class BroodmonRunner(BaseRunner):
    """Runs `at: broodmon` derives, passing `context` to returned callables when present."""

    name = "broodmon"
    runner_interface = RunnerInterface(
        external_effects=True, docs="Runs the derive's work as broodmon jobs."
    )

    def __init__(self, context: Any):
        super().__init__()
        self.context = context

    async def _invoke(self, node: NodeSpec, inputs: dict[str, Any], ctx: RunContext) -> Any:
        assert node.run is not None
        work = node.run.fn(**inputs)
        if callable(work):
            work = work(self.context)
        if inspect.isawaitable(work):
            return await work
        return work
