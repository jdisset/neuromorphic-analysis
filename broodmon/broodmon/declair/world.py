"""Broodmon as a declair_core WorldAdapter: event-sourced cache with zero polling."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress

from declair_core.run_configs import WorldRunConfig
from declair_core.world import WorldEvent
from pydantic import BaseModel, TypeAdapter

from ..client import BroodmonClient
from ..clock import Clock
from ..events import ChannelPostEvent, ClockEvent, OperationEvent, OutputEvent, StatusEvent
from ..operations import Operation
from ..projections import JobSnapshot
from ..status import TERMINAL_STATUSES

TERMINAL = {s.value for s in TERMINAL_STATUSES}
_OP_ADAPTER = TypeAdapter(Operation)


class Line(BaseModel):
    seq: int  # byte offset in the archive
    t: float  # arrival time
    text: str


class JobCell(BaseModel):
    """One job as the job table has it: its state, the tail of its output, and once it ends its digest."""

    uuid: str
    status: str
    exit_code: int | None = None
    started_at: float | None = None
    finished_at: float | None = None
    group: str | None = None
    tags: dict[str, str] = {}
    size: int = 0  # bytes read so far
    lines: list[Line] = []
    digest: list[Line] | None = None  # drawn from the whole output once the job has ended
    partial: bytes = b""  # unterminated trailing bytes held back until newline


def split_lines(
    data: bytes, *, start: int, t: float, mid_line: bool = False
) -> tuple[list[Line], bytes]:
    """Complete lines of `data` (read from archive offset `start`), and the unterminated rest."""
    *complete, partial = data.split(b"\n")
    lines, seq = [], start
    for i, raw in enumerate(complete):
        if not (mid_line and i == 0):
            lines.append(Line(seq=seq, t=t, text=raw.decode(errors="replace")))
        seq += len(raw) + 1
    return lines, partial


# an ended job's whole output -> the lines that say how it went. Awaited off the event fold, so it
# may be a model call
Digest = Callable[[list[Line]], Awaitable[list[Line]]]


class BroodmonWorld:
    """Event-sourced Broodmon cache implementing `declair_core.world.WorldAdapter`."""

    def __init__(
        self,
        client_or_daemon: BroodmonClient | str,
        *,
        max_lines: int = 200,
        tail_bytes: int = 16_000,
        coalesce_s: float = 0.2,
        socket_dir: str = "/tmp",
        dispatch_handler: Callable[[BroodmonClient, object], Awaitable[None]] | None = None,
        channels: list[str] | None = None,
        digest: Digest | None = None,
    ):
        if isinstance(client_or_daemon, str):
            self.client = BroodmonClient(client_or_daemon, socket_dir=socket_dir)
            self._owns_client = True
        else:
            self.client = client_or_daemon
            self._owns_client = False
        self.max_lines = max_lines
        self.tail_bytes = tail_bytes
        self.coalesce_s = coalesce_s
        self.dispatch_handler = dispatch_handler
        self.digest = digest
        self._channels = set(channels) if channels is not None else None
        self.clock = Clock()  # the daemon's: the time its world runs on, read at open and followed
        self.cells: dict[str, JobCell] = {}
        self.names: dict[str, str] = {}  # uuid -> job name
        self.channels: dict[str, list[dict]] = {ch: [] for ch in (channels or ())}
        self.held: dict[int, dict] = {}
        self.touched: asyncio.Queue[str] = asyncio.Queue()
        self._listeners: list[Callable[[str], None]] = []
        self._asked: set[str] = set()  # uuids of ended jobs whose digest is drawn or on its way
        self._to_digest: asyncio.Queue[str] = asyncio.Queue()
        self._stream_cm = None
        self._tasks: list[asyncio.Task[None]] = []

    async def open(self):
        if not self.client.is_connected:
            await self.client.connect()
        self.clock = await self.client.get_clock()
        self._stream_cm = self.client.event_stream(
            events=["status", "output", "channel_post", "operation", "clock"]
        )
        stream = await self._stream_cm.__aenter__()
        self._tasks = [
            asyncio.create_task(self._fold(stream)),
            asyncio.create_task(self._draw_digests()),
        ]
        for job in await self.client.list_jobs():
            await self._adopt(job, found_at_open=True)
        for ch in sorted(self.channels):
            await self._backlog(ch)

    async def _backlog(self, ch: str):
        msgs = await self.client.channel_inbox(ch, limit=self.max_lines)
        self.channels[ch] = [
            {"seq": m.seq, "sender": m.sender, "body": m.body, "msg_type": m.msg_type, "ts": m.ts}
            for m in msgs
        ][-self.max_lines :]

    async def track(self, ch: str):
        """Follow a channel from now on, starting from what it already holds."""
        if self._channels is not None:
            self._channels.add(ch)
        if ch not in self.channels:
            await self._backlog(ch)
            self._touch(f"channels.{ch}")

    async def close(self):
        for task in self._tasks:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        self._tasks = []
        if self._stream_cm is not None:
            await self._stream_cm.__aexit__(None, None, None)
            self._stream_cm = None
        if self._owns_client and self.client.is_connected:
            await self.client.close()

    async def snapshot(self) -> dict:
        return {
            "jobs": {
                name: cell.model_dump(exclude={"partial"}) for name, cell in self.cells.items()
            },
            "channels": {ch: list(msgs) for ch, msgs in self.channels.items()},
            "held": dict(self.held),
        }

    def subscribe(self) -> AsyncIterator[WorldEvent]:
        return self._events()

    def on_change(self, listener: Callable[[str], None]):
        """Call `listener` with each key the world touches: `jobs.<name>`, `channels.<ch>`, `held`.

        `subscribe` is the one stream a declair graph reads; any number of listeners can be told here."""
        self._listeners.append(listener)

    def _touch(self, key: str):
        self.touched.put_nowait(key)
        for listener in self._listeners:
            listener(key)

    async def dispatch(self, command: WorldRunConfig | object):
        if self.dispatch_handler is not None:
            await self.dispatch_handler(self.client, command)
            return
        payload = command.payload if isinstance(command, WorldRunConfig) else command
        if isinstance(payload, dict) and "trigger" in payload and "type" not in payload:
            payload = payload["trigger"]
        op = _OP_ADAPTER.validate_python(payload)
        await self.client.fire(op)

    async def follow(self, uuid: str):
        """Cache a job now rather than on its first event, so one just submitted is seen at once."""
        if key := await self._adopt(await self.client.get_status(uuid)):
            self._touch(key)

    def want_digest(self, name: str) -> bool:
        """Have an ended job's digest drawn, unless it is drawn or on its way; True if this sent it.

        A job seen to end is digested without asking. One found ended when the world opened is
        digested only when asked, so opening on a long-lived daemon reads none of the old outputs."""
        cell = self.cells[name]
        if self.digest is None or cell.status not in TERMINAL or cell.uuid in self._asked:
            return False
        self._asked.add(cell.uuid)
        self._to_digest.put_nowait(cell.uuid)
        return True

    async def _adopt(self, job: JobSnapshot, *, found_at_open: bool = False) -> str | None:
        if job.uuid in self.names:
            return None
        name = job.name or job.uuid[:8]
        start = max(0, job.output_size - self.tail_bytes)
        status = job.status.value if found_at_open else ""
        cell = JobCell(
            uuid=job.uuid, status=status, group=job.group, tags=dict(job.tags), size=start
        )
        self.cells[name], self.names[job.uuid] = cell, name
        key = self._settle(cell, job)
        await self._read(cell, mid_line=start > 0)
        return key

    def _settle(self, cell: JobCell, job: JobSnapshot) -> str | None:
        """The cell takes its state from the job table, never from the event that announced the change.

        Returns the key to touch, or None for a job seen to end while its digest is drawn: the digest
        touches it, so whoever that wakes reads the end and the digest together."""
        ending = job.status.value in TERMINAL and cell.status not in TERMINAL
        cell.status, cell.exit_code = job.status.value, job.exit_code
        cell.started_at, cell.finished_at = job.started_at, job.finished_at
        name = self.names[job.uuid]
        return None if ending and self.want_digest(name) else f"jobs.{name}"

    async def _draw_digests(self):
        """Digests are drawn one at a time from a job's whole output, off the event fold so that no
        large output holds up the events behind it. An error printed long before the end is past the
        tail a cell keeps, and still in its digest."""
        while True:
            uuid = await self._to_digest.get()
            data, _ = await self.client.get_output(uuid)
            now = time.time()
            lines, rest = split_lines(data, start=0, t=now)
            if rest:  # the last line, unterminated
                lines.append(
                    Line(seq=len(data) - len(rest), t=now, text=rest.decode(errors="replace"))
                )
            assert self.digest is not None
            name = self.names[uuid]
            self.cells[name].digest = await self.digest(lines)
            self._touch(f"jobs.{name}")

    async def _read(self, cell: JobCell, mid_line: bool = False):
        data, end = await self.client.get_output(cell.uuid, from_offset=cell.size)
        if not data:
            return
        lines, partial = split_lines(
            cell.partial + data,
            start=cell.size - len(cell.partial),
            t=time.time(),
            mid_line=mid_line,
        )
        cell.lines = (cell.lines + lines)[-self.max_lines :]
        cell.partial, cell.size = partial, end

    async def _apply(self, event: object) -> str | None:
        match event:
            case StatusEvent(uuid=uuid) if uuid in self.names:
                cell = self.cells[self.names[uuid]]
                key = self._settle(cell, await self.client.get_status(uuid))
                await self._read(cell)
                return key
            case StatusEvent(uuid=uuid):
                return await self._adopt(await self.client.get_status(uuid))
            case OutputEvent(uuid=uuid) if uuid in self.names:
                await self._read(self.cells[self.names[uuid]])
                return f"jobs.{self.names[uuid]}"
            case ChannelPostEvent(channel=ch, seq=seq, sender=sender, body=body, msg_type=mt, ts=ts):
                if self._channels is not None and ch not in self._channels:
                    return None
                entry = {"seq": seq, "sender": sender, "body": body, "msg_type": mt, "ts": ts}
                bucket = self.channels.setdefault(ch, [])
                bucket.append(entry)
                if len(bucket) > self.max_lines:
                    del bucket[: len(bucket) - self.max_lines]
                return f"channels.{ch}"
            case ClockEvent(clock=clock):  # read afresh by whoever tells the time; nothing to touch
                self.clock = clock
                return None
            case OperationEvent(status="held", seq=seq):
                self.held[seq] = event.model_dump()
                return "held"
            case OperationEvent(parent=parent, type=op_type, status=op_status) if parent and (
                op_type in ("approve", "deny") or op_status == "expired"
            ):
                removed = [k for k, v in self.held.items() if v.get("id") == parent]
                for k in removed:
                    del self.held[k]
                return "held" if removed else None
            case _:
                return None

    async def _fold(self, stream: AsyncIterator[object]):
        async for event in stream:
            if touched := await self._apply(event):
                self._touch(touched)

    async def _events(self) -> AsyncIterator[WorldEvent]:
        while True:
            keys = {await self.touched.get()}
            await asyncio.sleep(self.coalesce_s)
            while not self.touched.empty():
                keys.add(self.touched.get_nowait())
            yield WorldEvent(event_type="broodmon", affected_keys=sorted(keys))
