"""Async Python client for the broodmon daemon."""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, TypeVar

from pydantic import BaseModel

from .edges import Edge
from .events import OperationEvent, OutputEvent, RuntimeEvent
from .resources import ResourceHold
from .selectors import Selector
from .status import DONE_STATUSES
from .operations import (
    ApproveOperation,
    CloneOperation,
    ComposeOperation,
    DenyOperation,
    InteractOperation,
    KillOperation,
    MetaOperation,
    PauseOperation,
    PopOperation,
    PostOperation,
    ResumeOperation,
    RetractOperation,
    SetResourceOperation,
    SubmitOperation,
)
from .pipeline import Pipeline
from .clock import Clock
from .protocol import (
    SOCKET_DIR,
    AttachMode,
    AttachRequest,
    AttachResponse,
    ChannelMessage,
    CountResponse,
    ErrorResponse,
    FetchOutputRequest,
    FetchOutputResponse,
    GetQueueStateRequest,
    GetClockRequest,
    EndWorkRequest,
    CheckHostRequest,
    CheckHostResponse,
    ClockResponse,
    GetResourcesRequest,
    ExplainRequest,
    GroupSummaryRequest,
    GroupSummaryResponse,
    HeldResponse,
    HelloRequest,
    HistoryRequest,
    HistoryResponse,
    InboxRequest,
    InboxResponse,
    InteractResponse,
    JobSnapshot,
    ListRequest,
    ListResponse,
    MailboxMessage,
    MetaGetRequest,
    MetaResponse,
    OkResponse,
    PostResponse,
    QueueStateResponse,
    ResizeRequest,
    ResourcesResponse,
    ScheduledJobSummary,
    ScheduleListRequest,
    ScheduleListResponse,
    ShutdownRequest,
    StatusEvent,
    StatusRequest,
    StatusResponse,
    SubmitResponse,
    SubscribeRequest,
    WatcherDetail,
    WatcherListRequest,
    WatcherListResponse,
    WatcherReconcileRequest,
    WatcherShowRequest,
    WatcherShowResponse,
    WatcherSummary,
    WIRE_LIMIT,
    decode_bytes,
    read_message,
    serialize,
    socket_path,
)

R = TypeVar("R", bound=BaseModel)
log = logging.getLogger(__name__)

if TYPE_CHECKING:
    from .daemon import DaemonServer


def _publish_intent(path: Path, data: bytes) -> bool:
    """Atomically claim `path` with `data`; False if an identical intent already existed."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(tmp, path)
            except FileExistsError:
                if path.read_bytes() != data:
                    raise ValueError("assignment ID was previously used for a different request")
                return False
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            return True
        finally:
            tmp.unlink(missing_ok=True)


class BroodmonClient:
    def __init__(self, name: str = "default", socket_dir: str = SOCKET_DIR, *, owner_key: str = ""):
        self.name = name
        self._owner_key = owner_key
        self._socket_dir = socket_dir
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._wire_lock = asyncio.Lock()

    @property
    def is_connected(self) -> bool:
        return self._writer is not None

    async def connect(self):
        path = socket_path(self.name, base_dir=self._socket_dir)
        self._reader, self._writer = await asyncio.open_unix_connection(path, limit=WIRE_LIMIT)
        job = os.environ.get("BROODMON_JOB_UUID")
        if job and os.environ.get("BROODMON_DAEMON") == self.name:  # inside one of its jobs
            await self._call(HelloRequest(job=job), OkResponse)

    async def close(self):
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
            self._writer = None
            self._reader = None

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, *exc: object):
        await self.close()

    async def fire(self, op: BaseModel) -> BaseModel:
        """Send any Operation over the wire and return the typed response."""
        return await self._send(op)

    async def _send(self, req: BaseModel) -> BaseModel:
        if not self._reader or not self._writer:
            raise RuntimeError("not connected")
        async with self._wire_lock:
            self._writer.write(serialize(req))
            await self._writer.drain()
            resp = await read_message(self._reader)
        if resp is None:
            raise ConnectionError("daemon closed connection")
        if isinstance(resp, ErrorResponse):
            raise RuntimeError(resp.error)
        if isinstance(resp, HeldResponse):
            raise RuntimeError(f"held for review as #{resp.seq}: broodmon approve {resp.seq}")
        return resp

    async def _call(self, req: BaseModel, expect: type[R]) -> R:
        resp = await self._send(req)
        if not isinstance(resp, expect):
            raise RuntimeError(f"unexpected {type(resp).__name__}, wanted {expect.__name__}")
        return resp

    async def submit(
        self, command: str, replace: bool = False, layer: str | None = None, **spec: object
    ) -> str:
        """Submit one job; `spec` holds Job fields (plus `schedule`), None means unset."""
        fields = {"run": command, **{k: v for k, v in spec.items() if v is not None}}
        op = SubmitOperation(spec=fields, replace=replace, layer=layer)
        resp = await self._call(op, SubmitResponse)
        return resp.uuid

    async def list_jobs(
        self,
        group: str | None = None,
        tag: str | None = None,
        selector: object | None = None,
    ) -> list[JobSnapshot]:
        resp = await self._call(ListRequest(group=group, tag=tag, selector=selector), ListResponse)
        return resp.jobs

    async def get_status(self, uuid: str) -> JobSnapshot:
        resp = await self._call(StatusRequest(uuid=uuid), StatusResponse)
        return resp.jobs[0]

    async def kill(self, uuid: str):
        await self._send(KillOperation(job=uuid))

    async def get_output(
        self, uuid: str, from_offset: int = 0, max_bytes: int = 0
    ) -> tuple[bytes, int]:
        resp = await self._call(
            FetchOutputRequest(uuid=uuid, from_offset=from_offset, max_bytes=max_bytes),
            FetchOutputResponse,
        )
        return decode_bytes(resp.data), resp.offset

    async def get_timed_output(
        self, uuid: str, from_offset: int = 0, max_bytes: int = 0
    ) -> tuple[bytes, int, list[tuple[int, float]]]:
        """Like `get_output`, plus (offset, arrival time) for each chunk of the range."""
        resp = await self._call(
            FetchOutputRequest(uuid=uuid, from_offset=from_offset, max_bytes=max_bytes, times=True),
            FetchOutputResponse,
        )
        return decode_bytes(resp.data), resp.offset, [tuple(x) for x in resp.times or []]

    async def interact(
        self,
        job: str,
        until: object | None = None,
        input: str | None = None,
        keypress: str | None = None,
        timeout: float = 120,
        enter: bool = True,
        confirm_paste: bool = True,
        confirm_delay: float = 1.0,
    ) -> tuple[bytes, int, dict | None]:
        """Send input and/or wait for a condition.

        Returns (delta_bytes, end_offset, match_info).
        match_info is the WaitResult dict when ``until`` was used.
        """
        op = InteractOperation(
            job=job,
            until=until,
            input=input,
            keypress=keypress,
            timeout=timeout,
            enter=enter,
            confirm_paste=confirm_paste,
            confirm_delay=confirm_delay,
        )
        resp = await self._call(op, InteractResponse)
        return decode_bytes(resp.data), resp.offset, resp.match_info

    # -- mailbox --

    async def post(self, job: str, body: str, **kwargs: object) -> int:
        kwargs.setdefault("from_name", "cli")
        resp = await self._call(PostOperation(job=job, body=body, **kwargs), PostResponse)  # type: ignore[arg-type]
        if resp.message_id is None:
            raise RuntimeError("daemon did not return message_id")
        return resp.message_id

    async def post_group(self, group: str, body: str, **kwargs: object) -> list[int]:
        kwargs.setdefault("from_name", "cli")
        resp = await self._call(PostOperation(group=group, body=body, **kwargs), PostResponse)  # type: ignore[arg-type]
        return resp.message_ids or []

    async def inbox(
        self,
        job: str,
        *,
        unread_only: bool = False,
        mark_read: bool = False,
        msg_type: str | None = None,
        since: float | None = None,
        limit: int = 100,
    ) -> list[MailboxMessage]:
        resp = await self._call(
            InboxRequest(
                job=job,
                unread_only=unread_only,
                mark_read=mark_read,
                msg_type=msg_type,
                since=since,
                limit=limit,
            ),
            InboxResponse,
        )
        return resp.messages

    # -- channels --

    async def channel_post(self, channel: str, body: str, **kwargs: object) -> int:
        kwargs.setdefault("from_name", "cli")
        op = PostOperation(channel=channel, body=body, **kwargs)  # type: ignore[arg-type]
        resp = await self._call(op, PostResponse)
        if resp.message_id is None:
            raise RuntimeError("daemon did not return message_id")
        return resp.message_id

    async def channel_inbox(
        self,
        channel: str,
        *,
        since_seq: int = 0,
        msg_type: str | None = None,
        limit: int = 100,
    ) -> list[ChannelMessage]:
        resp = await self._call(
            InboxRequest(channel=channel, since_seq=since_seq, msg_type=msg_type, limit=limit),
            InboxResponse,
        )
        return resp.channel_messages

    # -- job metadata --

    async def meta_set(self, job: str, values: dict[str, str]):
        await self._send(MetaOperation(job=job, values=values))

    async def meta_get(self, job: str, key: str | None = None) -> dict[str, str]:
        resp = await self._call(MetaGetRequest(job=job, key=key), MetaResponse)
        return resp.meta

    async def approve(self, seq: int):
        await self._send(ApproveOperation(seq=seq))

    async def deny(self, seq: int):
        await self._send(DenyOperation(seq=seq))

    async def pop(self, layer: str) -> list[JobSnapshot]:
        """Cancel the layer's live jobs and retract its edges; returns the jobs."""
        return (await self._call(PopOperation(layer=layer), ListResponse)).jobs

    async def history(
        self, job: str | None = None, layer: str | None = None, limit: int = 50
    ) -> list[OperationEvent]:
        req = HistoryRequest(job=job, layer=layer, limit=limit)
        return (await self._call(req, HistoryResponse)).operations

    async def explain(self, job: str) -> list[OperationEvent]:
        return (await self._call(ExplainRequest(job=job), HistoryResponse)).operations

    async def meta_delete(self, job: str, key: str):
        await self._send(MetaOperation(job=job, delete_keys=[key]))

    async def compose(
        self, spec: Pipeline | dict, replace: bool = False, layer: str | None = None
    ) -> list[str]:
        """The new jobs' uuids; what the compose created, kept or did not apply is logged."""
        op = ComposeOperation(spec=spec, replace=replace, layer=layer)
        resp = await self._call(op, ListResponse)
        for note in resp.notes:
            log.warning("compose: %s", note)
        return [j.uuid for j in resp.jobs]

    async def shutdown(self):
        await self._send(ShutdownRequest())

    async def schedule_list(self) -> list[ScheduledJobSummary]:
        resp = await self._call(ScheduleListRequest(), ScheduleListResponse)
        return resp.scheduled_jobs

    async def schedule_cancel(self, schedule_id: str):
        await self._send(RetractOperation(edges=[schedule_id]))

    # -- watchers --

    async def watcher_add(self, spec: Edge | dict) -> str:
        resp = await self._call(ComposeOperation(spec={"edges": [spec]}), ListResponse)
        return resp.edges[0]

    async def watcher_list(self) -> list[WatcherSummary]:
        resp = await self._call(WatcherListRequest(), WatcherListResponse)
        return resp.watchers

    async def watcher_show(self, watcher_id: str) -> WatcherDetail:
        resp = await self._call(WatcherShowRequest(uuid=watcher_id), WatcherShowResponse)
        return resp.watcher

    async def watcher_remove(self, watcher_id: str):
        await self._send(RetractOperation(edges=[watcher_id]))

    async def watcher_reconcile(self, watcher_id: str):
        await self._send(WatcherReconcileRequest(uuid=watcher_id))

    async def pause(self, uuid: str | None = None):
        await self._send(PauseOperation(job=uuid))

    async def resume(self, uuid: str | None = None):
        await self._send(ResumeOperation(job=uuid))

    async def kill_group(self, group: str) -> int:
        resp = await self._call(KillOperation(group=group), CountResponse)
        return resp.total

    async def pause_group(self, group: str) -> int:
        resp = await self._call(PauseOperation(group=group), CountResponse)
        return resp.total

    async def resume_group(self, group: str) -> int:
        resp = await self._call(ResumeOperation(group=group), CountResponse)
        return resp.total

    async def group_summary(self, group: str) -> dict:
        resp = await self._call(GroupSummaryRequest(group=group), GroupSummaryResponse)
        return resp.model_dump(exclude_none=True)

    async def set_pool_size(self, n: int) -> None:
        await self.set_resource("slots", n)

    async def set_resource(
        self, name: str, capacity: float, until: float | str | None = None
    ) -> None:
        """For good (the pool's base), or held until a time / for a duration."""
        await self._send(SetResourceOperation(name=name, capacity=capacity, until=until))

    async def get_resources(self) -> dict[str, tuple[float, float]]:
        resp = await self._call(GetResourcesRequest(), ResourcesResponse)
        return {k: (v[0], v[1]) for k, v in resp.usage.items()}

    async def get_holds(self) -> dict[str, ResourceHold]:
        return (await self._call(GetResourcesRequest(), ResourcesResponse)).holds

    async def end_work(self):
        """End writes and drain jobs while keeping the daemon available for inspection."""
        await self._call(EndWorkRequest(owner_key=self._owner_key), OkResponse)

    async def check_host(self, host: str, command: str, *, cwd: str | None = None, timeout: float = 60.0) -> bool:
        """Whether `command` exits 0 on a host within `timeout` seconds, on the current clock, without publishing a job
        or firing its watchers. Only the daemon's owner may ask: a job is refused."""
        request = CheckHostRequest(host=host, command=command, cwd=cwd, timeout=timeout, owner_key=self._owner_key)
        return (await self._call(request, CheckHostResponse)).holds

    async def get_clock(self) -> Clock:
        """The daemon's clock: the time its world runs on."""
        return (await self._call(GetClockRequest(), ClockResponse)).clock

    async def get_queue_state(self) -> dict:
        qs = await self._call(GetQueueStateRequest(), QueueStateResponse)
        return {
            "n_parallel": qs.n_parallel,
            "is_paused": qs.is_paused,
            "all_done": qs.all_done,
            "total": qs.total,
        }

    async def clone_and_resubmit(self, uuid: str) -> str:
        resp = await self._call(CloneOperation(job=uuid), SubmitResponse)
        return resp.uuid

    async def resize_pty(self, uuid: str, cols: int, rows: int) -> None:
        await self._send(ResizeRequest(uuid=uuid, cols=cols, rows=rows))

    async def attach(
        self, uuid: str, mode: AttachMode = AttachMode.INTERACTIVE, tail_bytes: int = 0
    ) -> AttachResponse:
        return await self._call(
            AttachRequest(uuid=uuid, mode=mode, tail_bytes=tail_bytes), AttachResponse
        )

    @asynccontextmanager
    async def event_stream(
        self, events: list[str] | None = None
    ) -> AsyncIterator[AsyncIterator[RuntimeEvent]]:
        """Open an event subscription before reading state so no transitions fall in between."""
        path = socket_path(self.name, base_dir=self._socket_dir)
        reader, writer = await asyncio.open_unix_connection(path, limit=WIRE_LIMIT)
        try:
            writer.write(serialize(SubscribeRequest(events=events or [])))
            await writer.drain()

            async def _iter() -> AsyncIterator[RuntimeEvent]:
                while True:
                    event = await read_message(reader)
                    if event is None:
                        break
                    yield event  # type: ignore[misc]

            yield _iter()
        finally:
            writer.close()
            await writer.wait_closed()

    async def subscribe_events(self, events: list[str] | None = None) -> AsyncIterator[RuntimeEvent]:
        async with self.event_stream(events=events) as stream:
            async for event in stream:
                yield event

    async def subscribe(self) -> AsyncIterator[StatusEvent]:
        async for event in self.subscribe_events():
            if isinstance(event, StatusEvent):
                yield event

    async def wait_job(
        self,
        uuid: str,
        *,
        timeout: float | None = None,
        max_output_bytes: int | None = None,
    ) -> JobSnapshot:
        """Wait for `uuid` to reach a done status using daemon events (zero polling)."""
        events = ["status", "output"] if max_output_bytes is not None else ["status"]
        async with self.event_stream(events=events) as stream:
            snap = await self.get_status(uuid)
            if max_output_bytes is not None and snap.output_size > max_output_bytes:
                if snap.status not in DONE_STATUSES:
                    await self.kill(uuid)
                raise RuntimeError(f"{uuid} exceeded output limit ({max_output_bytes} bytes)")
            if snap.status in DONE_STATUSES:
                return snap
            try:
                async with asyncio.timeout(timeout):
                    async for event in stream:
                        if (
                            isinstance(event, OutputEvent)
                            and event.uuid == uuid
                            and max_output_bytes is not None
                            and event.size > max_output_bytes
                        ):
                            await self.kill(uuid)
                            raise RuntimeError(
                                f"{uuid} exceeded output limit ({max_output_bytes} bytes)"
                            )
                        if (
                            isinstance(event, StatusEvent)
                            and event.uuid == uuid
                            and event.status in DONE_STATUSES
                        ):
                            return await self.get_status(uuid)
            except TimeoutError as exc:
                raise TimeoutError(f"job {uuid} did not finish within {timeout}s") from exc
            snap = await self.get_status(uuid)
            if snap.status in DONE_STATUSES:
                return snap
            raise ConnectionError(f"daemon closed while waiting for job {uuid}")

    async def wait(
        self,
        selector: Selector | str,
        *,
        timeout: float | None = None,
        require_match: bool = True,
    ) -> list[JobSnapshot]:
        """Wait for all jobs matching `selector` to reach a done status (zero polling).

        `selector` accepts a `Selector` or any selector string (`"job"`, `"group:name"`,
        `"tag:k=v"`, `"tag:k"`). When `require_match=True` (default), waits until at
        least one matching job exists and every matching job is done.
        """
        sel = Selector.model_validate(selector)
        async with self.event_stream(events=["status"]) as stream:
            snaps = await self.list_jobs(selector=sel)
            if (snaps or not require_match) and all(s.status.is_done for s in snaps):
                return snaps
            try:
                async with asyncio.timeout(timeout):
                    async for event in stream:
                        if not isinstance(event, StatusEvent):
                            continue
                        if not snaps or event.status.is_done:
                            snaps = await self.list_jobs(selector=sel)
                            if (snaps or not require_match) and all(
                                s.status.is_done for s in snaps
                            ):
                                return snaps
            except TimeoutError as exc:
                raise TimeoutError(
                    f"jobs matching {selector!r} did not finish within {timeout}s"
                ) from exc
            snaps = await self.list_jobs(selector=sel)
            if (snaps or not require_match) and all(s.status.is_done for s in snaps):
                return snaps
            raise ConnectionError(f"daemon closed while waiting for {selector!r}")

    async def submit_once(
        self,
        command: str,
        *,
        name: str,
        group: str,
        intent_path: Path,
        request_digest: str,
        intent_bytes: bytes | None = None,
        tags: dict[str, str] | None = None,
        **spec: object,
    ) -> str:
        """Idempotent submission keyed by `intent_path` and `request_digest`."""
        data = intent_bytes if intent_bytes is not None else (request_digest + "\n").encode()
        extra_tags = dict(tags or {})
        existing = [j for j in await self.list_jobs(group=group) if j.name == name]
        fresh = _publish_intent(intent_path, data)
        if existing:
            job = existing[0]
            if (
                len(existing) != 1
                or job.tags.get("request") != request_digest
                or any(job.tags.get(k) != v for k, v in extra_tags.items())
            ):
                raise RuntimeError(f"job {name!r} matches an ambiguous or different Broodmon job")
            return job.uuid
        if not fresh:
            raise RuntimeError(f"submission outcome unknown for {name}; no matching job was found")
        return await self.submit(
            command,
            name=name,
            group=group,
            tags={**extra_tags, "request": request_digest},
            **spec,
        )


class InProcessBroodmonClient(BroodmonClient):
    """In-process BroodmonClient backed directly by a DaemonServer without Unix sockets."""

    def __init__(self, server: DaemonServer):
        super().__init__(server.name)
        self._server = server
        self._connected = False
        self._ctx = getattr(server, "_ctx", None) or server._engine._base_fire_ctx()

    @property
    def is_connected(self) -> bool:
        return self._connected

    async def connect(self):
        if self._server._loop is None:
            self._server.start_in_process()
        self._ctx = self._server._ctx
        self._connected = True

    async def close(self):
        self._connected = False

    async def _send(self, req: BaseModel) -> BaseModel:
        if isinstance(req, HelloRequest):
            self._ctx = self._ctx.with_origin(self._server._origin_of(req.job))
        resp = await self._server._dispatch(req, None, self._ctx)
        if resp is None:
            raise RuntimeError("unexpected empty response")
        if isinstance(resp, ErrorResponse):
            raise RuntimeError(resp.error)
        if isinstance(resp, HeldResponse):
            raise RuntimeError(f"held for review as #{resp.seq}: broodmon approve {resp.seq}")
        return resp

    @asynccontextmanager
    async def event_stream(
        self, events: list[str] | None = None
    ) -> AsyncIterator[AsyncIterator[RuntimeEvent]]:
        if self._server._loop is None:
            self._server.start_in_process()
        q: asyncio.Queue[object | None] = asyncio.Queue()
        self._server._subscribers[q] = frozenset(events) if events else None
        try:

            async def _iter() -> AsyncIterator[RuntimeEvent]:
                while True:
                    event = await q.get()
                    if event is None:
                        break
                    yield event  # type: ignore[misc]

            yield _iter()
        finally:
            self._server._subscribers.pop(q, None)
