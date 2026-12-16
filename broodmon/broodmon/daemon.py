"""Broodmon daemon -- persistent server owning jobs, tmux sessions, and SQLite store."""

from __future__ import annotations

import asyncio
import time
import logging
import os
import signal
import secrets
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path

from dracon import SymbolTable
from pydantic import BaseModel

from .commands import ExecutionAttempt
from .status import DONE_STATUSES, JobStatus
from .admission import Origin
from .fire import _FIRE, FireContext
from .queue import JobQueue
from .protocol import (
    SOCKET_DIR,
    AttachMode,
    AttachRequest,
    AttachResponse,
    BROODMON_VOCABULARY,
    ErrorResponse,
    FetchOutputRequest,
    FetchOutputResponse,
    GetQueueStateRequest,
    ExplainRequest,
    GetClockRequest,
    EndWorkRequest,
    OwnerKeyed,
    CHECK_OWNER,
    owner_digest,
    CheckHostRequest,
    CheckHostResponse,
    ClockResponse,
    GetResourcesRequest,
    GroupSummaryRequest,
    GroupSummaryResponse,
    HelloRequest,
    HistoryRequest,
    HistoryResponse,
    InboxRequest,
    InboxResponse,
    JobSnapshot,
    ListRequest,
    ListResponse,
    MailboxMessage,
    MetaGetRequest,
    MetaResponse,
    OkResponse,
    QueueStateResponse,
    ResizeRequest,
    ResourcesResponse,
    ScheduleListRequest,
    ScheduleListResponse,
    ShutdownRequest,
    StatusEvent,
    StatusRequest,
    StatusResponse,
    SubscribeRequest,
    WatcherListRequest,
    WatcherListResponse,
    WatcherReconcileRequest,
    WatcherShowRequest,
    WatcherShowResponse,
    STATE_DIR,
    WIRE_LIMIT,
    encode_bytes,
    detail_from_active_watcher,
    is_pid_alive,
    pid_path,
    read_message,
    serialize,
    socket_path,
    summary_from_active_watcher,
    summary_from_time_edge,
)
from .pipeline import ExecutionConfig, Pipeline
from .store import HISTORY_DAYS, BroodmonStore
from .events import QueueEvent
from .reactor import WatcherEngine

log = logging.getLogger(__name__)

_OPT_IN = frozenset({"output", "operation"})  # high-volume kinds a subscriber must ask for
_CONTROLS = (ShutdownRequest,)  # not graph writes


class DaemonServer:
    def __init__(
        self,
        spec: Pipeline | None = None,
        *,
        vocabulary: SymbolTable | None = None,
        name: str = "default",
        n_parallel: int = 8,
        resources: dict[str, float] | None = None,
        store_path: str | None = None,
        socket_dir: str = SOCKET_DIR,
    ):
        if spec is None:
            if resources is not None:
                pool = {"slots": float(n_parallel), **resources}
                spec = Pipeline(
                    execution=ExecutionConfig(
                        parallelism=n_parallel,
                        resources=pool,
                        default_cost={"slots": 1.0},
                    )
                )
            else:
                spec = Pipeline(execution=ExecutionConfig(parallelism=n_parallel))
        elif resources is not None:
            raise ValueError("pass resources via spec.execution.resources when spec is provided")
        self._check_owner = os.environ.get(CHECK_OWNER, "")
        self._pipeline_spec = spec
        self._vocabulary = vocabulary or BROODMON_VOCABULARY
        self.name = name
        self._sock_path = socket_path(self.name, base_dir=socket_dir)
        self._pid_path = pid_path(self.name, base_dir=socket_dir)

        self.store = BroodmonStore(store_path or Path(STATE_DIR, f"{name}.db").expanduser())
        # finished jobs stay attachable (keep_session); reaped on shutdown
        self.queue = JobQueue.from_config(
            spec,
            self.store,
            vocabulary=self._vocabulary,
            daemon_name=self.name,
            socket_dir=socket_dir,
            keep_session=True,
        )
        self._engine: WatcherEngine = self.queue._watcher_engine  # type: ignore[assignment]
        self._end_task: asyncio.Task | None = None
        self._shutdown_task: asyncio.Task[None] | None = None

        self._subscribers: dict[asyncio.Queue[object | None], frozenset[str] | None] = {}
        self._server: asyncio.Server | None = None
        self._shutdown_event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None

        self._handlers: dict[type, Callable[..., Awaitable[BaseModel | None]]] = {
            ListRequest: self._handle_list,
            StatusRequest: self._handle_status,
            FetchOutputRequest: self._handle_fetch_output,
            AttachRequest: self._handle_attach,
            ShutdownRequest: self._handle_shutdown,
            GroupSummaryRequest: self._handle_group_summary,
            GetResourcesRequest: self._handle_get_resources,
            GetQueueStateRequest: self._handle_get_queue_state,
            CheckHostRequest: self._handle_check_host,
            GetClockRequest: self._handle_get_clock,
            ResizeRequest: self._handle_resize,
            ScheduleListRequest: self._handle_schedule_list,
            WatcherListRequest: self._handle_watcher_list,
            WatcherShowRequest: self._handle_watcher_show,
            WatcherReconcileRequest: self._handle_watcher_reconcile,
            InboxRequest: self._handle_inbox,
            MetaGetRequest: self._handle_meta_get,
            HistoryRequest: self._handle_history,
            ExplainRequest: self._handle_explain,
            HelloRequest: self._handle_hello,
        }

    # -- lifecycle --

    async def start_background(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._cleanup_stale_socket()
        self.store.purge_delivered()
        spec = self._pipeline_spec
        self._engine.attach(self._loop)
        self._ctx = self._engine._base_fire_ctx()
        self.queue.restore(self.store.list_jobs(settled_since=time.time() - HISTORY_DAYS * 86400))
        self.queue.restore_holds()
        self._restore_persisted_watchers()
        self.store.expire_held()
        from dracon.representer import RepresenterError

        from .edges import _coerce_edge
        from .protocol import dump_doc

        def doc(edge) -> str | None:  # an unrepresentable edge was never persisted
            try:
                return dump_doc(_coerce_edge(edge), self._vocabulary)
            except RepresenterError:
                return None

        live = {doc(aw.spec) for aw in self._engine.list()} - {None}
        for watcher in spec.startup_edges():
            try:
                # restored copies win (they carry cursors and fire counts)
                if doc(watcher) in live:
                    continue
                self._engine.add(watcher)
            except Exception as e:
                log.warning("skipping watcher at startup: %s", e)
        self.queue.add_event_listener(self._on_event)
        self.queue.start_queue()

        self._server = await asyncio.start_unix_server(
            self._handle_client, path=self._sock_path, limit=WIRE_LIMIT
        )
        Path(self._pid_path).write_text(str(os.getpid()))

    def start_in_process(self) -> None:
        """Start the engine, store and queue for in-process clients without binding a Unix socket."""
        self._loop = asyncio.get_running_loop()
        self.store.purge_delivered()
        self._engine.attach(self._loop)
        self._ctx = self._engine._base_fire_ctx()
        self.queue.add_event_listener(self._on_event)
        self.queue.start_queue()

    async def start(self):
        """Serve until a shutdown has fully completed. On the main thread,
        SIGTERM/SIGINT shut down."""
        await self.start_background()
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGTERM, signal.SIGINT):
                asyncio.get_running_loop().add_signal_handler(sig, self.request_shutdown)
        await self._shutdown_event.wait()
        await asyncio.shield(self.request_shutdown())

    def request_shutdown(self) -> asyncio.Task[None]:
        """Start the one shutdown, in a task of its own so no caller (a signal,
        a client, a cancelled awaiter) can cut its cleanup short."""
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.ensure_future(self._shutdown())
        return self._shutdown_task

    async def shutdown(self):
        await asyncio.shield(self.request_shutdown())

    async def _shutdown(self):
        """Stop serving, cancel live jobs, reap their sessions, close the store
        and remove the socket/pid files."""
        self._shutdown_event.set()

        for q in list(self._subscribers):
            try:
                q.put_nowait(None)
            except asyncio.QueueFull:
                pass

        if engine := getattr(self, "_engine", None):
            engine.close()

        self.queue.close()  # before the cancels free a slot: a job that waited must not start now
        for cmd in self.queue.iter_jobs():
            if not cmd.cancelled and cmd.is_running():
                cmd.cancel()

        # the worker ends as soon as its jobs have wound down: the wait is only an upper bound
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self.queue.join_worker, 20.0)
        await self.queue.stop_shared_containers()

        # reap kept-alive job tmux sessions (only ours -- uuids are unique)
        for cmd in self.queue.iter_jobs():
            if cmd.process:
                cmd.process.kill_session()

        if self._server:
            self._server.close()
            await self._server.wait_closed()

        self.store.close()
        self._remove_files()

    def _cleanup_stale_socket(self):
        pid_file = Path(self._pid_path)
        sock_file = Path(self._sock_path)
        if pid_file.exists():
            try:
                old_pid = int(pid_file.read_text().strip())
                if is_pid_alive(old_pid):
                    raise RuntimeError(f"Daemon '{self.name}' already running (pid {old_pid})")
            except (ValueError, FileNotFoundError) as e:
                log.warning("stale pid file %s: %s", pid_file, e)
            pid_file.unlink(missing_ok=True)
        sock_file.unlink(missing_ok=True)

    def _remove_files(self):
        Path(self._sock_path).unlink(missing_ok=True)
        Path(self._pid_path).unlink(missing_ok=True)

    # -- client handling --

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        ctx = self._ctx  # the user's, until a job says hello
        try:
            while True:
                try:
                    req = await read_message(reader, context=self._vocabulary)
                except Exception as e:
                    writer.write(serialize(ErrorResponse(error=f"invalid message: {e}")))
                    await writer.drain()
                    continue
                if req is None:
                    break
                if isinstance(req, HelloRequest):
                    ctx = self._ctx.with_origin(self._origin_of(req.job))
                resp = await self._dispatch(req, writer, ctx)
                if resp is None:
                    return  # subscribe took over
                writer.write(serialize(resp))
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()

    async def _dispatch(self, req: BaseModel, writer, ctx: FireContext):
        try:
            return await self._answer(req, writer, ctx)
        except Exception as e:  # a request that fails is answered: its client keeps the connection
            return ErrorResponse(error=str(e))

    async def _answer(self, req: BaseModel, writer, ctx: FireContext):
        # three categories: subscribe (takes over writer), writes (_FIRE),
        # reads/controls (_handlers)
        if isinstance(req, SubscribeRequest):
            return await self._handle_subscribe(req, writer)
        if type(req) in _FIRE:
            return await ctx.fire(req)
        if isinstance(req, _CONTROLS) and ctx.origin.scope:
            return ErrorResponse(
                error=f"refused: daemon controls need an unscoped origin, not {ctx.origin.actor}"
            )
        if isinstance(req, OwnerKeyed):
            identified = req.owner_key and secrets.compare_digest(owner_digest(req.owner_key), self._check_owner)
            if ctx.origin.actor != Origin().actor or (writer is not None and not identified):
                return ErrorResponse(error="refused: this request requires the daemon owner")
            if isinstance(req, EndWorkRequest):
                if self._end_task is None:
                    self.queue.close()
                    self._engine.close()
                    self._end_task = asyncio.create_task(self.queue.end_work())
                await asyncio.shield(self._end_task)
                return OkResponse()
        handler = self._handlers.get(type(req))
        if handler is None:
            return ErrorResponse(error=f"unhandled request type: {type(req).__name__}")
        return await handler(req)

    # -- helpers --

    def _origin_of(self, job: str) -> Origin:
        cmd = self.queue.resolve_job(job)
        return Origin.of(cmd) if cmd else Origin(actor=f"job:{job}")

    def _require_cmd(self, uuid: str) -> ExecutionAttempt:
        if not uuid:
            raise ValueError("missing 'uuid' field")
        cmd = self.queue.resolve_job(uuid)
        if not cmd:
            raise ValueError(f"unknown job: {uuid}")
        return cmd

    def _require_job_uuid(self, ref: str) -> str:
        if not ref:
            raise ValueError("missing 'job' param")
        cmd = self.queue.resolve_job(ref)
        if not cmd or not cmd.uuid:
            raise ValueError(f"unknown job: {ref}")
        return cmd.uuid

    # -- handlers --

    async def _handle_list(self, req: ListRequest):
        from .selectors import Selector

        selector = req.selector or Selector()
        if req.group:
            selector = selector.model_copy(update={"groups": [*selector.groups, req.group]})
        if req.tag:
            tk, _, tv = req.tag.partition("=")
            jobs = self.queue.select(selector)
            jobs = [j for j in jobs if tk in j.tags and (not tv or j.tags[tk] == tv)]
        else:
            jobs = self.queue.select(selector)
        jobs.sort(key=lambda c: c.priority, reverse=True)
        return ListResponse(jobs=[JobSnapshot.from_attempt(cmd) for cmd in jobs])

    async def _handle_status(self, req: StatusRequest):
        cmd = self._require_cmd(req.uuid)
        return StatusResponse(
            uuid=req.uuid, status=cmd.get_status(), jobs=[JobSnapshot.from_attempt(cmd)]
        )

    async def _handle_fetch_output(self, req: FetchOutputRequest):
        cmd = self._require_cmd(req.uuid)
        if not cmd.uuid:
            raise ValueError("job has no uuid")
        data, new_offset = self.store.read_output(
            cmd.uuid, from_offset=req.from_offset, max_bytes=req.max_bytes
        )
        times = self.store.output_times(cmd.uuid, req.from_offset, new_offset) if req.times else None
        return FetchOutputResponse(data=encode_bytes(data), offset=new_offset, times=times)

    def _tail_output(self, job_uuid: str, n_bytes: int) -> str | None:
        if n_bytes <= 0:
            return None
        total = self.store.get_output_size(job_uuid)
        if not total:
            return None
        raw, _ = self.store.read_output(job_uuid, from_offset=max(0, total - n_bytes))
        return encode_bytes(raw)

    async def _handle_attach(self, req: AttachRequest):
        cmd = self._require_cmd(req.uuid)
        if not cmd.uuid:
            raise ValueError("job has no uuid")
        tail_data = self._tail_output(cmd.uuid, req.tail_bytes) if req.tail_bytes else None
        if not (cmd.process and cmd.process.session_alive()):
            return AttachResponse(uuid=cmd.uuid, session=None, data=tail_data)
        session = cmd.process.session_name
        if req.mode == AttachMode.READONLY:
            session = f"{session}:ro"
        return AttachResponse(uuid=cmd.uuid, session=session, data=tail_data)

    async def _handle_subscribe(self, req: SubscribeRequest, writer: asyncio.StreamWriter):
        q: asyncio.Queue[object | None] = asyncio.Queue()
        self._subscribers[q] = frozenset(req.events) if req.events else None
        try:
            while True:
                event = await q.get()
                if event is None:
                    break
                writer.write(serialize(event))
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            pass
        finally:
            self._subscribers.pop(q, None)
            try:
                writer.close()
            except RuntimeError:
                pass
        return None

    async def _handle_shutdown(self, req: ShutdownRequest):
        self.request_shutdown()
        return OkResponse()

    async def _handle_group_summary(self, req: GroupSummaryRequest):
        summary = self.queue.group_summary(req.group)
        return GroupSummaryResponse(**summary)

    async def _handle_get_resources(self, req: GetResourcesRequest):
        usage = self.queue.resources
        return ResourcesResponse(
            usage={k: list(v) for k, v in usage.items()}, holds=self.queue.holds
        )

    async def _handle_get_queue_state(self, req: GetQueueStateRequest):
        return QueueStateResponse(
            n_parallel=self.queue.pool_size,
            is_paused=self.queue.is_paused(),
            all_done=self.queue.all_done(),
            total=len(self.queue.jobs),
        )

    async def _handle_check_host(self, req: CheckHostRequest):
        return CheckHostResponse(holds=await self.queue.check_host(req.host, req.command, req.cwd, req.timeout))

    async def _handle_get_clock(self, req: GetClockRequest):
        return ClockResponse(clock=self.queue.clock)

    async def _handle_resize(self, req: ResizeRequest):
        cmd = self._require_cmd(req.uuid)
        cmd.resize(req.cols, req.rows)
        return OkResponse()

    # -- schedule handlers --

    async def _handle_schedule_list(self, req: ScheduleListRequest):
        from .conditions import condition_contains

        summaries = [
            summary_from_time_edge(aw)
            for aw in self._engine.list()
            if condition_contains(aw.spec.condition, "time")
        ]
        return ScheduleListResponse(scheduled_jobs=summaries)

    # -- watcher handlers --

    def _require_watcher(self, uuid: str):
        if not uuid:
            raise ValueError("missing 'uuid' field")
        aw = self._engine.get(uuid)
        if not aw:
            raise ValueError(f"unknown watcher: {uuid}")
        return aw

    def _restore_persisted_watchers(self):
        for rec in self.store.list_watchers():
            try:
                from .protocol import load_doc

                self._engine.add(
                    load_doc(rec.spec_doc, self._vocabulary),
                    restore_id=rec.id,
                    vars=load_doc(rec.vars_doc, self._vocabulary),
                )
            except Exception as e:
                log.warning("skipping persisted watcher %s: %s", rec.id, e)

    async def _handle_watcher_list(self, req: WatcherListRequest):
        return WatcherListResponse(
            watchers=[summary_from_active_watcher(aw) for aw in self._engine.list()]
        )

    async def _handle_watcher_show(self, req: WatcherShowRequest):
        aw = self._require_watcher(req.uuid)
        return WatcherShowResponse(watcher=detail_from_active_watcher(aw))

    async def _handle_watcher_reconcile(self, req: WatcherReconcileRequest):
        self._require_watcher(req.uuid)
        self._engine.force_reconcile(req.uuid)
        return OkResponse()

    # -- mailbox handlers --

    async def _handle_inbox(self, req: InboxRequest):
        if req.channel:
            rows = self.store.channel_read(
                req.channel,
                since_seq=req.since_seq,
                msg_type=req.msg_type,
                limit=req.limit,
            )
            from .projections import ChannelMessage

            return InboxResponse(channel_messages=[ChannelMessage.model_validate(r) for r in rows])

        if not req.job:
            raise ValueError("provide job or channel")
        job_uuid = self._require_job_uuid(req.job)
        rows = self.store.read_inbox(
            job_uuid,
            unread_only=req.unread_only,
            mark_read=req.mark_read,
            msg_type=req.msg_type,
            since=req.since,
            limit=req.limit,
        )
        return InboxResponse(messages=[MailboxMessage.model_validate(r) for r in rows])

    # -- metadata handlers --

    async def _handle_meta_get(self, req: MetaGetRequest):
        job_uuid = self._require_job_uuid(req.job)
        return MetaResponse(meta=self.store.meta_get(job_uuid, key=req.key))

    async def _handle_hello(self, req: HelloRequest):
        return OkResponse()

    async def _handle_history(self, req: HistoryRequest):
        job = self._require_job_uuid(req.job) if req.job else None
        return HistoryResponse(operations=self.store.operations(job, req.layer, req.limit))

    async def _handle_explain(self, req: ExplainRequest):
        return HistoryResponse(operations=self.store.explain(self._require_job_uuid(req.job)))

    # -- event dispatchers --

    def _on_event(self, event):
        self._broadcast(event)
        if isinstance(event, StatusEvent):
            self._dispatch_queue()

    def _dispatch_queue(self):
        counts = self.queue.counts()
        done = sum(counts[s] for s in DONE_STATUSES)
        running = counts[JobStatus.RUNNING]
        self._engine.handle_event(
            QueueEvent(
                pending=counts.total() - done - running,
                running=running,
                done=done,
                all_done=self.queue.all_done(),
            )
        )

    # -- broadcasting --

    def _broadcast(self, event):
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        if event.event == "output" and event.data is not None:
            event = event.model_copy(update={"data": None})  # bytes never cross the wire
        for q, wanted in self._subscribers.copy().items():
            if wanted is None and event.event in _OPT_IN:
                continue
            if wanted is not None and event.event not in wanted:
                continue
            loop.call_soon_threadsafe(q.put_nowait, event)
