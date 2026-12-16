"""Wire protocol models for daemon <-> client communication.

Every request, response, and event is a pydantic model registered in
BROODMON_VOCABULARY (a single SymbolTable). Three dispatch categories:
operations (writes, via FireContext.fire), queries (reads, via _handlers),
and commands (lifecycle/session, via _handlers). Messages are serialized
as single-line dracon YAML documents framed with newlines.
"""

from __future__ import annotations

import base64
import hashlib
import os
from asyncio import StreamReader
from enum import Enum

from dracon import (
    CallableSymbol,
    DraconLoader,
    SymbolEntry,
    SymbolTable,
    dump_line,
    loads_line,
)
from pydantic import BaseModel, Field

from .clock import Clock
from .resources import ResourceHold
from .selectors import Selector
from .status import JobStatus
from .context import BROODMON_CONTEXT
from .events import (  # re-export from canonical location
    ChannelPostEvent,
    ClockEvent,
    MailboxEvent,
    MetaEvent,
    OperationEvent,
    OutputEvent,
    QueueEvent,
    StatusEvent as StatusEvent,
    TickEvent,
)
from .projections import (  # re-export canonical projections
    STATUS_DISPLAY_ORDER as STATUS_DISPLAY_ORDER,
    ChannelMessage as ChannelMessage,
    JobSnapshot as JobSnapshot,
    MailboxMessage as MailboxMessage,
    ScheduledJobSummary as ScheduledJobSummary,
    WatcherDetail as WatcherDetail,
    WatcherSummary as WatcherSummary,
    detail_from_active_watcher as detail_from_active_watcher,
    format_group_summary as format_group_summary,
    format_job_line as format_job_line,
    format_output as format_output,
    format_status_counts as format_status_counts,
    summary_from_active_watcher as summary_from_active_watcher,
    summary_from_time_edge as summary_from_time_edge,
)


class AttachMode(str, Enum):
    INTERACTIVE = "interactive"
    READONLY = "readonly"


# -- typed requests (reads + control only; writes are operations.py) --


class ListRequest(BaseModel):
    """List jobs. `selector` is the full server-side filter; group/tag are sugar."""

    selector: Selector | None = None
    group: str | None = None
    tag: str | None = None


class StatusRequest(BaseModel):
    uuid: str


class FetchOutputRequest(BaseModel):
    uuid: str
    from_offset: int = 0
    max_bytes: int = 0
    times: bool = False  # also the arrival time of each chunk in the range


class AttachRequest(BaseModel):
    uuid: str
    mode: AttachMode | None = None
    tail_bytes: int = 0


class SubscribeRequest(BaseModel):
    """Subscribe to the daemon's event stream. `events` filters by event kind;
    empty means every kind except high-volume `output` chunks and `operation`s."""

    events: list[str] = []


class ShutdownRequest(BaseModel):
    pass


class HelloRequest(BaseModel):
    """A client inside job `job` opens with this: its writes are that job's."""

    job: str


class HistoryRequest(BaseModel):
    """The ledger's last `limit` writes, oldest first, about `job` or in `layer`."""

    job: str | None = None
    layer: str | None = None
    limit: int = 50


class ExplainRequest(BaseModel):
    """The chain of writes that made `job` exist."""

    job: str


class GroupSummaryRequest(BaseModel):
    group: str


class GetResourcesRequest(BaseModel):
    pass


class GetQueueStateRequest(BaseModel):
    pass


CHECK_OWNER = "BROODMON_CHECK_OWNER_DIGEST"


def owner_digest(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


class OwnerKeyed(BaseModel):
    """What a request only the daemon's owner may make carries: the owner's key. Not a request
    of its own, so not in the vocabulary."""

    owner_key: str = Field(default="", repr=False)


class EndWorkRequest(OwnerKeyed):
    pass


class CheckHostRequest(OwnerKeyed):
    """The daemon owner's question about a host: does `command` exit 0 there within `timeout` seconds."""

    host: str
    command: str
    cwd: str | None = None
    timeout: float = Field(default=60.0, gt=0, allow_inf_nan=False)


class CheckHostResponse(BaseModel):
    ok: bool = True
    holds: bool


class GetClockRequest(BaseModel):
    pass


class ResizeRequest(BaseModel):
    uuid: str
    cols: int = 80
    rows: int = 24


class ScheduleListRequest(BaseModel):
    pass


class WatcherListRequest(BaseModel):
    pass


class WatcherShowRequest(BaseModel):
    uuid: str


class WatcherReconcileRequest(BaseModel):
    uuid: str


class InboxRequest(BaseModel):
    job: str | None = None
    channel: str | None = None
    unread_only: bool = False
    mark_read: bool = False
    msg_type: str | None = None
    since: float | None = None
    since_seq: int = 0
    limit: int = 100


class MetaGetRequest(BaseModel):
    job: str
    key: str | None = None


# -- typed responses --


class OkResponse(BaseModel):
    ok: bool = True


class ErrorResponse(BaseModel):
    ok: bool = False
    error: str


class SubmitResponse(BaseModel):
    ok: bool = True
    uuid: str


class ListResponse(BaseModel):
    ok: bool = True
    jobs: list[JobSnapshot]
    edges: list[str] = []
    notes: list[str] = []  # a compose's: what it created, kept or did not apply


class StatusResponse(BaseModel):
    ok: bool = True
    uuid: str
    status: JobStatus
    jobs: list[JobSnapshot]


class FetchOutputResponse(BaseModel):
    ok: bool = True
    data: str  # base64
    offset: int
    times: list[tuple[int, float]] | None = None  # (offset, arrival time) per chunk, when asked


class InteractResponse(BaseModel):
    ok: bool = True
    data: str  # base64
    offset: int
    match_info: dict | None = None  # WaitResult as dict, when until was used


class AttachResponse(BaseModel):
    ok: bool = True
    uuid: str
    session: str | None = None
    data: str | None = None


class QueueStateResponse(BaseModel):
    ok: bool = True
    n_parallel: int
    is_paused: bool
    all_done: bool
    total: int


class ClockResponse(BaseModel):
    ok: bool = True
    clock: Clock


class ResourcesResponse(BaseModel):
    ok: bool = True
    usage: dict[str, list[float]] = {}
    holds: dict[str, ResourceHold] = {}


class GroupSummaryResponse(BaseModel):
    ok: bool = True
    group: str
    total: int
    pending: int = 0
    running: int = 0
    success: int = 0
    failed: int = 0
    cancelled: int = 0
    waiting: int = 0
    blocked: int = 0
    paused: int = 0
    tags: dict[str, list[str]] = {}


class CountResponse(BaseModel):
    ok: bool = True
    total: int


class PostResponse(BaseModel):
    ok: bool = True
    message_id: int | None = None
    message_ids: list[int] | None = None


class InboxResponse(BaseModel):
    ok: bool = True
    messages: list[MailboxMessage] = []
    channel_messages: list[ChannelMessage] = []


class MetaResponse(BaseModel):
    ok: bool = True
    meta: dict[str, str]


class ScheduleListResponse(BaseModel):
    ok: bool = True
    scheduled_jobs: list[ScheduledJobSummary]


class WatcherListResponse(BaseModel):
    ok: bool = True
    watchers: list[WatcherSummary]


class WatcherShowResponse(BaseModel):
    ok: bool = True
    watcher: WatcherDetail


class HeldResponse(BaseModel):
    """The write is held for review as ledger entry `seq`: `broodmon approve seq`."""

    ok: bool = True
    seq: int


class HistoryResponse(BaseModel):
    ok: bool = True
    operations: list[OperationEvent]


KEY_MAP: dict[str, bytes] = {
    "enter": b"\r",
    "tab": b"\t",
    "shift+tab": b"\x1b[Z",
    "escape": b"\x1b",
    "backspace": b"\x7f",
    "space": b" ",
    "up": b"\x1b[A",
    "down": b"\x1b[B",
    "right": b"\x1b[C",
    "left": b"\x1b[D",
    "home": b"\x1b[H",
    "end": b"\x1b[F",
    "insert": b"\x1b[2~",
    "delete": b"\x1b[3~",
    "pageup": b"\x1b[5~",
    "pagedown": b"\x1b[6~",
    **{f"ctrl+{chr(c)}": bytes([c - ord('a') + 1]) for c in range(ord('a'), ord('z') + 1)},
}


# -- paths: socket / pid / log are ephemeral (/tmp), per-user state is durable --

STATE_DIR = "~/.broodmon"
"""Per-user broodmon home: config.yaml, <daemon name>.db stores, default artifact dirs."""


#: Where daemons keep their socket, pid and log by default. A job is told where its own daemon keeps them
#: (`BROODMON_SOCKET_DIR`, beside `BROODMON_DAEMON`), so a client or a `broodmon` command inside a job
#: reaches that daemon by its name alone, wherever it was started.
SOCKET_DIR: str = os.environ.get("BROODMON_SOCKET_DIR") or "/tmp"


def socket_path(name: str = "default", base_dir: str = SOCKET_DIR) -> str:
    return f"{base_dir}/broodmon-{name}.sock"


def pid_path(name: str = "default", base_dir: str = SOCKET_DIR) -> str:
    return f"{base_dir}/broodmon-{name}.pid"


def log_path(name: str = "default", base_dir: str = SOCKET_DIR) -> str:
    return f"{base_dir}/broodmon-{name}.log"


# -- encoding helpers --


def encode_bytes(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def decode_bytes(data: str) -> bytes:
    return base64.b64decode(data)


_REQUESTS: tuple[type[BaseModel], ...] = (
    ListRequest, StatusRequest, FetchOutputRequest,
    AttachRequest, SubscribeRequest, ShutdownRequest,
    GroupSummaryRequest,
    GetResourcesRequest,
    GetQueueStateRequest, GetClockRequest, EndWorkRequest, CheckHostRequest, ResizeRequest, ScheduleListRequest,
    WatcherListRequest, WatcherShowRequest,
    WatcherReconcileRequest, InboxRequest, MetaGetRequest,
    HistoryRequest, ExplainRequest, HelloRequest,
)  # fmt: skip
_RESPONSES: tuple[type[BaseModel], ...] = (
    OkResponse, ErrorResponse, SubmitResponse, ListResponse, StatusResponse,
    FetchOutputResponse, InteractResponse, AttachResponse, QueueStateResponse,
    ResourcesResponse, ClockResponse, CheckHostResponse, GroupSummaryResponse, CountResponse, PostResponse,
    InboxResponse, MetaResponse, ScheduleListResponse, WatcherListResponse,
    WatcherShowResponse, HistoryResponse, HeldResponse,
)  # fmt: skip

# Requests use short names (strip ``Request``); responses keep their full class name
# except ``Ok`` / ``Error`` which have no redundant request counterpart.
_PROTOCOL_TYPES: dict[str, type] = {
    **{cls.__name__.removesuffix("Request") or cls.__name__: cls for cls in _REQUESTS},
    "Ok": OkResponse,
    "Error": ErrorResponse,
    **{cls.__name__: cls for cls in _RESPONSES if cls not in (OkResponse, ErrorResponse)},
    **{
        cls.__name__: cls
        for cls in (
            StatusEvent, OutputEvent, MailboxEvent, MetaEvent,
            TickEvent, QueueEvent, ChannelPostEvent, ClockEvent, OperationEvent,
        )
    },
}  # fmt: skip


def _walk_model_graph(root: type[BaseModel], out: dict[str, type]) -> None:
    """Transitively collect every ``BaseModel`` reachable from ``root``'s fields."""
    from typing import get_args, get_origin

    if root.__name__ in out and out[root.__name__] is root:
        return
    out.setdefault(root.__name__, root)
    for field in root.model_fields.values():
        stack = [field.annotation]
        while stack:
            t = stack.pop()
            if t is None:
                continue
            origin = get_origin(t)
            if origin is not None:
                stack.extend(get_args(t))
                continue
            if isinstance(t, type) and issubclass(t, BaseModel) and t.__name__ not in out:
                _walk_model_graph(t, out)


def _build_vocabulary() -> SymbolTable:
    """Single unified symbol table for broodmon wire + domain + reactor."""
    table = SymbolTable()
    seen_cls: set[type] = set()

    for name, cls in _PROTOCOL_TYPES.items():
        canonical = cls not in seen_cls
        table.define(SymbolEntry(name=name, symbol=CallableSymbol(cls), canonical=canonical))
        seen_cls.add(cls)

    for name, value in BROODMON_CONTEXT.items():
        if isinstance(value, type):
            canonical = value not in seen_cls
            if not table.has(name):
                table.define(
                    SymbolEntry(name=name, symbol=CallableSymbol(value), canonical=canonical)
                )
            seen_cls.add(value)
        else:
            table[name] = value

    # backfill models reachable from the wire types that the context doesn't name
    reachable: dict[str, type] = {}
    for cls in _PROTOCOL_TYPES.values():
        if isinstance(cls, type) and issubclass(cls, BaseModel):
            _walk_model_graph(cls, reachable)
    for name, cls in reachable.items():
        if cls in seen_cls or table.has(name):
            continue
        table.define(SymbolEntry(name=name, symbol=CallableSymbol(cls), canonical=True))
        seen_cls.add(cls)

    return table


BROODMON_VOCABULARY: SymbolTable = _build_vocabulary()


WIRE_LIMIT: int = 64 * 1024 * 1024
"""Per-message wire-size cap. Compose payloads for large fan-outs (hundreds
of jobs) routinely exceed asyncio's 64 KiB StreamReader default; pass this
to every open_unix_connection / start_unix_server in the codebase."""


_LOADERS: dict[int, DraconLoader] = {}


def framing_loader(vocabulary: SymbolTable | None = None) -> DraconLoader:
    """The one loader for every framed document -- wire messages and persisted
    edges/specs. Sandboxed: tags resolve through the vocabulary only, never via
    importlib. Framing reads verbatim on the wire; `!deferred` bodies stay
    templates that interpolate when constructed."""
    vocabulary = vocabulary or BROODMON_VOCABULARY
    if (loader := _LOADERS.get(id(vocabulary))) is None:
        loader = _LOADERS[id(vocabulary)] = DraconLoader(context=vocabulary, symbol_sources=[])
    return loader


def dump_doc(value: object, vocabulary: SymbolTable | None = None) -> str:
    return dump_line(value, loader=framing_loader(vocabulary)).decode().rstrip("\n")


def load_doc(text: str | bytes, vocabulary: SymbolTable | None = None) -> object:
    return loads_line(text, loader=framing_loader(vocabulary)) if text.strip() else None


def serialize(msg: BaseModel, *, context: SymbolTable | None = None) -> bytes:
    return dump_line(msg, loader=framing_loader(context))


async def read_message(
    reader: StreamReader, *, context: SymbolTable | None = None
) -> BaseModel | None:
    line = await reader.readline()
    if not line:
        return None
    return load_doc(line, context)  # type: ignore[return-value]


def is_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False
