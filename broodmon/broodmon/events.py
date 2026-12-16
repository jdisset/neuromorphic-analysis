"""Canonical runtime event model -- the SSOT event stream for all broodmon subsystems."""

from __future__ import annotations

import json
import time
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from .clock import Clock
from .status import JobStatus


class StatusEvent(BaseModel):
    event: Literal["status"] = "status"
    uuid: str
    status: JobStatus
    timestamp: float = Field(default_factory=time.time)


class OutputEvent(BaseModel):
    event: Literal["output"] = "output"
    uuid: str
    size: int
    data: bytes | None = Field(default=None, exclude=True)  # in-process only
    timestamp: float = Field(default_factory=time.time)


class MessageEvent(BaseModel):
    """A post, as an edge reads it whatever it was posted to: `event.sender`,
    `event.body`, `event.msg_type`, `event.meta`, and `event.body_json` for a JSON body."""

    sender: str = ""
    body: str = ""
    msg_type: str = ""
    meta: dict[str, str] = {}

    @property
    def body_json(self) -> object:
        """Parsed JSON body; {} if empty or malformed."""
        try:
            return json.loads(self.body) if self.body else {}
        except ValueError:
            return {}


class MailboxEvent(MessageEvent):
    event: Literal["mailbox"] = "mailbox"
    uuid: str  # job_uuid
    message_id: int
    priority: int = 0
    timestamp: float = Field(default_factory=time.time)


class MetaEvent(BaseModel):
    event: Literal["meta"] = "meta"
    uuid: str
    key: str
    value: str
    timestamp: float = Field(default_factory=time.time)


class TickEvent(BaseModel):
    event: Literal["tick"] = "tick"
    timestamp: float = Field(default_factory=time.time)


class QueueEvent(BaseModel):
    event: Literal["queue"] = "queue"
    pending: int
    running: int
    done: int
    all_done: bool
    timestamp: float = Field(default_factory=time.time)


class ChannelPostEvent(MessageEvent):
    event: Literal["channel_post"] = "channel_post"
    channel: str
    seq: int
    msg_type: str = "chat"
    ts: float = Field(default_factory=time.time)
    timestamp: float = Field(default_factory=time.time)


class ClockEvent(BaseModel):
    """The daemon's clock was set: the time its world runs on from now."""

    event: Literal["clock"] = "clock"
    clock: Clock
    timestamp: float = Field(default_factory=time.time)


OperationStatus = Literal["ok", "failed", "refused", "held", "expired"]


class OperationEvent(BaseModel):
    """One write through the door, as the ledger keeps it. `parent` is the op
    this one ran inside (a nested compose) or decided on (approve, deny)."""

    event: Literal["operation"] = "operation"
    seq: int = 0
    id: str
    parent: str | None = None
    actor: str = "user"
    source: str = "wire"
    watcher: str | None = None  # the edge that fired it
    trigger: str | None = None  # the job whose event fired that edge
    layer: str | None = None
    type: str
    op: str = ""  # the resolved operation, as a framed document
    status: OperationStatus = "ok"
    error: str | None = None
    created: list[str] = []
    edges: list[str] = []
    affected: list[str] = []
    timestamp: float = Field(default_factory=time.time)


RuntimeEvent = Annotated[
    StatusEvent
    | OutputEvent
    | MailboxEvent
    | MetaEvent
    | TickEvent
    | QueueEvent
    | ChannelPostEvent
    | ClockEvent
    | OperationEvent,
    Field(discriminator="event"),
]
