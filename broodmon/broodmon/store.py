"""SQLite-backed SSOT for broodmon state."""

from __future__ import annotations

import json
import threading
from uuid import uuid4
import time
from contextlib import contextmanager
from pathlib import Path
import logging
from typing import TYPE_CHECKING, Self

if TYPE_CHECKING:
    from .commands import ExecutionAttempt, Job, ShellLaunch

from sqlalchemy import event as sa_event
from sqlalchemy.pool import StaticPool
from sqlalchemy import Index, delete, func, or_
from sqlmodel import Field, Session, SQLModel, col, create_engine, select

from .events import OperationEvent

log = logging.getLogger(__name__)

HISTORY_DAYS = 7  # what a daemon keeps live: delivered messages, restored attempts; the store keeps all output


class AttemptRecord(SQLModel, table=True):
    """Runtime state columns + the spec as one dracon dump."""

    __tablename__ = "attempt_record"  # type: ignore[assignment]

    uuid: str = Field(primary_key=True)
    spec_dump: str = ""
    name: str | None = None
    priority: int = 0
    status: str = "pending"
    pid: int | None = None
    exit_code: int | None = None
    created_at: float | None = None
    created_by: str | None = None
    launch_json: str | None = None
    started_at: float | None = None
    finished_at: float | None = None
    elapsed: float = 0.0
    output_size: int = 0
    output_path: str | None = None

    @property
    def launch(self) -> "ShellLaunch | None":
        from .commands import ShellLaunch

        return ShellLaunch.model_validate_json(self.launch_json) if self.launch_json else None


class OutputChunk(SQLModel, table=True):
    __tablename__ = "output_chunk"  # type: ignore[assignment]

    id: int | None = Field(default=None, primary_key=True)
    attempt_uuid: str = Field(index=True)
    offset: int
    data: bytes
    t: float = 0.0  # when it arrived; 0 in stores older than the column


class Event(SQLModel, table=True):
    __tablename__ = "event"  # type: ignore[assignment]

    id: int | None = Field(default=None, primary_key=True)
    attempt_uuid: str = Field(index=True)
    event_type: str
    timestamp: float = Field(default_factory=time.time)
    detail: str | None = None


class JobMeta(SQLModel, table=True):
    __tablename__ = "job_meta"  # type: ignore[assignment]

    job_uuid: str = Field(primary_key=True)
    key: str = Field(primary_key=True)
    value: str = ""
    updated_at: float = Field(default_factory=time.time)


def mailbox_channel(job_uuid: str) -> str:
    """A mailbox is the channel addressed to one job."""
    return f"job:{job_uuid}"


class ChannelMessageRecord(SQLModel, table=True):
    """One message table for channels AND mailboxes (channel = job:<uuid>).
    meta/priority/delivered only carry meaning for the mailbox view."""

    __tablename__ = "channel_message"  # type: ignore[assignment]
    __table_args__ = (Index("ix_channel_seq", "channel", "seq"),)

    id: int | None = Field(default=None, primary_key=True)
    channel: str = Field(index=True)
    sender: str = ""
    body: str = ""
    msg_type: str = "chat"
    ts: float = Field(default_factory=time.time)
    seq: int = 0
    meta_json: str = "{}"
    priority: int = 0
    delivered: int = 0


class HoldRecord(SQLModel, table=True):
    """A resource pool held at `capacity` until `until`; its base is the daemon's own."""

    __tablename__ = "resource_hold"  # type: ignore[assignment]

    name: str = Field(primary_key=True)
    capacity: float
    until: float


class ClockRecord(SQLModel, table=True):
    """The daemon's clock (`broodmon.clock.Clock`), as JSON: one row, once a pipeline declared one."""

    __tablename__ = "clock"  # type: ignore[assignment]

    id: int = Field(default=0, primary_key=True)
    doc: str


class WatcherRecord(SQLModel, table=True):
    __tablename__ = "watcher_record"  # type: ignore[assignment]

    id: str = Field(primary_key=True)
    name: str | None = None
    spec_doc: str
    vars_doc: str = ""  # the lexical scope the edge was composed in
    status: str = "active"
    state_json: str = "{}"
    last_reconciled_at: float | None = None
    last_fired_at: float | None = None
    created_at: float = Field(default_factory=time.time)


class OperationRecord(SQLModel, table=True):
    """The ledger: one row per write, append-only (an `OperationEvent`, persisted)."""

    __tablename__ = "operation"  # type: ignore[assignment]

    seq: int | None = Field(default=None, primary_key=True)
    id: str = Field(index=True)
    parent: str | None = None
    actor: str
    source: str
    watcher: str | None = None
    trigger: str | None = None
    layer: str | None = Field(default=None, index=True)
    type: str
    op: str = ""
    status: str
    error: str | None = None
    created: str = "[]"
    edges: str = "[]"
    affected: str = "[]"
    timestamp: float


_LISTS = ("created", "edges", "affected")


def dump_spec(spec: object) -> str:
    """Persist a Job spec as one framed dracon document. Callable filters can't
    be represented, so they are dropped; an otherwise unrepresentable spec
    (a live object in a program field) persists empty -- it still runs."""
    from dracon.representer import RepresenterError
    from pydantic import BaseModel

    from .protocol import dump_doc

    filt = getattr(spec, "filter", None)
    if filt is not None and not isinstance(filt, (str, BaseModel)):
        spec = spec.model_copy(update={"filter": None})  # type: ignore[attr-defined]
    try:
        return dump_doc(spec)
    except RepresenterError as e:
        log.warning("spec not persisted: %s", e)
        return ""


def _operation(row: OperationRecord) -> OperationEvent:
    data = row.model_dump()
    return OperationEvent(**{**data, **{k: json.loads(data[k]) for k in _LISTS}})


def load_spec(text: str) -> "Job":
    from .commands import Job
    from .protocol import load_doc

    return load_doc(text) or Job()  # type: ignore[return-value]


def record_from_attempt(cmd: "ExecutionAttempt", status: str = "pending") -> AttemptRecord:
    assert cmd.uuid is not None
    return AttemptRecord(
        uuid=cmd.uuid,
        spec_dump=dump_spec(cmd.spec),
        name=cmd.name,
        priority=cmd.priority,
        created_at=cmd.created_at,
        created_by=cmd.created_by,
        status=status,
        output_path=str(cmd._output_path) if cmd._output_path else None,
    )


class BroodmonStore:
    """SQLite-backed SSOT for broodmon state."""

    def __init__(self, path: str | Path = ":memory:"):
        is_memory = str(path) == ":memory:"
        if not is_memory:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        db_url = "sqlite://" if is_memory else f"sqlite:///{path}"
        extra = {"poolclass": StaticPool} if is_memory else {}
        self._engine = create_engine(db_url, connect_args={"check_same_thread": False}, **extra)
        self._lock = threading.Lock()
        self._output_sizes: dict[str, int] = {}
        self._channel_seqs: dict[str, int] = {}

        @sa_event.listens_for(self._engine, "connect")
        def _set_wal(dbapi_conn, _connection_record):
            cursor = dbapi_conn.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.close()

        SQLModel.metadata.create_all(self._engine)
        with self._engine.begin() as conn:  # create_all never adds a column to an existing table
            columns = {row[1] for row in conn.exec_driver_sql("PRAGMA table_info(output_chunk)")}
            if "t" not in columns:
                conn.exec_driver_sql(
                    "ALTER TABLE output_chunk ADD COLUMN t FLOAT NOT NULL DEFAULT 0"
                )
            columns = {row[1] for row in conn.exec_driver_sql("PRAGMA table_info(attempt_record)")}
            for name, kind in (
                ("created_at", "FLOAT"),
                ("created_by", "TEXT"),
                ("launch_json", "TEXT"),
                ("elapsed", "FLOAT NOT NULL DEFAULT 0"),
            ):
                if name not in columns:
                    conn.exec_driver_sql(f"ALTER TABLE attempt_record ADD COLUMN {name} {kind}")

    def close(self) -> None:
        with self._lock:  # never mid-write on another thread (sqlite segfaults)
            self._engine.dispose()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @contextmanager
    def _session(self):
        with self._lock, Session(self._engine, expire_on_commit=False) as session:
            yield session
            session.commit()

    # -- attempts --

    def insert_job(self, record: AttemptRecord) -> None:
        with self._session() as s:
            s.add(record)
            self._output_sizes[record.uuid] = record.output_size

    def get_job(self, uuid: str) -> AttemptRecord | None:
        with self._session() as s:
            return s.get(AttemptRecord, uuid)

    def list_jobs(self, settled_since: float | None = None) -> list[AttemptRecord]:
        """Every attempt, or those unsettled or settled since `settled_since` (epoch seconds)."""
        q = select(AttemptRecord).order_by(AttemptRecord.priority.desc())  # type: ignore[arg-type]
        if settled_since is not None:
            q = q.where(or_(AttemptRecord.finished_at.is_(None), AttemptRecord.finished_at >= settled_since))  # type: ignore[union-attr]
        with self._session() as s:
            return list(s.exec(q).all())

    def update_status(self, uuid: str, status: str, **fields: object) -> None:
        with self._session() as s:
            record = s.get(AttemptRecord, uuid)
            if record is None:
                return
            record.status = status
            cached_size = self._output_sizes.get(uuid)
            if cached_size is not None:
                record.output_size = cached_size
            for k, v in fields.items():
                setattr(record, k, v)
            s.add(record)

    # -- output --

    def append_output(self, uuid: str, data: bytes) -> None:
        with self._session() as s:
            offset = self._output_sizes.get(uuid)
            if offset is None:
                return
            s.add(OutputChunk(attempt_uuid=uuid, offset=offset, data=data, t=time.time()))
            self._output_sizes[uuid] = offset + len(data)

    def read_output(self, uuid: str, from_offset: int = 0, max_bytes: int = 0) -> tuple[bytes, int]:
        """Bytes from `from_offset`, bounded by `max_bytes` when positive, and the next offset."""
        from_offset = max(0, from_offset)
        with self._session() as s:
            first = s.exec(
                select(func.max(OutputChunk.offset)).where(  # type: ignore[arg-type]
                    OutputChunk.attempt_uuid == uuid, OutputChunk.offset <= from_offset
                )
            ).one()
            offset = col(OutputChunk.offset)
            start = func.max(from_offset, offset)
            span = [start - offset + 1]  # SQLite substr positions are one-based
            bounds = [col(OutputChunk.attempt_uuid) == uuid, offset >= (first or 0)]
            if max_bytes > 0:
                end = from_offset + max_bytes
                bounds.append(offset < end)
                span.append(end - start)
            query = select(func.substr(OutputChunk.data, *span)).where(*bounds).order_by(offset)
            data = b"".join(part for part in s.exec(query) if part)
            return data, from_offset + len(data)

    def output_times(self, uuid: str, from_offset: int = 0, to_offset: int | None = None) -> list[tuple[int, float]]:
        """(offset, arrival time) of each chunk overlapping [from_offset, to_offset): the clock of a byte range."""
        with self._session() as s:
            first = s.exec(
                select(func.max(OutputChunk.offset)).where(  # type: ignore[arg-type]
                    OutputChunk.attempt_uuid == uuid, OutputChunk.offset <= from_offset
                )
            ).one()
            query = select(OutputChunk.offset, OutputChunk.t).where(
                OutputChunk.attempt_uuid == uuid, OutputChunk.offset >= (first or 0)
            )
            if to_offset is not None:
                query = query.where(OutputChunk.offset < to_offset)
            return [(o, t) for o, t in s.exec(query.order_by(OutputChunk.offset)).all()]  # type: ignore[arg-type]

    def read_full_output(self, uuid: str) -> bytes:
        data, _ = self.read_output(uuid, from_offset=0)
        return data

    def get_output_size(self, uuid: str) -> int:
        cached = self._output_sizes.get(uuid)
        if cached is not None:
            return cached
        with self._session() as s:
            if uuid in self._output_sizes:
                return self._output_sizes[uuid]
            record = s.get(AttemptRecord, uuid)
            size = record.output_size if record else 0
            self._output_sizes[uuid] = size
            return size

    # -- events --

    def add_event(self, uuid: str, event_type: str, detail: str | None = None) -> None:
        with self._session() as s:
            s.add(Event(attempt_uuid=uuid, event_type=event_type, detail=detail))

    def get_events(self, uuid: str) -> list[Event]:
        with self._session() as s:
            return list(
                s.exec(
                    select(Event).where(Event.attempt_uuid == uuid).order_by(Event.timestamp)
                ).all()  # type: ignore[arg-type]
            )

    # -- the ledger --

    def record_operation(self, ev: OperationEvent) -> OperationEvent:
        """Append one write; returns it with its seq."""
        lists = {k: json.dumps(getattr(ev, k)) for k in _LISTS}
        row = OperationRecord.model_validate({**ev.model_dump(exclude={"event", "seq"}), **lists})
        with self._session() as s:
            s.add(row)
            s.flush()
            return ev.model_copy(update={"seq": row.seq})

    def operations(
        self,
        job: str | None = None,
        layer: str | None = None,
        limit: int | None = None,
        **where: str,
    ) -> list[OperationEvent]:
        """Oldest first: the last `limit` writes that created or touched `job`,
        or belong to `layer`, or match `where` (column = value)."""
        q = select(OperationRecord)
        if job:
            needle = f'%"{job}"%'
            q = q.where(
                or_(
                    *(getattr(OperationRecord, k).like(needle) for k in _LISTS),
                    col(OperationRecord.trigger) == job,
                )
            )
        if layer:
            q = q.where(OperationRecord.layer == layer)
        for k, v in where.items():
            q = q.where(getattr(OperationRecord, k) == v)
        q = q.order_by(OperationRecord.seq.desc()).limit(limit)  # type: ignore[union-attr]
        with self._session() as s:
            rows = list(s.exec(q).all())
        return [_operation(r) for r in reversed(rows)]

    def created_by(self, kind: str, ref: str) -> OperationEvent | None:
        """The successful write that created a job (kind `created`) or an edge (`edges`)."""
        q = (
            select(OperationRecord)
            .where(
                getattr(OperationRecord, kind).like(f'%"{ref}"%'), OperationRecord.status == "ok"
            )
            .order_by(OperationRecord.seq)  # type: ignore[arg-type]
        )
        with self._session() as s:
            row = s.exec(q).first()
        return _operation(row) if row else None

    def expire_held(self):
        """Held writes live in memory: after a restart, the undecided are expired."""
        for held in self.operations(status="held"):
            if not self.operations(parent=held.id):
                expired = {"parent": held.id, "status": "expired", "timestamp": time.time()}
                self.record_operation(held.model_copy(update={"id": uuid4().hex[:12], **expired}))

    def explain(self, job: str) -> list[OperationEvent]:
        """Why a job exists, oldest first: the write that created it, then, for
        each write in the chain, the job whose event fired it, the write that
        created that edge, and the write it ran inside."""
        chain: dict[str, OperationEvent] = {}
        todo: list[tuple[str, str]] = [("created", job)]
        while todo:
            kind, ref = todo.pop()
            op = (
                next(iter(self.operations(id=ref)), None)
                if kind == "id"
                else self.created_by(kind, ref)
            )
            if op is None or op.id in chain:
                continue
            chain[op.id] = op
            todo += [
                (k, r)
                for k, r in (("created", op.trigger), ("edges", op.watcher), ("id", op.parent))
                if r
            ]
        return sorted(chain.values(), key=lambda o: o.seq)

    _MAX_BODY = 65536

    def post_message(
        self,
        job_uuid: str,
        from_name: str = "cli",
        body: str = "",
        msg_type: str = "",
        meta: dict[str, str] | None = None,
        priority: int = 0,
    ) -> int:
        rec = self.channel_post(
            mailbox_channel(job_uuid),
            body,
            sender=from_name,
            msg_type=msg_type,
            meta=meta,
            priority=priority,
        )
        return rec["id"]

    def read_inbox(
        self,
        job_uuid: str,
        *,
        unread_only: bool = False,
        mark_read: bool = False,
        msg_type: str | None = None,
        since: float | None = None,
        limit: int = 100,
    ) -> list[dict]:
        with self._session() as s:
            q = select(ChannelMessageRecord).where(
                ChannelMessageRecord.channel == mailbox_channel(job_uuid)
            )
            if unread_only:
                q = q.where(ChannelMessageRecord.delivered == 0)
            if msg_type is not None:
                q = q.where(ChannelMessageRecord.msg_type == msg_type)
            if since is not None:
                q = q.where(ChannelMessageRecord.ts >= since)
            q = q.order_by(ChannelMessageRecord.priority.desc(), ChannelMessageRecord.ts)  # type: ignore[arg-type]
            q = q.limit(limit)
            rows = list(s.exec(q).all())
            results = []
            for r in rows:
                results.append(
                    {
                        "id": r.id,
                        "job_uuid": job_uuid,
                        "from_name": r.sender,
                        "body": r.body,
                        "msg_type": r.msg_type,
                        "meta": json.loads(r.meta_json),
                        "priority": r.priority,
                        "sent_at": r.ts,
                        "delivered": bool(r.delivered),
                    }
                )
                if mark_read and not r.delivered:
                    r.delivered = 1
                    s.add(r)
            return results

    def purge_delivered(self, older_than_days: float = HISTORY_DAYS):
        cutoff = time.time() - older_than_days * 86400
        with self._session() as s:
            s.exec(  # type: ignore[call-overload]
                delete(ChannelMessageRecord).where(
                    ChannelMessageRecord.delivered == 1, ChannelMessageRecord.ts < cutoff
                )
            )

    # -- job metadata --

    def meta_set(self, job_uuid: str, values: dict[str, str]):
        now = time.time()
        with self._session() as s:
            for key, value in values.items():
                existing = s.get(JobMeta, (job_uuid, key))
                if existing:
                    existing.value = value
                    existing.updated_at = now
                    s.add(existing)
                else:
                    s.add(JobMeta(job_uuid=job_uuid, key=key, value=value, updated_at=now))

    def meta_get(self, job_uuid: str, key: str | None = None) -> dict[str, str]:
        with self._session() as s:
            if key is not None:
                rec = s.get(JobMeta, (job_uuid, key))
                return {key: rec.value} if rec else {}
            return {
                r.key: r.value
                for r in s.exec(select(JobMeta).where(JobMeta.job_uuid == job_uuid)).all()
            }

    def meta_delete(self, job_uuid: str, key: str):
        with self._session() as s:
            rec = s.get(JobMeta, (job_uuid, key))
            if rec:
                s.delete(rec)

    # -- resource holds --

    def put_hold(self, name: str, capacity: float, until: float):
        with self._session() as s:
            s.merge(HoldRecord(name=name, capacity=capacity, until=until))

    def drop_hold(self, name: str):
        with self._session() as s:
            if rec := s.get(HoldRecord, name):
                s.delete(rec)

    def holds(self) -> list[HoldRecord]:
        with self._session() as s:
            return list(s.exec(select(HoldRecord)).all())

    # -- clock --

    def put_clock(self, doc: str):
        with self._session() as s:
            s.merge(ClockRecord(doc=doc))

    def clock(self) -> str | None:
        with self._session() as s:
            return rec.doc if (rec := s.get(ClockRecord, 0)) else None

    # -- watchers --

    def insert_watcher(self, id: str, name: str | None, spec_doc: str, **fields: str):
        with self._session() as s:
            s.add(WatcherRecord(id=id, name=name, spec_doc=spec_doc, **fields))

    def get_watcher(self, id: str) -> WatcherRecord | None:
        with self._session() as s:
            rec = s.get(WatcherRecord, id)
            if rec:
                s.expunge(rec)
            return rec

    def list_watchers(self, status: str = "active") -> list[WatcherRecord]:
        with self._session() as s:
            results = list(
                s.exec(select(WatcherRecord).where(WatcherRecord.status == status)).all()
            )
            for rec in results:
                s.expunge(rec)
            return results

    def update_watcher(self, id: str, **fields: object):
        with self._session() as s:
            rec = s.get(WatcherRecord, id)
            if rec is None:
                return
            for k, v in fields.items():
                setattr(rec, k, v)
            s.add(rec)

    def delete_watcher(self, id: str):
        with self._session() as s:
            rec = s.get(WatcherRecord, id)
            if rec:
                s.delete(rec)

    # -- channels --

    def _next_seq(self, channel: str) -> int:
        if channel not in self._channel_seqs:
            with self._session() as s:
                row = s.exec(
                    select(ChannelMessageRecord.seq)
                    .where(ChannelMessageRecord.channel == channel)
                    .order_by(ChannelMessageRecord.seq.desc())  # type: ignore[arg-type]
                    .limit(1)
                ).first()
                self._channel_seqs[channel] = row or 0
        self._channel_seqs[channel] += 1
        return self._channel_seqs[channel]

    def channel_post(
        self,
        channel: str,
        body: str,
        sender: str = "",
        msg_type: str = "chat",
        retention: int = 0,
        meta: dict[str, str] | None = None,
        priority: int = 0,
    ) -> dict:
        if len(body) > self._MAX_BODY:
            raise ValueError(f"body exceeds {self._MAX_BODY} characters")
        seq = self._next_seq(channel)
        ts = time.time()
        rec = ChannelMessageRecord(
            channel=channel,
            sender=sender,
            body=body,
            msg_type=msg_type,
            ts=ts,
            seq=seq,
            meta_json=json.dumps(meta or {}),
            priority=priority,
        )
        with self._session() as s:
            s.add(rec)
            s.flush()
            s.refresh(rec)
            if retention > 0:
                s.exec(  # type: ignore[call-overload]
                    delete(ChannelMessageRecord).where(
                        ChannelMessageRecord.channel == channel,
                        ChannelMessageRecord.seq <= seq - retention,
                    )
                )
        return {"id": rec.id, "channel": channel, "seq": seq, "ts": ts}

    def _channel_query(self, channel: str, msg_type: str | None, since_seq: int = 0):
        q = select(ChannelMessageRecord).where(
            ChannelMessageRecord.channel == channel, ChannelMessageRecord.seq > since_seq
        )
        return q if msg_type is None else q.where(ChannelMessageRecord.msg_type == msg_type)

    def channel_read(
        self,
        channel: str,
        *,
        since_seq: int = 0,
        msg_type: str | None = None,
        limit: int = 100,
    ) -> list[dict]:
        """Oldest first, from `since_seq`."""
        q = self._channel_query(channel, msg_type, since_seq).order_by(ChannelMessageRecord.seq)  # type: ignore[arg-type]
        return self._channel_rows(q.limit(limit))

    def channel_tail(
        self, channel: str, *, msg_type: str | None = None, limit: int = 100
    ) -> list[dict]:
        """The newest `limit` messages, newest first."""
        q = self._channel_query(channel, msg_type).order_by(ChannelMessageRecord.seq.desc())  # type: ignore[attr-defined]
        return self._channel_rows(q.limit(limit))

    def channel_count(self, channel: str, *, msg_type: str | None = None) -> int:
        from sqlalchemy import func

        q = self._channel_query(channel, msg_type).with_only_columns(func.count())
        with self._session() as s:
            return s.exec(q).one()  # type: ignore[return-value]

    def _channel_rows(self, q) -> list[dict]:
        with self._session() as s:
            return [
                {
                    "id": r.id,
                    "channel": r.channel,
                    "sender": r.sender,
                    "body": r.body,
                    "msg_type": r.msg_type,
                    "ts": r.ts,
                    "seq": r.seq,
                    "meta": json.loads(r.meta_json),
                }
                for r in s.exec(q).all()
            ]

    def channel_max_seq(self, channel: str) -> int:
        return self._channel_seqs.get(channel, 0)
