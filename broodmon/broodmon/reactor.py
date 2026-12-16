"""Unified watcher runtime -- single reconciler over RuntimeEvent."""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import threading
import time
import uuid as _uuid
import weakref
from collections.abc import Iterable
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from dracon import SymbolTable
from dracon.representer import RepresenterError

from .conditions import (
    CondContext,
    assert_retrospective,
    condition_contains,
    extract_merged,
    until_deadline,
)
from .edges import Edge, _coerce_edge
from .events import MetaEvent, RuntimeEvent, StatusEvent, TickEvent
from .filters import FilterCallable
from .model import evaluate, expression
from .runtime_ctx import runtime_scope
from .selectors import matches_selector

if TYPE_CHECKING:
    from .fire import FireContext
    from .queue import JobQueue
    from .store import BroodmonStore

log = logging.getLogger(__name__)

TICK_SECONDS = 1.0  # bounds schedule / quiet / screen latency


@dataclass
class ActiveWatcher:
    spec: Edge
    id: str = field(default_factory=lambda: str(_uuid.uuid4()))
    watch_uuid: str = ""  # set only when the source names exactly one job
    state: dict[str, object] = field(default_factory=dict)
    last_reconciled_at: float = 0.0
    last_fired_at: float = 0.0
    # debounce: the latest admitted (ops, vars, scope), fired once the source is quiet
    pending: tuple[list, dict, str] | None = None
    pending_at: float = 0.0
    reconciling: bool = False
    fired: bool = False
    compose_depth: int = 0
    vars: dict[str, object] = field(default_factory=dict)  # lexical scope captured at add

    @property
    def label(self) -> str:
        return self.spec.name or self.id

    def scope(self, event: RuntimeEvent) -> str:
        """The job an event is about: its own uuid, else the single watched job."""
        return getattr(event, "uuid", "") or self.watch_uuid

    def cond_ctx(
        self,
        queue,
        store,
        scope_uuid: str = "",
        named_filters: dict[str, FilterCallable] | None = None,
    ) -> CondContext:
        return CondContext(
            queue=queue,
            store=store,
            scope_uuid=scope_uuid,
            selector=self.spec.source,
            state=self.state,
            vars=dict(self.vars),
            named_filters=named_filters,
        )


def _fires_exhausted(aw: ActiveWatcher) -> bool:
    mf = aw.spec.max_fires
    return mf is not None and int(aw.state.get("_fire_count", 0)) >= mf  # type: ignore[arg-type]


async def _tick(ref: weakref.ref[WatcherEngine]) -> None:
    """Drive time conditions and end resource holds; keeps only a weak ref so a
    dropped engine stops."""
    while True:
        await asyncio.sleep(TICK_SECONDS)
        engine = ref()
        if engine is None or engine._closed:
            return
        try:
            engine._queue.expire_holds()
            if engine._watchers:
                engine.handle_event(TickEvent())
        except Exception:
            log.exception("tick failed")
        del engine


class WatcherEngine:
    def __init__(
        self,
        queue: JobQueue,
        store: BroodmonStore | None = None,
        named_filters: dict[str, FilterCallable] | None = None,
        channel_retention: dict[str, int] | None = None,
        review: str | None = None,
    ):
        self._queue = queue
        self._review = review
        self.held: dict[int, tuple[object, FireContext]] = {}  # by ledger seq, until decided
        self._store = store or queue.store
        assert queue._vocabulary is not None
        self._vocabulary: SymbolTable = queue._vocabulary
        # a compose adds the names they lack (JobQueue.commit)
        self.named_filters = dict(named_filters or {})
        self.channel_retention = dict(channel_retention or {})
        self._watchers: dict[str, ActiveWatcher] = {}
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._own_loop = False
        self._closed = False
        self._inflight: set[Future] = set()
        self._fire_ctx: FireContext | None = None
        queue.add_event_listener(self.handle_event)

    # -- the engine's event loop: fires and ticks run here --

    def attach(self, loop: asyncio.AbstractEventLoop):
        """Run fires and ticks on a host loop (the daemon's) instead of our own."""
        self._loop = loop
        asyncio.run_coroutine_threadsafe(_tick(weakref.ref(self)), loop)

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None or self._loop.is_closed():
            self._loop, self._own_loop = asyncio.new_event_loop(), True
            threading.Thread(target=self._loop.run_forever, daemon=True).start()
            asyncio.run_coroutine_threadsafe(_tick(weakref.ref(self)), self._loop)
        return self._loop

    def close(self):
        self._closed = True
        if self._own_loop and self._loop:
            self._loop.call_soon_threadsafe(self._loop.stop)

    def busy(self) -> bool:
        """Fires still in flight, or unfired all-done edges that may compose
        more jobs: the queue isn't done while either holds. An all-done edge
        whose source selects no job can never fire, so it holds nothing up."""
        if any(not f.done() for f in list(self._inflight)):
            return True
        if any(aw.pending for aw in list(self._watchers.values())):
            return True
        return any(
            not (aw.spec.disabled or _fires_exhausted(aw))
            and condition_contains(aw.spec.condition, "all_done")
            and (aw.spec.source is None or bool(self._source_jobs(aw)))
            for aw in list(self._watchers.values())
        )

    def _base_fire_ctx(self) -> FireContext:
        if self._fire_ctx is None:
            from .fire import FireContext

            self._fire_ctx = FireContext(
                queue=self._queue,
                store=self._store,
                vocabulary=self._vocabulary,
                engine=self,
                named_filters=self.named_filters,
                channel_retention=self.channel_retention,
                review=self._review,
            )
        return self._fire_ctx

    # -- registry --

    def mark_composed(self, uuids: Iterable[str], depth: int):
        composed = set(uuids)
        for w in list(self._watchers.values()):
            if w.compose_depth == 0 and w.watch_uuid in composed:
                w.compose_depth = depth

    def add(self, spec, restore_id: str | None = None, vars: dict | None = None) -> str:
        """Register an edge. `vars` is the lexical scope it was composed in: its
        own fires see those names, shadowed by their own event and captures."""
        if restore_id and restore_id in self._watchers:
            raise ValueError(f"watcher already loaded: {restore_id}")
        edge = _coerce_edge(spec)
        if edge.until is not None and not isinstance(edge.until, (float, str)):
            assert_retrospective(edge.until)
        if vars and edge.source:
            scope = runtime_scope(self._queue, self._store, vars)
            edge = edge.model_copy(update={"source": evaluate(edge.source, scope)})
        aw = ActiveWatcher(spec=edge, vars=dict(vars or {}))
        if restore_id:
            aw.id = restore_id
        src = edge.source
        if src and len(src.jobs) == 1 and not (src.groups or src.tags or src.status_in or src.meta):
            if (cmd := self._queue.resolve_job(src.jobs[0])) and cmd.uuid:
                aw.watch_uuid = cmd.uuid
        if self._store and restore_id and (rec := self._store.get_watcher(restore_id)):
            try:
                aw.state = json.loads(rec.state_json)
            except (json.JSONDecodeError, TypeError):
                pass
            aw.last_reconciled_at = rec.last_reconciled_at or 0.0
            aw.last_fired_at = rec.last_fired_at or 0.0
        if (deadline := until_deadline(edge.until, time.time())) is not None:
            aw.state.setdefault("_deadline", deadline)  # restored state keeps its window
        if edge.name and not restore_id:
            self.retract_by_name(edge.name)  # named add is idempotent, like compose
        self._watchers[aw.id] = aw
        self._ensure_loop()
        if self._store and not restore_id:
            from .protocol import dump_doc

            try:
                self._store.insert_watcher(
                    aw.id,
                    edge.name,
                    dump_doc(edge, self._vocabulary),
                    vars_doc=dump_doc(aw.vars, self._vocabulary) if aw.vars else "",
                    state_json=json.dumps(aw.state, sort_keys=True, default=str),
                )
            except RepresenterError as e:
                log.warning("edge %s not persisted, active this session only: %s", aw.label, e)
        log.info("watcher added: %s (%s)", aw.label, aw.id)
        if not restore_id:
            self._catchup(aw)
        return aw.id

    def _catchup(self, aw: ActiveWatcher):
        # covers the race where a job completes before its edge is registered
        if aw.spec.disabled or _fires_exhausted(aw) or not aw.spec.source:
            return
        for cmd in self._queue.iter_jobs():
            if not matches_selector(cmd, aw.spec.source, self._store):
                continue
            self._on_event(aw, StatusEvent(uuid=cmd.uuid, status=cmd.get_status()), time.time())
            if _fires_exhausted(aw):
                return

    def retract_by_name(self, name: str) -> bool:
        aw = next((w for w in self._watchers.values() if w.spec.name == name), None)
        if aw:
            self.retract(aw)
        return aw is not None

    def retract(self, aw: ActiveWatcher):
        aw.spec.disabled = True  # a fire already scheduled sees it gone
        self.remove(aw.id)
        log.info("retracted edge %s", aw.label)

    def find(self, ref: str) -> ActiveWatcher | None:
        """By id, unique id prefix, or name."""
        return self.get(ref) or next(
            (w for w in self._watchers.values() if w.spec.name == ref), None
        )

    def remove(self, watcher_id: str) -> bool:
        aw = self.get(watcher_id)
        if aw is None:
            return False
        del self._watchers[aw.id]
        if self._store:
            self._store.delete_watcher(aw.id)
        return True

    def list(self) -> list[ActiveWatcher]:
        return list(self._watchers.values())

    def get(self, watcher_id: str) -> ActiveWatcher | None:
        """By id or unique id prefix -- listings print short ids."""
        if aw := self._watchers.get(watcher_id):
            return aw
        hits = [
            aw for wid, aw in self._watchers.items() if watcher_id and wid.startswith(watcher_id)
        ]
        return hits[0] if len(hits) == 1 else None

    def _exhaust(self, aw: ActiveWatcher, vars: dict, self_uuid: str = ""):
        aw.spec.disabled = True
        if self._store:
            self._store.update_watcher(aw.id, status="exhausted")
        for op in aw.spec.then:
            self._execute_operation(op, vars, aw, self_uuid)

    # -- events --

    def handle_event(self, event: RuntimeEvent):
        if self._closed or event.event in ("operation", "clock"):  # neither the record of fires nor a clock change triggers one
            return
        now = time.time()
        for aw in list(self._watchers.values()):
            self._flush_debounced(aw, now)
            self._on_event(aw, event, now)

    def _flush_debounced(self, aw: ActiveWatcher, now: float):
        with self._lock:
            pending = aw.pending if now - aw.pending_at >= aw.spec.debounce else None
            if pending:
                aw.pending = None
        if pending and not (aw.spec.disabled or _fires_exhausted(aw)):
            self._fire(aw, *pending)

    def _on_event(self, aw: ActiveWatcher, event: RuntimeEvent, now: float):
        if aw.spec.disabled or _fires_exhausted(aw) or aw.reconciling:
            return
        if now > aw.state.get("_deadline", float("inf")):  # type: ignore[operator]
            log.info("watcher %s expired (until=%s)", aw.label, aw.spec.until)
            self._exhaust(aw, dict(aw.vars))
            return
        for scope in self._scopes(aw, event):
            ctx = aw.cond_ctx(self._queue, self._store, scope, self.named_filters)
            if not aw.spec.condition.matches(event, ctx):
                continue
            if self._until_met(aw, scope):
                log.info("watcher %s until-condition met", aw.label)
                self._exhaust(aw, dict(aw.vars), scope)
                return
            if aw.spec.cooldown and aw.last_fired_at and now - aw.last_fired_at < aw.spec.cooldown:
                return
            for line in ctx.hits or [None]:  # one fire per matching output line
                if aw.spec.disabled or _fires_exhausted(aw):
                    return
                self._reconcile(aw, event, ctx, line)

    def _scopes(self, aw: ActiveWatcher, event: RuntimeEvent) -> list[str]:
        """The jobs an event is about: its own. A tick names none: a condition that
        judges one job (quiet, screen) is asked for each live job the source selects
        at that moment, any other for the one job its source names."""
        if uuid := getattr(event, "uuid", ""):
            return [uuid]
        cond = aw.spec.condition
        judges = condition_contains(cond, "quiet") or condition_contains(cond, "screen")
        if event.event == "tick" and judges:
            return [c.uuid for c in self._source_jobs(aw) if c.is_running()]
        return [aw.watch_uuid]

    def force_reconcile(self, watcher_id: str):
        if aw := self.get(watcher_id):
            event = TickEvent()
            self._reconcile(aw, event, aw.cond_ctx(self._queue, self._store, aw.scope(event)))

    def _until_met(self, aw: ActiveWatcher, scope: str) -> bool:
        """A retrospective until holds for the event's job; on job-less events
        (ticks, posts) for any job the source selects."""
        cond = aw.spec.until
        if cond is None or isinstance(cond, (float, str)) or not self._store:
            return False
        scopes = [scope] if scope else [c.uuid for c in self._source_jobs(aw) if c.uuid]
        return any(
            cond.holds(aw.cond_ctx(self._queue, self._store, s, self.named_filters))  # type: ignore[union-attr]
            for s in scopes or [""]
        )

    def _source_jobs(self, aw: ActiveWatcher) -> list:
        src = aw.spec.source
        return [c for c in self._queue.iter_jobs() if src and matches_selector(c, src, self._store)]

    # -- reconcile --

    def _reconcile(
        self, aw: ActiveWatcher, event: RuntimeEvent, ctx: CondContext, line: str | None = None
    ):
        with self._lock:
            if aw.reconciling:
                return
            aw.reconciling = True
        try:
            ops = aw.spec.condition.plan(event, ctx, aw.spec.operations)
            aw.last_reconciled_at = time.time()
            scope = ctx.scope_uuid
            captured = self._extract_vars(aw, scope, line)
            if captured and scope and self._store:
                self._store.meta_set(scope, captured)
                for k, v in captured.items():
                    self._queue.emit_event(MetaEvent(uuid=scope, key=k, value=v))
            if not ops:
                return
            vars = {**ctx.vars, "event": event, **captured}
            if aw.spec.when:
                try:
                    if not expression(aw.spec.when, runtime_scope(self._queue, self._store, vars)):
                        return
                except Exception as e:  # fail closed, but loudly: likely a typo
                    log.warning("watcher %s when-guard failed, skipping: %s", aw.label, e)
                    return
            if aw.spec.debounce:  # only admitted events restart the quiet window
                aw.pending, aw.pending_at = (ops, vars, scope), aw.last_reconciled_at
                return
            self._fire(aw, ops, vars, scope)
        except Exception:
            log.exception("watcher %s reconcile failed", aw.label)
        finally:
            aw.reconciling = False

    def _fire(self, aw: ActiveWatcher, ops: list, vars: dict, scope: str):
        aw.state["_fire_count"] = int(aw.state.get("_fire_count", 0)) + 1  # type: ignore[arg-type]
        for op in ops:
            self._execute_operation(op, vars, aw, scope)
        aw.fired = True
        aw.last_fired_at = time.time()
        if _fires_exhausted(aw):
            self._exhaust(aw, vars, scope)
        if self._store:
            self._store.update_watcher(
                aw.id,
                state_json=json.dumps(aw.state, sort_keys=True, default=str),
                last_reconciled_at=aw.last_reconciled_at,
                last_fired_at=aw.last_fired_at,
            )

    def _extract_vars(self, aw: ActiveWatcher, scope: str, line: str | None) -> dict[str, str]:
        """Each capture from the matching output line when it has one, else
        from the job's whole output (last match)."""
        if not (aw.spec.extract and self._store and scope):
            return {}
        full = functools.cache(lambda: self._store.read_full_output(scope).decode(errors="replace"))  # type: ignore[union-attr]
        vars: dict[str, str] = {}
        for name, extractor in aw.spec.extract.items():
            got = extract_merged(name, extractor, line, self.named_filters) if line else {}
            vars.update(got or extract_merged(name, extractor, full(), self.named_filters))
        return vars

    # -- operation execution --

    def _execute_operation(self, op, vars: dict, aw: ActiveWatcher, self_uuid: str = ""):
        ctx = self._base_fire_ctx().with_source(
            label=f"watcher:{aw.label}",
            job_uuid=self_uuid or None,
            vars=vars,
            compose_depth=aw.compose_depth,
            watcher=aw.id,
            origin=aw.spec.origin,
        )
        try:
            asyncio.get_running_loop()
        except RuntimeError:  # a plain synchronous caller: fire in-thread, as it waits
            future: Future = Future()
            try:
                future.set_result(asyncio.run(ctx.fire(op)))
            except Exception as e:
                future.set_exception(e)
            return _report(aw, op, future)
        # an event-loop caller (the queue's worker, a tick) must not block, and its
        # loop may end first: the fire runs on the engine's loop, tracked by busy()
        future = asyncio.run_coroutine_threadsafe(ctx.fire(op), self._ensure_loop())
        self._inflight.add(future)
        future.add_done_callback(lambda f: (self._inflight.discard(f), _report(aw, op, f)))


def _report(aw: ActiveWatcher, op: object, f: Future):
    """A fire's failure is logged, never lost with a dropped future."""
    if f.cancelled():
        return
    if exc := f.exception():
        log.error("watcher %s op %s raised: %r", aw.label, type(op).__name__, exc)
    elif err := getattr(f.result(), "error", None):
        log.error("watcher %s op %s failed: %s", aw.label, type(op).__name__, err)
