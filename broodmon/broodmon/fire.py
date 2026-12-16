"""Unified write dispatcher: single fire path for wire and reactor.

FireContext holds the runtime handles (queue, store, engine, vocabulary)
that operation handlers need. The _FIRE registry maps operation types to
async handlers. Every write mutation flows through FireContext.fire.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING

from dracon import SymbolTable, compose, construct
from dracon.deferred import DeferredNode
from pydantic import BaseModel

from .admission import Effect, Origin, Refused
from .conditions import extract_merged, parse_until, until_deadline
from .events import OperationEvent, OperationStatus
from .model import evaluate, expression
from .operations import (
    ApproveOperation,
    CloneOperation,
    CollectOperation,
    ComposeOperation,
    DenyOperation,
    InteractOperation,
    KillOperation,
    LogOperation,
    MetaOperation,
    PauseOperation,
    PopOperation,
    PostOperation,
    ReadyOperation,
    ResumeOperation,
    RetractOperation,
    SetResourceOperation,
    SleepOperation,
    SubmitOperation,
)
from .protocol import (
    CountResponse,
    ErrorResponse,
    HeldResponse,
    InteractResponse,
    ListResponse,
    OkResponse,
    PostResponse,
    StatusResponse,
    SubmitResponse,
    encode_bytes,
)

if TYPE_CHECKING:
    from .events import RuntimeEvent
    from .filters import FilterCallable
    from .queue import JobQueue, Plan
    from .reactor import WatcherEngine
    from .store import BroodmonStore

log = logging.getLogger(__name__)


@dataclass
class FireContext:
    """Runtime context for executing a write operation.

    One base `FireContext` lives on the `WatcherEngine` (the daemon fires wire
    ops through the same one). `with_source()` derives a per-fire ctx carrying
    the triggering job uuid (`self`), the lexical vars, and a source label.
    """

    queue: JobQueue
    store: BroodmonStore | None
    vocabulary: SymbolTable
    engine: WatcherEngine | None = None
    named_filters: dict[str, FilterCallable] | None = None
    triggering_job_uuid: str | None = None
    triggering_event: RuntimeEvent | None = None
    channel_retention: dict[str, int] = field(default_factory=dict)
    vars: dict[str, object] = field(default_factory=dict)  # lexical: event, captures, ...
    source_label: str = "wire"
    compose_depth: int = 0
    origin: Origin = field(default_factory=Origin)
    watcher: str | None = None  # the edge firing, if any
    parent: str | None = None  # the op this one runs inside
    effect: Effect = field(default_factory=Effect)  # this fire's, fresh per fire
    review: str | None = None  # ExecutionConfig.review: which writes wait for a human
    reviewed: bool = False  # an approved write, applied: not reviewed again

    def with_source(
        self,
        *,
        label: str,
        job_uuid: str | None,
        vars: dict[str, object],
        event: RuntimeEvent | None = None,
        compose_depth: int = 0,
        watcher: str | None = None,
        origin: Origin | None = None,
    ) -> FireContext:
        return replace(
            self,
            source_label=label,
            triggering_job_uuid=job_uuid,
            triggering_event=event,
            vars=vars,
            compose_depth=compose_depth,
            watcher=watcher,
            origin=origin or Origin(),
        )

    def with_origin(self, origin: Origin) -> FireContext:
        return replace(self, origin=origin)

    async def fire(self, op: object) -> BaseModel:
        if self.queue.closed:
            return ErrorResponse(error="work has ended")
        resolved = self._resolve(op)
        if resolved is None:
            return OkResponse()
        handler = _FIRE.get(type(resolved))
        if handler is None:
            return ErrorResponse(error=f"no fire handler for {type(resolved).__name__}")
        # an op may name the layer it grows or pops; it writes as that layer
        layer = getattr(resolved, "layer", None) or self.origin.layer
        ctx = replace(self, effect=Effect(), origin=self.origin.model_copy(update={"layer": layer}))
        if ctx._wants_review(resolved):
            return ctx._hold(resolved)
        try:
            resp, status = await handler(resolved, ctx), None
        except Refused as e:
            resp, status = ErrorResponse(error=f"refused: {e}"), "refused"
        except Exception as e:  # a write that cannot apply fails: answered, and recorded
            resp, status = ErrorResponse(error=str(e)), None
        ctx._record(resolved, resp, status)
        return resp

    def _wants_review(self, op: object) -> bool:
        decision = isinstance(op, (ApproveOperation, DenyOperation))  # never itself reviewed
        if self.review is None or self.reviewed or decision:
            return False
        return bool(expression(self.review, {"op": op, "origin": self.origin}))

    def _hold(self, op: object) -> BaseModel:
        held = self._record(op, OkResponse(), "held")
        assert held, "review needs a store: held writes live in the ledger"
        _engine_for(self).held[held.seq] = (op, self)
        return HeldResponse(seq=held.seq)

    def _record(
        self, op: object, resp: BaseModel, status: OperationStatus | None
    ) -> OperationEvent | None:
        from .store import dump_spec

        if not self.store:
            return None
        error = getattr(resp, "error", None)
        ev = OperationEvent(
            id=self.effect.id,
            parent=self.parent,
            actor=self.origin.actor,
            source=self.source_label,
            layer=self.origin.layer,
            watcher=self.watcher,
            trigger=self.triggering_job_uuid,
            type=getattr(op, "type", type(op).__name__),
            op=dump_spec(op),
            status=status or ("failed" if isinstance(resp, ErrorResponse) else "ok"),
            error=error,
            created=self.effect.created,
            edges=self.effect.edges,
            affected=self.effect.affected,
        )
        recorded = self.store.record_operation(ev)
        self.queue.emit_event(recorded)
        return recorded

    def _resolve(self, op: object) -> object:
        """Construct deferred parts, then evaluate the op's runtime expressions.
        A Submit/Compose payload is not evaluated here: its jobs and edges
        capture `vars` and evaluate in their own scope (job start, edge fire)."""
        from .runtime_ctx import runtime_scope

        scope = runtime_scope(self.queue, self.store, self.vars)
        table = SymbolTable()
        for k, v in scope.items():
            table[k] = v
        table = table.overlay(self.vocabulary)
        op = _resolve_deferred(op, table)
        if not isinstance(op, BaseModel):
            return op
        updates = {}
        for name in type(op).model_fields:
            val = getattr(op, name)
            new = _resolve_deferred(val, table)
            if name not in _SCOPED:
                new = evaluate(new, scope)
            if new is not val:
                updates[name] = new
        return op.model_copy(update=updates) if updates else op


_SCOPED = frozenset({"spec", "ops"})


def _resolve_deferred(value: object, table: SymbolTable) -> object:
    return construct(compose(value, context=table)) if isinstance(value, DeferredNode) else value


def _select_targets(op, ctx: FireContext) -> list | ErrorResponse:
    """Resolve an operation's Selector through the one queue.select path."""
    try:
        targets = ctx.queue.select(op.select, self_uuid=ctx.triggering_job_uuid)
    except ValueError as e:
        return ErrorResponse(error=str(e))
    ctx.origin.check(targets, ctx.store)
    ctx.effect.affected = [c.uuid for c in targets if c.uuid]
    return targets


# -- fire handlers --


def _engine_for(ctx: FireContext) -> WatcherEngine:
    return ctx.engine or ctx.queue._ensure_watcher_engine()


async def _fire_submit(op: SubmitOperation, ctx: FireContext) -> BaseModel:
    """Submit is compose-of-one-job: then:/on_*: edges hoist, names replace.
    A spec with schedule: becomes a time-condition edge instead."""
    from .commands import Schedule

    spec = op.spec
    schedule_data = None
    if isinstance(spec, dict):
        spec = {**spec}
        schedule_data = spec.pop("schedule", None)
    if schedule_data is not None:
        edge = Schedule.model_validate(schedule_data).to_edge(spec, ctx.queue.clock)  # type: ignore[arg-type]
        [edge_id] = _merge({"edges": [edge]}, ctx, op.replace).edge_ids
        log.info("%s scheduled %s as time edge %s", ctx.source_label, edge.name, edge_id)
        return SubmitResponse(uuid=edge_id)
    [job] = _merge({"jobs": [spec]}, ctx, op.replace).jobs
    log.info("%s submitted job %s", ctx.source_label, job.uuid)
    return SubmitResponse(uuid=job.uuid)


def _merge(spec: object, ctx: FireContext, replace: bool) -> Plan:
    """Plan, then commit: the one way an operation adds jobs and edges."""
    plan = ctx.queue.plan(spec, ctx.source_label, ctx.vars, replace, ctx.origin)
    ctx.queue.commit(plan)
    ctx.effect.created = [a.uuid for a in plan.jobs if a.uuid]
    ctx.effect.edges = plan.edge_ids
    ctx.effect.affected = [e.uuid for e in plan.replaced if e.uuid]
    return plan


async def _fire_kill(op: KillOperation, ctx: FireContext) -> BaseModel:
    from .projections import JobSnapshot

    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if not targets:
        if op.select.jobs:
            return ErrorResponse(error=f"unknown job: {', '.join(op.select.jobs)}")
        return CountResponse(total=0)
    for cmd in targets:
        cmd.cancel()
    log.info("%s killed %d job(s)", ctx.source_label, len(targets))
    if op.single_job:  # answered by what was asked, never by how many matched
        cmd = targets[-1]
        return StatusResponse(
            uuid=cmd.uuid,
            status=cmd.get_status(),
            jobs=[JobSnapshot.from_attempt(cmd)],
        )
    return CountResponse(total=len(targets))


async def _fire_toggle(op, ctx: FireContext, verb: str) -> BaseModel:
    if op.select is None:
        if ctx.origin.scope:
            raise Refused(f"the whole queue is outside the scope of {ctx.origin.actor}")
        getattr(ctx.queue, f"{verb}_queue")()
        log.info("%s %sd queue", ctx.source_label, verb)
        return OkResponse()
    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if not targets and op.select.jobs:
        return ErrorResponse(error=f"unknown job: {', '.join(op.select.jobs)}")
    changed = 0
    for cmd in targets:
        was = cmd.is_paused()
        getattr(cmd, verb)()
        changed += was != cmd.is_paused()
    log.info("%s %sd %d job(s)", ctx.source_label, verb, changed)
    if op.single_job:
        return OkResponse()
    return CountResponse(total=changed)


async def _fire_pause(op: PauseOperation, ctx: FireContext) -> BaseModel:
    return await _fire_toggle(op, ctx, "pause")


async def _fire_resume(op: ResumeOperation, ctx: FireContext) -> BaseModel:
    return await _fire_toggle(op, ctx, "resume")


async def _fire_log(op: LogOperation, ctx: FireContext) -> BaseModel:
    log.info("%s: %s", ctx.source_label, op.message)
    return OkResponse()


async def _fire_post(op: PostOperation, ctx: FireContext) -> BaseModel:
    from .events import ChannelPostEvent, MailboxEvent

    if not ctx.store:
        return ErrorResponse(error="post: no store available")
    sender = op.from_name or "watcher"
    if op.channel:
        info = ctx.store.channel_post(
            op.channel,
            op.body,
            sender=sender,
            msg_type=op.msg_type,
            retention=ctx.channel_retention.get(op.channel, 0),
            meta=op.meta,
        )
        ctx.queue.emit_event(
            ChannelPostEvent(
                channel=op.channel,
                seq=info["seq"],
                sender=sender,
                body=op.body,
                msg_type=op.msg_type,
                meta=op.meta,
                ts=info["ts"],
            )
        )
        log.info("%s posted to channel %s", ctx.source_label, op.channel)
        return PostResponse(message_id=info["seq"])
    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if not targets and op.single_job:
        return ErrorResponse(error=f"unknown job: {op.single_job}")
    ids: list[int] = []
    for cmd in targets:
        if cmd and cmd.uuid:
            mid = ctx.store.post_message(
                cmd.uuid,
                from_name=sender,
                body=op.body,
                msg_type=op.msg_type,
                meta=op.meta or None,
                priority=op.priority,
            )
            ids.append(mid)
            ctx.queue.emit_event(
                MailboxEvent(
                    uuid=cmd.uuid,
                    message_id=mid,
                    sender=sender,
                    body=op.body,
                    msg_type=op.msg_type,
                    meta=op.meta,
                    priority=op.priority,
                )
            )
    log.info("%s posted to %d jobs", ctx.source_label, len(targets))
    if op.single_job:
        return PostResponse(message_id=ids[-1])
    return PostResponse(message_ids=ids)


async def _fire_meta(op: MetaOperation, ctx: FireContext) -> BaseModel:
    if not ctx.store:
        return ErrorResponse(error="meta: no store available")
    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if not targets:
        return ErrorResponse(error=f"meta: no jobs match {op.select}")
    for cmd in targets:
        if not cmd.uuid:
            continue
        if op.values:
            ctx.store.meta_set(cmd.uuid, op.values)
            for k, v in op.values.items():
                _emit_meta_event(ctx, cmd.uuid, k, v)
        for k in op.delete_keys:
            ctx.store.meta_delete(cmd.uuid, k)
            _emit_meta_event(ctx, cmd.uuid, k, "")
    log.info(
        "%s meta on %d job(s): set=%s del=%s",
        ctx.source_label,
        len(targets),
        op.values,
        op.delete_keys,
    )
    return OkResponse()


def _emit_meta_event(ctx: FireContext, job_uuid: str, key: str, value: str) -> None:
    from .events import MetaEvent

    ctx.queue.emit_event(MetaEvent(uuid=job_uuid, key=key, value=value))


async def _fire_interact(op: InteractOperation, ctx: FireContext) -> BaseModel:
    from pydantic import TypeAdapter

    from .status import TERMINAL_STATUSES
    from .conditions import EdgeCondition
    from .interaction import InteractionError, interact as interaction_interact, send_input

    if op.until is None:
        targets = _select_targets(op, ctx)
        if isinstance(targets, ErrorResponse):
            return targets
        last_err: InteractionError | None = None
        count = 0
        for cmd in targets:
            if not cmd.process or not cmd.process.is_running():
                continue
            try:
                send_input(cmd, input=op.input, keypress=op.keypress, enter=op.enter)
            except InteractionError as e:
                last_err = e
                log.warning("%s interact-sync failed for %s: %s", ctx.source_label, cmd.uuid, e)
                continue
            count += 1
        if count == 0:
            return ErrorResponse(error=str(last_err or f"no running job matches {op.select}"))
        log.info("%s interact-sync into %d targets", ctx.source_label, count)
        offset = (
            ctx.store.get_output_size(targets[0].uuid)
            if targets and ctx.store and targets[0].uuid
            else 0
        )
        return InteractResponse(data=encode_bytes(b""), offset=offset, match_info=None)

    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if len(targets) != 1:
        return ErrorResponse(
            error=f"interact with until: needs exactly one job, matched {len(targets)}"
        )
    cmd = targets[0]
    ref = cmd.uuid

    until: EdgeCondition = (
        op.until  # type: ignore[assignment]
        if hasattr(op.until, "model_dump")
        else TypeAdapter(EdgeCondition).validate_python(op.until)
    )
    needs_running = not (hasattr(until, "type") and until.type in ("meta", "post"))
    if needs_running and cmd.get_status() in TERMINAL_STATUSES:
        return ErrorResponse(error=f"job already finished ({cmd.get_status().value})")
    if needs_running and (not cmd.process or not cmd.process.is_running()):
        return ErrorResponse(error=f"job not running: {ref}")

    try:
        delta, end_offset, result = await interaction_interact(
            ctx.queue,
            cmd,
            input=op.input,
            keypress=op.keypress,
            enter=op.enter,
            confirm_paste=op.confirm_paste,
            confirm_delay=op.confirm_delay,
            until=until,
            timeout=op.timeout,
            named_filters=ctx.named_filters,
            store=ctx.store,
        )
    except InteractionError as e:
        return ErrorResponse(error=str(e))
    match_info = result.model_dump(exclude_none=True) if result else None
    log.info("%s interact completed on %s", ctx.source_label, ref)
    return InteractResponse(data=encode_bytes(delta), offset=end_offset, match_info=match_info)


def _clone_one(head, op: CloneOperation, ctx: FireContext):
    """The next attempt of a lineage, within the op's budget; `Refused` past it."""
    if op.max is not None and head.generation >= op.max:
        raise Refused(f"{head}: clone budget spent ({head.generation} of max {op.max})")
    clone = ctx.queue.clone_attempt(head, delay=op.delay or 0, actor=ctx.origin.actor)
    log.info("%s cloned %s -> %s", ctx.source_label, head.uuid, clone.uuid)
    return clone


async def _fire_clone(op: CloneOperation, ctx: FireContext) -> BaseModel:
    """Each selected lineage once. Refused, with every reason, when none could be."""
    from .commands import lineage_heads
    from .projections import JobSnapshot

    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if not targets:
        return ErrorResponse(error=f"clone: no jobs match {op.select}")
    clones, refusals = [], []
    for head in lineage_heads(ctx.queue.lineage_head(t) for t in targets):
        try:
            clones.append(_clone_one(head, op, ctx))
        except Refused as e:
            refusals.append(str(e))
    if refusals:
        log.info("%s clone declined: %s", ctx.source_label, "; ".join(refusals))
    if not clones:
        raise Refused("; ".join(refusals))
    ctx.effect.created = [c.uuid for c in clones]
    if op.single_job:
        return SubmitResponse(uuid=clones[0].uuid)
    return ListResponse(jobs=[JobSnapshot.from_attempt(c) for c in clones])


async def _fire_sleep(op: SleepOperation, ctx: FireContext) -> BaseModel:
    import asyncio

    await asyncio.sleep(op.duration)
    return OkResponse()


async def _fire_compose(op: ComposeOperation, ctx: FireContext) -> BaseModel:
    from .projections import JobSnapshot

    if ctx.compose_depth >= op.max_depth:
        log.warning("%s: max compose depth reached (%d)", ctx.source_label, op.max_depth)
        return ErrorResponse(error=f"max compose depth {op.max_depth} reached")

    if op.ops:
        sub_ctx = replace(ctx, compose_depth=ctx.compose_depth + 1, parent=ctx.effect.id)
        new_uuids: list[str] = []
        for sub in op.ops:
            resp = await sub_ctx.fire(sub)
            if isinstance(resp, ErrorResponse):
                return resp
            uuid = getattr(resp, "uuid", None)
            if uuid:
                new_uuids.append(uuid)
        cmds = [ctx.queue.get_job(u) for u in new_uuids]
        log.info("%s composed %d ops", ctx.source_label, len(op.ops))
        return ListResponse(jobs=[JobSnapshot.from_attempt(c) for c in cmds if c])

    plan = _merge(op.spec, ctx, op.replace)
    _engine_for(ctx).mark_composed(ctx.effect.created, ctx.compose_depth + 1)
    log.info("%s composed %d new jobs", ctx.source_label, len(plan.jobs))
    jobs = [JobSnapshot.from_attempt(a) for a in plan.jobs]
    return ListResponse(jobs=jobs, edges=plan.edge_ids, notes=plan.notes)


async def _fire_retract(op: RetractOperation, ctx: FireContext) -> BaseModel:
    engine = _engine_for(ctx)
    found = {ref: engine.find(ref) for ref in op.edges}
    if missing := [ref for ref, aw in found.items() if aw is None]:
        return ErrorResponse(error=f"unknown edge: {', '.join(missing)}")
    edges = [aw for aw in found.values() if aw]
    ctx.origin.check_edges(edges)
    for aw in edges:
        engine.retract(aw)
    ctx.effect.edges = [aw.id for aw in edges]
    return OkResponse()


async def _fire_pop(op: PopOperation, ctx: FireContext) -> BaseModel:
    from .projections import JobSnapshot
    from .selectors import Selector
    from .status import DONE_STATUSES

    engine = _engine_for(ctx)
    layer = ctx.queue.select(Selector(tags={"_layer": op.layer}))
    jobs = [c for c in layer if c.get_status() not in DONE_STATUSES]
    edges = [aw for aw in engine.list() if aw.spec.origin and aw.spec.origin.layer == op.layer]
    ctx.origin.check(jobs, ctx.store)
    ctx.origin.check_edges(edges)
    for c in jobs:
        c.cancel()
    for aw in edges:
        engine.retract(aw)
    ctx.effect.affected, ctx.effect.edges = [c.uuid for c in jobs], [aw.id for aw in edges]
    log.info(
        "%s popped layer %s: %d jobs, %d edges", ctx.source_label, op.layer, len(jobs), len(edges)
    )
    return ListResponse(jobs=[JobSnapshot.from_attempt(c) for c in jobs], edges=ctx.effect.edges)


def _decide(op: ApproveOperation | DenyOperation, ctx: FireContext):
    """The held write `op.seq` names, taken off hold; the decision's parent is it."""
    if ctx.origin.scope:
        raise Refused(f"only an unscoped origin decides, not {ctx.origin.actor}")
    held = _engine_for(ctx).held.pop(op.seq, None)
    if held:
        ctx.parent = held[1].effect.id
    return held


async def _fire_approve(op: ApproveOperation, ctx: FireContext) -> BaseModel:
    if not (held := _decide(op, ctx)):
        return ErrorResponse(error=f"nothing held as #{op.seq}")
    held_op, held_ctx = held
    return await replace(held_ctx, reviewed=True, parent=ctx.effect.id).fire(held_op)


async def _fire_deny(op: DenyOperation, ctx: FireContext) -> BaseModel:
    if not _decide(op, ctx):
        return ErrorResponse(error=f"nothing held as #{op.seq}")
    return OkResponse()


async def _fire_collect(op: CollectOperation, ctx: FireContext) -> BaseModel:
    from pathlib import Path

    targets = _select_targets(op, ctx)
    if isinstance(targets, ErrorResponse):
        return targets
    if not targets:
        return ErrorResponse(error=f"collect: no jobs match {op.select}")
    dest = Path.cwd() if op.dest == "project" else None
    failed = [c for c in targets if not await ctx.queue.collect_artifacts(c, dest)]
    if failed:
        return ErrorResponse(error=f"collect failed for: {', '.join(str(c) for c in failed)}")
    log.info("%s collect: promoted artifacts of %d job(s)", ctx.source_label, len(targets))
    return OkResponse()


async def _fire_set_resource(op: SetResourceOperation, ctx: FireContext) -> BaseModel:
    if ctx.origin.scope:
        raise Refused(f"resource pools are outside the scope of {ctx.origin.actor}")
    until = until_deadline(parse_until(op.until), time.time())
    ctx.queue.set_resource(op.name, op.capacity, until)
    log.info("%s set %s to %s until %s", ctx.source_label, op.name, op.capacity, until)
    return OkResponse()


async def _fire_ready(op: ReadyOperation, ctx: FireContext) -> BaseModel:
    from .conditions import CondContext
    from .status import DONE_STATUSES, JobStatus

    downstream = ctx.queue.resolve_job(op.job)
    if not downstream:
        return ErrorResponse(error=f"ready: unknown downstream {op.job}")
    if op.dep_source in downstream._satisfied_deps or downstream.get_status() in DONE_STATUSES:
        return OkResponse()  # already decided
    ctx.effect.affected = [downstream.uuid]
    # judged by the upstream lineage's latest attempt; a pending retry defers
    found = ctx.queue.resolve_job(op.dep_source)
    upstream = ctx.queue.lineage_head(found) if found else None
    status = upstream.get_status() if upstream else JobStatus.CANCELLED
    if status not in DONE_STATUSES:
        return OkResponse()
    dep = next((d for d in downstream.depends_on if d.job == op.dep_source), None)
    satisfied = status == JobStatus.SUCCESS
    if satisfied and dep and dep.when and upstream and ctx.queue.store:
        cond_ctx = CondContext(queue=ctx.queue, store=ctx.queue.store, scope_uuid=upstream.uuid)
        satisfied = dep.when.holds(cond_ctx)

    if ctx.engine is not None:
        ctx.engine.retract_by_name(f"dep:{op.job}<-{op.dep_source}")  # decided once
    if satisfied or op.on_fail in ("run", "always"):
        extracted = _extract_dep_vars(dep, upstream, ctx.queue.store) if dep and satisfied else None
        ctx.queue.satisfy_dep(downstream.uuid, op.dep_source, extracted)
    elif op.on_fail == "cancel":
        downstream.cancel()
    elif op.on_fail == "block":
        ctx.queue.block(downstream)
    return OkResponse()


def _extract_dep_vars(dep, upstream, store) -> dict[str, str] | None:
    if not dep.extract or not upstream or not store:
        return None
    output = store.read_full_output(upstream.uuid).decode("utf-8", errors="replace")
    extracted: dict[str, str] = {}
    for name, extractor in dep.extract.items():
        extracted.update(extract_merged(name, extractor, output))
    return extracted or None


_FireHandler = Callable[[object, "FireContext"], Awaitable[BaseModel]]
_FIRE: dict[type, _FireHandler] = {
    SubmitOperation: _fire_submit,  # type: ignore[dict-item]
    KillOperation: _fire_kill,  # type: ignore[dict-item]
    PauseOperation: _fire_pause,  # type: ignore[dict-item]
    ResumeOperation: _fire_resume,  # type: ignore[dict-item]
    CloneOperation: _fire_clone,  # type: ignore[dict-item]
    InteractOperation: _fire_interact,  # type: ignore[dict-item]
    PostOperation: _fire_post,  # type: ignore[dict-item]
    MetaOperation: _fire_meta,  # type: ignore[dict-item]
    ComposeOperation: _fire_compose,  # type: ignore[dict-item]
    RetractOperation: _fire_retract,  # type: ignore[dict-item]
    PopOperation: _fire_pop,  # type: ignore[dict-item]
    ApproveOperation: _fire_approve,  # type: ignore[dict-item]
    DenyOperation: _fire_deny,  # type: ignore[dict-item]
    LogOperation: _fire_log,  # type: ignore[dict-item]
    SleepOperation: _fire_sleep,  # type: ignore[dict-item]
    CollectOperation: _fire_collect,  # type: ignore[dict-item]
    SetResourceOperation: _fire_set_resource,  # type: ignore[dict-item]
    ReadyOperation: _fire_ready,  # type: ignore[dict-item]
}
