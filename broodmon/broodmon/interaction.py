"""Interaction runtime -- input delivery and one generic condition wait.

wait_for() is the blocking evaluation mode of the condition algebra: it
subscribes to the queue's event bus, probes current state via synthetic
events, and polls tick-driven conditions. Every EdgeCondition works here.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

from .conditions import CondContext, EdgeCondition, WaitResult
from .events import MessageEvent, OutputEvent, StatusEvent, TickEvent
from .protocol import KEY_MAP
from .status import TERMINAL_STATUSES

if TYPE_CHECKING:
    from .commands import ExecutionAttempt
    from .filters import FilterCallable
    from .queue import JobQueue
    from .store import BroodmonStore

log = logging.getLogger(__name__)

_TICK_POLL = 0.25
_MSG_KINDS = frozenset({"channel_post", "mailbox", "meta"})


class InteractionError(Exception):
    pass


def _seed_output_cursors(cond, ctx: CondContext, uuid: str, offset: int):
    """Start output matching at `offset` instead of the beginning of history."""
    if cond.type == "output":
        cond._state(ctx).setdefault("offsets", {})[uuid] = offset
    elif cond.type in ("all_of", "any_of"):
        for c in cond.conditions:
            _seed_output_cursors(c, ctx, uuid, offset)


async def wait_for(
    condition: EdgeCondition,
    queue: JobQueue,
    cmd: ExecutionAttempt,
    *,
    timeout: float = 120,
    after_offset: int = 0,
    named_filters: dict[str, FilterCallable] | None = None,
    store: BroodmonStore | None = None,
) -> WaitResult:
    """Block until `condition` matches for `cmd`. Returns a WaitResult.

    Fresh-by-construction for message conditions (meta/post): only events
    emitted after the wait starts can match. Output matching starts at
    `after_offset` (0 = include existing output).
    """
    st = store or queue.store
    uuid = cmd.uuid or ""
    if not uuid:
        raise InteractionError("job has no uuid")
    from .selectors import Selector

    ctx = CondContext(
        queue=queue,
        store=st,
        scope_uuid=uuid,
        selector=Selector(jobs=[uuid]),  # only the target job's events can match
        named_filters=named_filters,
    )
    _seed_output_cursors(condition, ctx, uuid, after_offset)
    kinds = condition.event_kinds

    loop = asyncio.get_running_loop()
    future: asyncio.Future[str] = loop.create_future()
    settled = False  # set synchronously; future resolution is scheduled on the loop
    hit: list = []  # the event that matched

    def _schedule(apply):
        try:
            loop.call_soon_threadsafe(apply)
        except RuntimeError:
            pass  # caller loop already closed; the wait is over

    def resolve(kind: str, event):
        nonlocal settled
        settled = True
        hit.append(event)
        _schedule(lambda: future.set_result(kind) if not future.done() else None)

    def reject(exc: Exception):
        nonlocal settled
        settled = True
        _schedule(lambda: future.set_exception(exc) if not future.done() else None)

    def check(event) -> bool:
        if settled:
            return True
        try:
            if condition.matches(event, ctx):
                resolve(ctx.matched[-1] if ctx.matched else event.event, event)
                return True
        except Exception as e:
            reject(e)
            return True
        return False

    def probe():
        """Feed current state through the condition as synthetic events."""
        if "output" in kinds and st:
            check(OutputEvent(uuid=uuid, size=st.get_output_size(uuid)))
        if "status" in kinds:
            check(StatusEvent(uuid=uuid, status=cmd.get_status()))
        if "tick" in kinds:
            check(TickEvent())

    def on_event(event):
        if check(event):
            return
        if event.event == "status" and event.uuid == uuid and event.status in TERMINAL_STATUSES:
            probe()  # final chance: consume remaining output / quiet-on-terminal
            if not settled and not (kinds & _MSG_KINDS):
                reject(
                    InteractionError(
                        f"job finished ({event.status.value}) before condition matched"
                    )
                )

    queue.add_event_listener(on_event)
    try:
        probe()
        if not settled and cmd.get_status() in TERMINAL_STATUSES and not (kinds & _MSG_KINDS):
            raise InteractionError(
                f"job finished ({cmd.get_status().value}) before condition matched"
            )
        deadline = loop.time() + timeout
        while not future.done():
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise InteractionError(f"timed out after {timeout}s waiting for: {condition}")
            step = min(_TICK_POLL, remaining) if "tick" in kinds else remaining
            try:
                await asyncio.wait_for(asyncio.shield(future), timeout=step)
            except asyncio.TimeoutError:
                if "tick" in kinds:
                    check(TickEvent())
        matched = future.result()
    finally:
        queue.remove_event_listener(on_event)
        if not future.done():
            future.cancel()

    offset = st.get_output_size(uuid) if st else 0
    meta = st.meta_get(uuid) if (st and matched == "meta") else None
    post = hit[0] if isinstance(hit[0], MessageEvent) else None
    message = post.model_dump(exclude={"event", "timestamp"}) if post else None
    return WaitResult(
        offset=offset,
        matched_type=matched,
        meta=meta,
        message=message,
    )


# -- input delivery --


def send_input(
    cmd: ExecutionAttempt,
    *,
    input: str | None = None,
    keypress: str | None = None,
    enter: bool = True,
):
    if not cmd.process:
        raise InteractionError("no running process for job")
    if input is not None:
        cmd.process.send_input(input.encode("utf-8"))
        if enter:
            cmd.process.send_input(KEY_MAP["enter"])
    if keypress:
        key_bytes = KEY_MAP.get(keypress)
        if key_bytes is None:
            raise InteractionError(f"unknown keypress: {keypress}")
        cmd.process.send_input(key_bytes)


async def send_input_with_paste(
    cmd: ExecutionAttempt,
    *,
    input: str | None = None,
    keypress: str | None = None,
    enter: bool = True,
    confirm_paste: bool = True,
    confirm_delay: float = 1.0,
):
    send_input(cmd, input=input, keypress=keypress, enter=enter)
    if confirm_paste and input and "\n" in input and enter:
        await asyncio.sleep(confirm_delay)
        cmd.process.send_input(KEY_MAP["enter"])  # type: ignore[union-attr]


# -- high-level interact --


async def interact(
    queue: JobQueue,
    cmd: ExecutionAttempt,
    *,
    input: str | None = None,
    keypress: str | None = None,
    enter: bool = True,
    confirm_paste: bool = True,
    confirm_delay: float = 1.0,
    until: EdgeCondition | None = None,
    timeout: float = 120,
    named_filters: dict[str, FilterCallable] | None = None,
    store: BroodmonStore | None = None,
) -> tuple[bytes, int, WaitResult | None]:
    """Send input and/or wait for a condition.

    Returns (delta_bytes, end_offset, wait_result).
    wait_result is None when no ``until`` condition was specified.
    """
    st = store or queue.store

    if until is None:
        send_input(cmd, input=input, keypress=keypress, enter=enter)
        offset = st.get_output_size(cmd.uuid or "") if st else 0
        return b"", offset, None

    uuid = cmd.uuid or ""
    start_offset = st.get_output_size(uuid) if st else 0

    if input is None and not keypress:
        result = await wait_for(
            until, queue, cmd, timeout=timeout, named_filters=named_filters, store=st
        )
        return _read_delta(st, uuid, start_offset), result.offset, result

    await send_input_with_paste(
        cmd,
        input=input,
        keypress=keypress,
        enter=enter,
        confirm_paste=confirm_paste,
        confirm_delay=confirm_delay,
    )
    await asyncio.sleep(0.5)

    input_len = len(input.encode("utf-8")) if input else 0
    echo_offset = start_offset + input_len * 3 if input_len > 100 else 0

    result = await wait_for(
        until,
        queue,
        cmd,
        timeout=timeout,
        after_offset=echo_offset,
        named_filters=named_filters,
        store=st,
    )
    return _read_delta(st, uuid, start_offset), result.offset, result


def _read_delta(store: BroodmonStore | None, uuid: str, from_offset: int) -> bytes:
    if not store:
        return b""
    delta, _ = store.read_output(uuid, from_offset=from_offset)
    return delta
