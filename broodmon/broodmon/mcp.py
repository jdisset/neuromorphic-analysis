"""MCP server exposing broodmon daemon tools to AI assistants."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel, TypeAdapter

from .client import BroodmonClient
from .edges import Edge
from .operations import Operation
from .pipeline import Pipeline, self_ref
from .projections import (
    format_group_summary,
    format_job_line,
    format_output,
    format_status_counts,
)
from .protocol import SOCKET_DIR

_MAX_OUTPUT = 32768
_DEFAULT_DAEMON = "default"

_state: dict = {}


def _daemon_name() -> str:
    return _state.get("daemon_name", _DEFAULT_DAEMON)


def _socket_dir() -> str:
    return _state.get("socket_dir", SOCKET_DIR)


async def _get_client() -> BroodmonClient:
    """Lazy-connect client, auto-reconnect on stale connection."""
    c = _state.get("client")
    if c is None:
        c = BroodmonClient(name=_daemon_name(), socket_dir=_socket_dir())
        _state["client"] = c
    if not c.is_connected:
        name = _daemon_name()
        try:
            await c.connect()
        except FileNotFoundError:
            raise RuntimeError(
                f"Daemon '{name}' not running -- start it with: broodmon daemon --name {name} --bg"
            ) from None
        except ConnectionRefusedError:
            raise RuntimeError(
                f"Daemon '{name}' refused connection -- socket stale? "
                f"Try: broodmon daemon --name {name} --bg"
            ) from None
    return c


async def _request(coro_factory):
    """Run a client method, reconnecting once on ConnectionError."""
    try:
        client = await _get_client()
        return await coro_factory(client)
    except ConnectionError:
        c = _state.get("client")
        if c:
            try:
                await c.close()
            except OSError:
                pass
            _state["client"] = None
        client = await _get_client()
        return await coro_factory(client)


async def _resolve_job(job_id: str) -> str:
    return (await _resolve_job_summary(job_id)).uuid


async def _resolve_job_summary(job_id: str):
    return await _request(lambda c: c.get_status(job_id))


def _resolve_self_job(job: str | None) -> str:
    return job if job and job != "self" else self_ref()


def _parse_filter(f: str) -> tuple[bool, str | None]:
    raw = f == "raw"
    return raw, None if raw else f


# -- loading & dispatch --


def _resolve_self_refs(op):
    """Map 'self' refs to the job this MCP server runs in."""
    sel = getattr(op, "select", None)
    if sel is not None and "self" in sel.jobs:
        jobs = [self_ref() if r == "self" else r for r in sel.jobs]
        return op.model_copy(update={"select": sel.model_copy(update={"jobs": jobs})})
    if getattr(op, "job", None) == "self":
        return op.model_copy(update={"job": self_ref()})
    return op


def _format_response(resp) -> str:
    """Human-readable rendering of any wire response."""
    from .protocol import (
        CountResponse,
        InteractResponse,
        ListResponse,
        OkResponse,
        PostResponse,
        StatusResponse,
        SubmitResponse,
        decode_bytes,
    )

    if isinstance(resp, SubmitResponse):
        return f"Submitted: {resp.uuid[:8]}"
    if isinstance(resp, StatusResponse):
        return f"{resp.uuid[:8]} -> {resp.status.value}"
    if isinstance(resp, CountResponse):
        return f"{resp.total} job(s) affected"
    if isinstance(resp, ListResponse):
        ids = ", ".join((j.name or j.uuid[:8]) for j in resp.jobs)
        return f"Composed {len(resp.jobs)} job(s): {ids}"
    if isinstance(resp, PostResponse):
        if resp.message_ids is not None:
            return f"Posted {len(resp.message_ids)} message(s)"
        return f"Message #{resp.message_id} posted"
    if isinstance(resp, InteractResponse):
        out = format_output(decode_bytes(resp.data), resp.offset, max_bytes=_MAX_OUTPUT)
        if resp.match_info:
            out += f"\n[matched: {resp.match_info.get('matched_type', '?')}]"
        return out
    if isinstance(resp, OkResponse):
        return "ok"
    return str(resp)


def _load(yaml: str) -> object:
    """Construct `yaml` with the CLI's vocabulary (sugar tags included).
    Sandboxed: tags resolve through the vocabulary only, never by import."""
    from dracon import DraconLoader, resolve_all_lazy

    from .protocol import BROODMON_VOCABULARY

    loader = DraconLoader(context=BROODMON_VOCABULARY, symbol_sources=[])
    return resolve_all_lazy(loader.loads(yaml))


def _command(obj: object) -> BaseModel:
    """A tag already typed it; an untagged mapping is an operation (type:),
    an edge (condition:), or a pipeline."""
    if isinstance(obj, BaseModel):
        return obj
    if not isinstance(obj, Mapping):
        raise RuntimeError(f"expected an operation, edge or pipeline, got {obj!r}")
    data = dict(obj)
    if "type" in data:
        return TypeAdapter(Operation).validate_python(data)
    if "condition" in data:
        return Edge.model_validate(data)
    return Pipeline.model_validate(data)


async def _dispatch(cmd: BaseModel) -> str:
    """Pipelines compose, edges register, anything else fires through the
    daemon's one write path -- new operations need no MCP code."""
    if isinstance(cmd, Pipeline):
        uuids = await _request(lambda c: c.compose(cmd))
        return f"Composed {len(uuids)} jobs: {', '.join(u[:8] for u in uuids)}"
    if isinstance(cmd, Edge):
        wid = await _request(lambda c: c.watcher_add(cmd))
        return f"Edge registered: {wid[:8]}"
    op = _resolve_self_refs(cmd)
    return _format_response(await _request(lambda c: c.fire(op)))


# -- FastMCP server --

server = FastMCP(
    "broodmon",
    instructions="""\
Broodmon runs terminal jobs in parallel via a persistent daemon with an edge-based reactive graph.

2 tools: broodmon (write/act) and broodmon_read (read state).

broodmon(yaml) accepts Dracon YAML -- the same vocabulary as config files,
sugar tags included. The constructed type determines the action:
  - Pipeline (!Pipeline, or a mapping with jobs:/edges:): compose into DAG
  - Edge (!Edge / !OnOutput / !OnStatus / ..., or a mapping with condition:): register
  - Operation (!Kill / !Post / !Interact / ..., or a mapping with type:): execute
  - List of the above: execute each in order

Common YAML patterns:
  # submit jobs with dependencies
  jobs:
    - name: train
      run: python train.py
    - name: eval
      run: python eval.py
      after: [train]

  # kill a job
  !Kill train

  # interact with a running job
  !Interact
  job: worker
  input: "hello"
  until: !QuietCondition {seconds: 2}

  # register an edge
  !OnOutput {source: train, match: OOM, do: !Kill train}

  # post to a job mailbox
  !Post {job: worker, body: "new config ready"}

broodmon_read(target) reads state:
  "jobs" - list all jobs (filterable by group/status)
  "job:<ref>" - detailed status of one job
  "output:<ref>" - read job output (paginated, filtered)
  "inbox" or "inbox:<ref>" - read mailbox messages
  "channel:<name>" - read channel messages
  "edges" - list active edges
  "group:<name>" - group aggregate summary
  "meta:<ref>" - read job metadata
  "queue" - queue state summary
""",
)


@server.tool()
async def broodmon(yaml: str) -> str:
    """Execute Dracon YAML: submit pipelines, run operations, register edges.

    The constructed type determines the action: a Pipeline composes, an Edge
    (incl. sugar like !OnStatus) registers, an Operation (!Kill, !Post, ...)
    executes, a list does each in order.

    Args:
        yaml: Dracon YAML string.
    """
    parsed = _load(yaml)
    items = parsed if isinstance(parsed, Sequence) and not isinstance(parsed, str) else [parsed]
    return "\n".join([await _dispatch(_command(item)) for item in items])


@server.tool()
async def broodmon_read(
    target: str = "jobs",
    filter: str = "clean",
    from_offset: int = 0,
    max_bytes: int = _MAX_OUTPUT,
    group: str | None = None,
    status: str | None = None,
    since: int = 0,
    limit: int = 20,
) -> str:
    """Read daemon state: jobs, output, inbox, edges, metadata, queue.

    Target routing:
      "jobs" - list all jobs (use group/status to filter)
      "job:<ref>" - detailed status of one job
      "output:<ref>" - read job output (paginated via from_offset)
      "inbox" or "inbox:<ref>" - read job mailbox
      "channel:<name>" - read channel messages
      "edges" - list active edges
      "group:<name>" - group aggregate summary
      "meta:<ref>" - read job metadata
      "queue" - queue state summary

    Args:
        target: What to read (see routing above).
        filter: Output filter ("clean", "ansi", "trim", "tui", "raw").
        from_offset: Byte offset for output pagination.
        max_bytes: Maximum bytes for output (default 32768).
        group: Filter jobs by group label.
        status: Filter jobs by status.
        since: For channels/inbox: read after this sequence number.
        limit: Max messages/items to return.
    """
    # -- output --
    if target.startswith("output:"):
        ref = target.removeprefix("output:")
        raw, filt = _parse_filter(filter)
        uuid = await _resolve_job(ref)
        data, new_offset = await _request(
            lambda c: c.get_output(uuid, from_offset, max_bytes=max_bytes)
        )
        return format_output(data, new_offset, filter=filt, raw=raw, max_bytes=max_bytes)

    # -- single job detail --
    if target.startswith("job:"):
        ref = target.removeprefix("job:")
        j = await _resolve_job_summary(ref)
        lines = [
            f"uuid: {j.uuid}",
            f"command: {j.command} {' '.join(j.args)}".rstrip(),
        ]
        if j.name:
            lines.append(f"name: {j.name}")
        lines.append(f"status: {j.status.value}")
        if j.pid:
            lines.append(f"pid: {j.pid}")
        if j.host:
            lines.append(f"host: {j.host}")
        if j.cwd:
            lines.append(f"cwd: {j.cwd}")
        if j.exit_code is not None:
            lines.append(f"exit_code: {j.exit_code}")
        if j.output_size:
            lines.append(f"output_size: {j.output_size}")
        if j.depends_on:
            lines.append(f"depends_on: {j.depends_on}")
        return "\n".join(lines)

    # -- inbox --
    if target == "inbox" or target.startswith("inbox:"):
        ref = target.removeprefix("inbox:") if target.startswith("inbox:") else None
        job = _resolve_self_job(ref) if ref else _resolve_self_job(None)
        msgs = await _request(lambda c: c.inbox(job, unread_only=True, mark_read=True, limit=limit))
        if not msgs:
            return "No messages"
        return "\n".join(
            f"#{m.id} from={m.from_name}{f' [{m.msg_type}]' if m.msg_type else ''}"
            f"{'' if m.delivered else ' [new]'}: {m.body[:200]}"
            for m in msgs
        )

    # -- channel --
    if target.startswith("channel:"):
        name = target.removeprefix("channel:")
        msgs = await _request(lambda c: c.channel_inbox(name, since_seq=since, limit=limit))
        if not msgs:
            return "No messages"
        return "\n".join(
            f"#{m.seq} from={m.sender}{f' [{m.msg_type}]' if m.msg_type else ''}  {m.body[:200]}"
            for m in msgs
        )

    # -- edges --
    if target == "edges":
        watchers = await _request(lambda c: c.watcher_list())
        if not watchers:
            return "No active edges"
        return "\n".join(
            f"{w.id[:8]}  {w.policy_mode}  watches={','.join(w.watch_types) or 'none'}"
            f"{f' ({w.name})' if w.name else ''}{' [fired]' if w.fired else ''}"
            for w in watchers
        )

    # -- group summary --
    if target.startswith("group:"):
        grp = target.removeprefix("group:")
        data = await _request(lambda c: c.group_summary(grp))
        return "\n".join(format_group_summary(data))

    # -- metadata --
    if target.startswith("meta:"):
        ref = target.removeprefix("meta:")
        job = _resolve_self_job(ref)
        meta = await _request(lambda c: c.meta_get(job))
        if not meta:
            return "No metadata"
        return "\n".join(f"{k}={v}" for k, v in meta.items())

    # -- queue --
    if target == "queue":
        qs = await _request(lambda c: c.get_queue_state())
        lines = [
            f"n_parallel: {qs['n_parallel']}",
            f"is_paused: {qs['is_paused']}",
            f"all_done: {qs['all_done']}",
            f"total: {qs['total']}",
        ]
        return "\n".join(lines)

    # -- jobs list (default) --
    if target == "jobs":
        jobs = await _request(lambda c: c.list_jobs(group=group))
        if status:
            jobs = [j for j in jobs if j.status.value == status]
        if not jobs:
            return "No jobs"
        parts = [format_status_counts(jobs, _daemon_name())]
        parts.extend(format_job_line(j) for j in jobs)
        return "\n".join(parts)

    raise RuntimeError(f"Unknown target: {target}")


# -- entry point --


def start_mcp_server(name: str | None = None, socket_dir: str = SOCKET_DIR):
    """Start the MCP server on stdio transport."""
    if name == _DEFAULT_DAEMON:
        name = None
    _state["daemon_name"] = name or os.environ.get("BROODMON_DAEMON", _DEFAULT_DAEMON)
    _state["socket_dir"] = socket_dir
    server.run(transport="stdio")
