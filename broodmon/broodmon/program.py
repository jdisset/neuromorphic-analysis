"""Pipeline execution helpers."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .store import BroodmonStore

from .commands import ExecutionAttempt, Job
from .pipeline import ExecutionConfig, Pipeline as Pipeline  # canonical re-export
from .queue import JobQueue

__all__ = ["Pipeline", "pipeline_queue", "run_queue_to_completion"]


def pipeline_queue(
    pipeline: Pipeline,
    store: BroodmonStore | None = None,
    extra_jobs: Sequence[Job | ExecutionAttempt | str] = (),
    snapshot: Pipeline | None = None,
) -> JobQueue:
    """The one runner setup: a configured queue loaded with the pipeline's jobs,
    edges and supervisor. `snapshot` is what artifact_dir/pipeline.yaml records."""
    queue = JobQueue.from_config(pipeline, store, snapshot=snapshot)
    queue.add_jobs([*extra_jobs, *pipeline.jobs])
    for edge in pipeline.startup_edges():
        queue._watcher_engine.add(edge)  # type: ignore[attr-defined]
    return queue


async def run_queue_to_completion(
    jobs: Sequence[Job | ExecutionAttempt | str],
    store: BroodmonStore | None = None,
    execution: ExecutionConfig | None = None,
    edges: list | None = None,
    pipeline: Pipeline | None = None,
) -> JobQueue:
    p = Pipeline(edges=edges or [], execution=execution or ExecutionConfig())
    queue = pipeline_queue(p, store, jobs, snapshot=pipeline)
    queue.start_queue()
    while not queue.all_done():
        await asyncio.sleep(0.05)
    # the worker outlives the last job's settling: it still removes containers and worktrees
    await asyncio.get_running_loop().run_in_executor(None, queue.join_worker, 30.0)
    return queue
