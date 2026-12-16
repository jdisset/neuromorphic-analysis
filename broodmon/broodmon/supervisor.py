"""Supervisor -- a failure-consult edge, not a separate mechanism.

`supervised_edge` builds the edge; it is registered in the vocabulary as
`!Supervised`, so YAML and Python share one definition. On failure it
composes a visible consult job (failure report on stdin) whose own edges
parse the RETRY / SKIP / ABORT decision.
"""

from __future__ import annotations

from dracon import RawExpression

from .conditions import StatusCondition
from .edges import Edge
from .operations import ComposeOperation
from .selectors import Selector
from .status import JobStatus


def supervised_edge(
    supervisor: str,
    source: Selector | str | None = None,
    max_retries: int = 2,
    timeout: float = 120,
) -> Edge:
    consult = {
        "name": RawExpression("supervise-${event.uuid[:8]}"),
        "run": supervisor,
        "pty": False,
        "timeout": timeout,
        "priority": 100,
        "resources": {"slots": 0},  # must run even when the pool is wedged
        "stdin_text": RawExpression("${jobs.failure_report(event.uuid)}"),
        # the consult's own edges fire on its own events, which shadow the
        # failure's `event`: the failed uuid travels as a tag instead
        "tags": {"_supervisor": "consult", "_consults": RawExpression("${event.uuid}")},
        "then": [
            {
                "condition": {"type": "output", "pattern": "RETRY|NEXT"},
                "do": {
                    "type": "clone",
                    "select": RawExpression("${jobs.tags(uuid=event.uuid)['_consults']}"),
                    "max": max_retries,
                },
            },
            {
                "condition": {"type": "output", "pattern": "ABORT|DONE"},
                "do": {
                    "type": "kill",
                    "select": {"status_in": ["pending", "waiting", "queued", "running", "paused"]},
                },
            },
        ],
    }
    return Edge(
        name="supervisor",
        source=source,  # type: ignore[arg-type]
        condition=StatusCondition(status=[JobStatus.FAILED]),
        target=[ComposeOperation(spec={"jobs": [consult]})],
        # never consult about a consult
        when="${jobs.tags(uuid=event.uuid).get('_supervisor') != 'consult'}",
        max_fires=None,
    )
