# broodmon

Run shell commands in parallel. React to their output. Grow the pipeline while
it runs.

```yaml
jobs:
  - name: server
    run: ./start-server.sh
    on_output:
      "READY": !Submit { name: tests, run: make integration-tests }
      "FATAL": !Kill
```

Jobs produce output, edges watch for conditions, operations react, and
operations can spawn more jobs. Configs are [Dracon](https://github.com/jdisset/dracon)
YAML, so includes, merges, `!each`, `!if` and `!fn` templates work everywhere.

## Install

```bash
pip install -e .            # from a checkout
pip install -e ".[mcp]"     # with the MCP server
```

## Quick start

Bare commands, no config:

```bash
broodmon run "make build" "make test" "make lint"     # tmux board
broodmon --headless "make build" "make test"          # plain console; exit code 1 if a job failed
```

Dependencies and retries:

```yaml
jobs:
  - name: build
    run: make build
  - name: test
    run: make test
    after: [build]
    retry: 2            # up to 2 more attempts; `test` waits for build's lineage
```

```bash
broodmon run +pipeline.yaml
```

A sweep with Dracon:

```yaml
!set_default seeds: [1, 2, 3, 4]

parallelism: 4
jobs:
  !each(s) ${seeds}:
    - name: "trial-${s}"
      run: "python train.py --seed ${s}"
      group: trials
      retry: 2
```

```bash
broodmon run +sweep.yaml ++seeds="[1,2,3,4,5,6,7,8]"
```

## Concepts

- **Job** -- a command to run: `run:` plus fields like `env`, `cwd`, `group`,
  `tags`, `resources`, `host`, `retry`, `timeout`. A job's spec is immutable; each
  run is an *attempt*. Retries are new attempts of the same job (same name).
- **Edge** -- `source -> condition -> operations`. Dependencies, triggers,
  monitors and schedules are all edges. `on_output:`, `after:`, `retry:` etc. on
  a job are sugar for edges.
- **Selector** -- the one way to name a set of jobs: `{jobs, groups, tags,
  status_in, meta}`. String shorthands work everywhere a selector is accepted:
  a bare string is a job name or uuid (`source: train`), `"group:<name>"`
  selects a group (`source: "group:trials"`), and `"tag:<k>=<v>"` / `"tag:<k>"`
  selects by tag. Use the mapping form when combining multiple filters.
- **Condition** -- when an edge fires: output pattern, status, all done, time,
  channel post, metadata, quiet, screen, desired count, ... (table below).
- **Operation** -- what an edge does: `!Submit`, `!Kill`, `!Clone`, `!Post`,
  `!Compose`, ... Every job-targeting operation takes a `select:` (default
  `self`, the job that triggered the edge). The same operations are the write
  API of the daemon, the CLI and MCP.
- **Channel** -- a named, append-only message log. A job's mailbox is just the
  channel `job:<uuid>`.
- **Pipeline** -- the root document: `jobs`, `edges`, `channels`, and execution
  settings (`parallelism`, `resources`, `hosts`, `artifact_dir`, ...).

Unknown keys are errors everywhere: a typo fails at load instead of being
silently ignored.

## Runtime expressions

Dracon resolves `${...}` when the config **loads**: variables, `!each`, `!if`,
arithmetic. Anything that depends on live state must be evaluated later, when
an edge fires or a job starts. Mark those strings with `!raw`:

```yaml
jobs:
  - name: producer
    run: python generate.py
  - name: consumer
    after: [producer]
    run: !raw "wc -l ${jobs.output_path('producer')}"
    env:
      GPU_FREE: !raw "${resources.available('gpu')}"
```

The rules:

- A string is evaluated at runtime **only** if it was written `!raw "..."` (or
  built as `dracon.RawExpression` from Python). Every other string reaches its
  destination verbatim.
- To pass a literal `${...}` or `$VAR` to the shell, escape it for Dracon with
  `$$`: `run: "echo $${#arr[@]} $$HOME"`.
- `when:` guards are always expressions, but they still need `!raw` in YAML so
  Dracon doesn't evaluate them at load time.
- Names in scope: `jobs`, `queue`, `resources`, `channels`, `event` (the
  triggering event), extracted captures (`${match}`, `${loss}`, ...), and in job
  fields `self`, `artifact_dir`, `daemon`.
- When fields resolve: job `name`/`group`/`tags` when the job is registered;
  `run`/`args`/`env`/`cwd`/`stdin`/`stdin_text` when it starts; operation
  fields when the edge fires.
- **Lexical scoping**: a job or edge created by `!Submit`/`!Compose` captures
  the firing edge's variables. Its own expressions see them later, and its own
  captures and `event` shadow the outer ones:

```yaml
jobs:
  - name: scanner
    run: ./scan.sh          # prints e.g. "target=10.0.0.5"
edges:
  - !OnOutput
    source: scanner
    match: "target="
    extract: {target: "target=(\\S+)"}
    do: !Submit
      name: !raw "probe-${target}"
      run: !raw "nmap -sV ${target}"
      on_output:
        "open": !Post { channel: findings, body: !raw "${target} is open" }
```

An output edge sees each line once. With the default `max_fires: 1` it fires
for the first matching line only; with `max_fires: null`, once per matching
line. Each `extract:` capture comes from that line when it has one, else from
the job's whole output (last match by default, `mode: first` available).

`!deferred` goes one step further: the whole subtree is composed by Dracon at
fire time, so `!each`/`!if` can iterate over live state:

```yaml
jobs:
  - {name: trial-a, run: echo a, group: trials}
  - {name: trial-b, run: echo b, group: trials}
edges:
  - !WhenAllDone
    source: {groups: [trials]}
    do: !Compose
      spec: !deferred:Pipeline
        jobs:
          !each(i) ${range(jobs.count(group='trials', status='success'))}:
            - name: "eval-${i}"
              run: "python eval.py --index ${i}"
```

Runtime API (in any runtime expression):

| Name | Members |
|------|---------|
| `jobs` | `count(status=, group=, tags=)`, `success_rate(group=, tags=)`, `values(pattern, group=)`, `min(pattern, group=)`, `max(pattern, group=)`, `meta(key, name=, uuid=)`, `min_meta(key, group=)`, `max_meta(key, group=)`, `best_job(key, group=)`, `status(name=, uuid=)`, `tags(name=, uuid=)`, `exit_code(uuid)`, `cwd(name=, uuid=)`, `worktree(name=, uuid=)`, `output_path(name=, uuid=)`, `output(name=, uuid=, tail=0)`, `output_tail(uuid, n=50)`, `failure_report(uuid)` |
| `queue` | `pending`, `running`, `succeeded`, `failed`, `total`, `done` |
| `resources` | `available(name)`, `used(name)`, `capacity(name)`, `utilization(name)`, `hold(name)` (`capacity`, `base`, `until`, or None) |
| `channels` | `last(ch, msg_type=)`, `count(ch, msg_type=)`, `messages(ch, msg_type=, limit=100)` (newest) |
| `event` | the triggering event: `uuid`, `status`, `channel`, `body`, `body_json`, `sender`, `key`, `value`, ... |

## Reference

### Operations

| Tag | Does | Shorthands |
|-----|------|------------|
| `!Submit` | Spawn a job; any Job field | `!Submit "cmd"`, `!Submit {name: x, run: ...}` |
| `!Kill` | Cancel the selected jobs | bare `!Kill` = self, `!Kill train` |
| `!Clone` | Re-run each selected lineage as a new attempt (`max`, `delay`); refused, with the reason in the ledger, while a lineage is live or past `max` | `!Clone 3` = `{max: 3}` |
| `!Pause` / `!Resume` | Pause / resume jobs; `job: null` = the whole queue | |
| `!Interact` | Send `input` / `keypress` to a terminal; optional `until:` condition + `timeout` | |
| `!Post` | Message a job's mailbox, or a `channel:` (`body`, `msg_type`, `from_name`, `meta`; `priority` ranks a mailbox, a channel is read in order) | |
| `!Meta` | Set (`values`) or delete (`delete_keys`) job metadata | |
| `!Collect` | Copy a job's `artifacts` from where it runs to `dest: project` (default) or `archive` | |
| `!SetResource` | Set a pool's `capacity` for good (its base; a new name creates the pool), or hold it `until:` a time, an epoch or a duration, then back to its base | |
| `!Compose` | Merge `jobs:` / `edges:` (or `spec:`) into the running graph, or run `ops: [...]` one after the other; `replace: true` cancels live namesakes | |
| `!Retract` | Remove edges by id, id prefix or name, all or none (`watcher rm`, `schedule cancel`) | `!Retract name` |
| `!Pop` | Undo a layer: cancel its live jobs, retract its edges (finished jobs stay) | `!Pop c7` |
| `!Approve` / `!Deny` | Apply (admitted afresh) or drop a write held for review | `!Approve 12` |
| `!Log` | Log a message | `!Log "msg"` |
| `!Sleep` | Wait: delays what follows it inside `!Compose {ops: [...]}` (the operations of a plain `do:` list start together) | `!Sleep 5s` |

Targeting: `select: {jobs, groups, tags, status_in, meta}`; `job: x` and
`group: g` are sugar. `!Kill {select: {status_in: [paused]}}` kills every paused job.

### Conditions

| Tag | Fields | Fires when |
|-----|--------|-----------|
| `!OutputCondition` | `pattern` | a source job prints a matching line |
| `!StatusCondition` | `status` (one or a list) | a source job reaches a status |
| `!AllDoneCondition` | | every job matched by the source is done |
| `!TimeCondition` | `interval`, `at`, `cron`, `jitter` | a time is due |
| `!PostCondition` | `channel`, `msg_type` | a message is posted (channel or mailbox); either is read as `event.body`, `event.sender`, `event.msg_type`, `event.meta`, `event.body_json`, plus `event.seq` for a channel and `event.priority` for a mailbox |
| `!MetaCondition` | `key`, `value` | a job's metadata is set |
| `!QuietCondition` | `seconds`, `not_while` | a job's visible output is stable |
| `!ScreenCondition` | `match`, `warmup`, `poll_interval` | the rendered tmux screen matches |

A quiet or screen edge is asked, at each tick, for every live job its source
selects at that moment (a group, or a name submitted later), and fires with that
job as `self`.
| `!DesiredCountCondition` | `min`, `max` | fewer than `min` (or more than `max`) source jobs are alive |
| `!RelayCondition` | `channel`, `exclude_self`, `turn_signal` | a channel post should be relayed |
| `!StateMachineCondition` | `transitions: [{from_state, to_state, when, operations}]` | a transition's condition matches |
| `!AllOfCondition` / `!AnyOfCondition` | `conditions` | all / any sub-conditions matched |

Statuses: `pending`, `waiting`, `blocked`, `queued`, `running`, `paused`,
`success`, `failed`, `cancelled`. In Python, `JobStatus.is_terminal` is true
for `success`/`failed`/`cancelled`, and `JobStatus.is_done` adds `blocked`.

### Edges

| Field | Default | Meaning |
|-------|---------|---------|
| `source` | `null` | Selector of watched jobs |
| `condition` | | when to fire; `on: <shorthand>` (`success`, `fail`, `done`, `<status>`, `output "pat"`) |
| `do` / `target` | | operation(s) to fire; `submit: {spec}` is sugar for `!Submit` |
| `when` | `null` | runtime guard expression (`!raw`); fails closed |
| `extract` | `null` | `{name: pattern}` captures from the source job's output |
| `max_fires` / `once` | `1` | fire budget; `null` = unlimited |
| `until` | `null` | stop at a time (`"4h"`, ISO date) or when a condition holds |
| `then` | `[]` | operations fired when the edge exhausts |
| `cooldown` | `0` | drop matches within this long of the last fire (duration) |
| `debounce` | `0` | fire once the guarded matches go quiet this long, with the latest (duration) |
| `name` | `null` | identity: adding an edge with the same name replaces it |
| `disabled` | `false` | registered but inert |

Sugar tags build edges; every Edge field above can be passed through them:

| Sugar | Parameters |
|-------|-----------|
| `!OnOutput` | `source`, `match`, `do` |
| `!OnStatus` | `source`, `status`, `do` |
| `!WhenAllDone` | `source`, `do` |
| `!KeepRunning` | `source`, `spawn`, `min: 1`, `max` (unlimited fires) |
| `!Every` | `interval`, `do` (unlimited fires) |
| `!At` | `at`, `do` (fires once, when the clock reaches `at`) |
| `!OnPost` | `channel`, `do`, `msg_type` (unlimited fires) |
| `!Relay` | `source`, `channel`, `exclude_self: true`, `turn_signal` |
| `!Supervised` | `supervisor`, `source`, `max_retries: 2`, `timeout: 120` |

### Jobs

| Field | Meaning |
|-------|---------|
| `run` (or `command`) + `args` | the command; `args` are shell-quoted. `!Cmd {bin, args, ...}` builds one structurally |
| `name`, `group`, `tags` | identity, used by selectors |
| `after` / `depends_on` | dependencies: `[build, "lint:run"]` or `{job, on_fail: cancel|run|always|block, when, extract}` |
| `retry` | `3` or `{max: 3, delay: 30s}` |
| `on_output`, `on_status`, `on_fail`, `then` | inline edges sourced on this job's lineage (its retries, never a namesake); each fires once, unless a `then:` entry says `once: false` |
| `extract` | `{key: pattern}` saved as job metadata when the job finishes |
| `timeout`, `priority`, `resources` | limits and scheduling (`resources: {gpu: 1}`); a timeout counts the real seconds the job could run (whatever the daemon's `clock:` says): not a machine's sleep, not a pause. That count is the job's `elapsed`, its reported duration |
| `env`, `cwd`, `pty` | environment, directory, terminal (`pty: false` = plain pipes) |
| `stdin`, `stdin_text`, `stdin_from` | a file, inline text, or another job's output (exclusive): bytes on its stdin, `pty` or not |
| `host`, `image`, `worktree`, `artifacts` | where it runs and what to collect; `worktree: {branch: B}` keeps its work on a new branch |
| `scope` | selectors (all must match) for the jobs it may touch and create, through its own edges or a client running inside it; its children inherit it. A guardrail, not security |

Durations accept `30s`, `5m`, `1h30m`.

## Guides

### Dependencies and retries

`after:` waits for upstream jobs. A dependency follows the upstream's whole
retry lineage: it fails only once the lineage is exhausted, and a later
successful attempt satisfies it. `on_fail:` picks what happens then: `cancel`
(default), `block`, `run` or `always`.

```yaml
jobs:
  - name: flaky
    run: "test -f .ok || { touch .ok; exit 1; }"
    retry: 2
  - name: report
    run: echo ran
    after: [flaky]
```

A retry is a new attempt with the **same name**; its tags record the history
(`_lineage`: first attempt's uuid, `_clone_gen`, `_prev_uuid`). In an edge's
`source:` a name matches every attempt that carries it, earlier runs included;
in an operation or a CLI command it means the newest attempt of that name, and
a first attempt's uuid stands for its whole lineage. Only one attempt per
lineage is live at a time. A timeout is a failure, so `retry` applies.

Every job gets these env vars: `BROODMON_JOB_NAME`, `BROODMON_JOB_UUID`,
`BROODMON_ATTEMPT`, `BROODMON_PREV_UUID`, `BROODMON_DAEMON`, `BROODMON_SOCKET_DIR`,
`BROODMON_ARTIFACT_DIR` / `BROODMON_JOB_DIR` (empty without an `artifact_dir`),
and `BROODMON_CLOCK` (see [Schedules and time](#schedules-and-time)).
`default_env:` adds to (or overrides) them. `BROODMON_SOCKET_DIR` is where the
job's daemon keeps its socket, and the default socket dir of the CLI and of
`BroodmonClient` inside the job: `broodmon --name "$BROODMON_DAEMON" post
--channel room "..."` reaches that daemon wherever it was started.

### Reacting to output

```yaml
jobs:
  - name: train
    run: python train.py
    group: trials
    on_output:
      "OOM": !Kill
      "val_loss=([\\d.]+)":
        when: !raw "${float(match) > 2.0}"
        do: !Kill
    retry: 2
edges:
  - !OnOutput
    source: {groups: [trials]}
    match: "val_loss="
    extract: {loss: "val_loss=([\\d.]+)"}
    max_fires: null
    do: !Post { channel: metrics, body: !raw "${loss}" }
```

A single unnamed capture group becomes `${match}` (inline `on_output`) or the
extract key (`${loss}`); named groups `(?P<name>...)` become `${name}`. Each
`on_output:` pattern, and `on_fail:`, fires once for the job's lineage: the
first matching line, the first failed attempt. To react every time, write
`then: [{on: fail, once: false, do: ...}]`.

### Resources, hosts, containers, worktrees

```yaml
resources: {cpu: 8, mem_gb: 32, gpu: 2}
default_cost: {cpu: 1, mem_gb: 2}
jobs:
  - name: train-large
    run: python train.py --model=big
    resources: {cpu: 4, mem_gb: 24, gpu: 2}
    priority: 10
  - name: lint
    run: ruff check .
```

Jobs are packed into the pools by priority; a waiting high-priority job
reserves capacity so a stream of small jobs can't starve it. `parallelism: N`
is sugar for `resources: {slots: N}`. A job asking for more than the pool is
capped with a warning, or fails with `overcommit: error`.

`!SetResource {name, capacity}` sets a pool's base for good (`pool N` sets the
`slots` pool). With `until:` (an ISO time, an epoch, or a duration from the
fire) it holds the pool at `capacity` until then: running jobs keep running,
queued ones wait, and the pool returns to its base by itself, across a daemon
restart too. Of overlapping holds the one ending last wins; a change for good
ends the hold. A hold needs a pool that exists.

```yaml
edges:
  - !OnOutput                      # a worker hit its provider's quota
    source: {groups: [colony]}
    match: "QUOTA provider="
    extract: {quota: "QUOTA provider=(?P<provider>\\S+) until=(?P<until>\\S+)"}
    max_fires: null
    do: !SetResource
      name: !raw "${provider}"
      capacity: 0
      until: !raw "${until}"
```

Hosts are named execution environments:

```yaml
hosts:
  gpu-box:
    ssh: user@gpu-machine:2222
    resources: {gpu: 2, slots: 16}
    init: "source ~/envs/ml/bin/activate"
  sandbox:
    image: python:3.12
    volumes: ["./data:/data:ro"]
    lifetime: per_job
jobs:
  - name: train
    run: python train.py
    resources: {gpu: 1}          # auto-placed on a host that can fit it
  - name: agent
    run: ./agent.sh
    host: sandbox
    worktree: true               # isolated git worktree, mounted at /workspace
  - name: quick
    run: pytest
    image: python:3.12           # anonymous per-job container
```

`init`, `cd` and env exports form one `&&` chain: if any fails, the command
doesn't run and the job fails. An unknown `host:` name fails the job. A
pipeline composed into a running daemon may bring hosts of its own; its jobs,
and any later submit, name them like the daemon's.

A container host may name a `build:` Dockerfile, built as its container starts
with its `build_args:` mapping (the runtime's cache makes later builds no-ops). A shared container belongs to
the daemon that started it, which stops it as it ends (a shutdown cancels what
runs, starts nothing that still waited, and removes it): jobs that start together
share it, one left running by a daemon that is gone is replaced, and one a live
daemon owns fails the job. With `clock: true`, each job sees the
daemon's clock (a pipeline's `clock:`) through the libfaketime its image preloads
(`LD_PRELOAD`): broodmon sets `FAKETIME` and `TZ` per job.
`worktree: true` runs the job in a fresh `git worktree` of the daemon's repo
(locally, or mounted into a container), detached at `HEAD`. It stays for
whatever reacts to the job (`jobs.worktree(...)`, `!Collect`, a job run in it)
and is removed when the queue drains or the daemon shuts down, collected or
not; it is kept, with a log line, only when its artifacts could not be saved.
`worktree: {branch: work-a}` makes it on a new branch instead (a compose onto a
branch that exists is refused; a retry continues the branch). Such a worktree
ends with its attempt: what it holds is committed to the branch, which is then
the handle on the work, and the checkout is removed (kept only if that commit
failed). The commit happens before the job reads as finished and before removing
it, after a success, a failure, a timeout or a kill alike:

```yaml
jobs:
  - name: fix-a
    run: ./agent.sh
    worktree: {branch: "agents/fix-a"}   # or !raw "agents/${self.name}"
    timeout: 45m
```

### Artifacts

```yaml
execution:
  artifact_dir: /absolute/path/to/runs/latest
jobs:
  - name: train
    run: "python train.py --out $$BROODMON_JOB_DIR"
    artifacts: ["checkpoints/*.pt", "metrics.json"]
```

With an `artifact_dir`, each job gets `artifact_dir/jobs/<name>/` (suffixed with
the uuid if a same-named job already claimed it) holding `output.log`,
`meta.json` and its collected `artifacts`, and `run` saves the pipeline
snapshot as `artifact_dir/pipeline.yaml`. Artifacts are copied from remote
hosts, containers and worktrees after a successful run; a plain local job
writes into `$BROODMON_JOB_DIR` itself. `!Collect {dest: project}` copies a
job's artifacts from where it runs into the project root: from a remote host or
a shared container or a detached worktree while they live (a worktree with a
branch is gone once its attempt ended: read the branch).

#### Replay validation on the same candidate

Submit generation and validation as separate jobs. Keep the candidate archive
and the daemon's store across restarts. The producer's attempt UUID identifies
who produced the bytes. Their SHA-256 digest identifies what to validate.

1. Set `execution.artifact_dir` to an absolute archive path readable by the
   validator. Worktree collection runs `rsync` from the producer's worktree,
   so a relative destination resolves inside that worktree. With `worktree: true`
   and `artifacts: ["candidate-*"]`, have the producer hash its bytes and create
   `candidate-<BROODMON_JOB_UUID>-<sha256>` in its working directory using
   exclusive creation. Close the file and print a JSON record with `producer`
   (the attempt UUID), `sha256`, and `path` (the filename joined to the
   injected `BROODMON_JOB_DIR`). For a local producer writing directly into a
   shared archive, publish the absolute path it wrote. Treat the archived bytes
   as write-once.
2. After the producer succeeds, read its record with `client.get_output(producer_uuid)`
   and verify the file exists at the published path. Keep a copy of the JSON
   record alongside the candidate for long-term replay. Submit a validator
   with the archived path and expected digest as arguments. Tag its job with
   the producer UUID, path, input digest, validator revision, and environment
   identifier. The example hashes the validator script and identifies the
   local platform and Python version. The validator reads the file once,
   checks its digest, then tests those same bytes. A missing file, a digest
   mismatch, or a rejected candidate gives the job a failing exit status.
3. After a validator interruption, reconnect to the same daemon store and
   submit just the validator using the saved record. On restart the daemon
   restores finished jobs from the last seven days. Within that window you
   can also reread the record with `get_output(producer_uuid)`. For an older
   producer, use the archived record even if you kept the database. To try another
   validator, submit its command with its own revision and environment tags.
   Each submission returns a new UUID linking its verdict and output. A pass
   applies to that input digest, validator revision, and environment.
   Both the interrupted attempt and the replay keep their own status.

For example, in a local async client session, `producer_uuid` is the saved
producer attempt and `validator_source` is the Python script to run.

```python
import json
import platform
import shlex
import sys
from hashlib import sha256

record, _ = await client.get_output(producer_uuid)
artifact = json.loads(record)
assert artifact["producer"] == producer_uuid
path, digest = artifact["path"], artifact["sha256"]
validator_uuid = await client.submit(
    shlex.join([sys.executable, "-c", validator_source, path, digest]),
    pty=False,
    tags={
        "producer": producer_uuid, "artifact": path, "sha256": digest,
        "validator_revision": sha256(validator_source.encode()).hexdigest(),
        "environment": f"{sys.platform}-{sys.implementation.name}-{platform.python_version()}",
    },
)
```

Look up `validator_uuid` to inspect a single run, or trace every validator
for the digest through the daemon's recent job history.

```python
for attempt in await client.list_jobs(tag=f"sha256={digest}"):
    print(attempt.uuid, attempt.status, attempt.tags)
    print(await client.history(job=attempt.uuid))
    output, _ = await client.get_output(attempt.uuid)
    print(output.decode())
```

Run `pytest -q tests/test_validation_replay.py` for the executable recipe.
It collects the candidate from a disposable producer directory, removes the
source file, interrupts the first validator, and replays from the archive after
a daemon restart. It checks both verdicts and the single producer execution.
It also exercises changed, substituted, and missing
candidate bytes. [tests/test_validation_replay.py](tests/test_validation_replay.py)

### Dynamic pipelines

`!Compose` merges jobs and edges into the running graph; names are identities.
An edge with an existing name replaces it. A job whose name belongs to a live
job (not done) is refused, with the whole compose, unless the op says
`replace: true`, which cancels the live namesake; a finished namesake stays as
history. `layer: c7` on a `!Submit`/`!Compose` labels what it grows: its jobs
(tag `_layer`), its edges, and whatever they create in turn; `!Pop c7` (`broodmon
pop c7`) takes it back out. With `then:` an edge can replace itself when it exhausts:

```yaml
edges:
  - !KeepRunning
    name: explore
    source: {groups: [workers]}
    min: 8
    spawn: !Submit { run: python worker.py, group: workers }
    until: 1h
    then: !Compose
      edges:
        - !KeepRunning
          name: explore
          source: {groups: [workers]}
          min: 2
          spawn: !Submit { run: python worker.py, group: workers }
```

`!KeepRunning` respawns until `min` jobs of the source are alive; with `max`
it also kills the surplus. Iterate until convergence with an unlimited
`!WhenAllDone` that keeps adding to the group:

```yaml
edges:
  - !WhenAllDone
    source: {groups: [trials]}
    max_fires: null
    until: !MetaCondition { key: converged, value: "true" }
    do: !Submit { name: assess, run: python suggest_next.py, group: trials }
```

`suggest_next.py` submits more trials (`broodmon submit ...`) or signals
`broodmon meta --self converged=true`.

Operations themselves can be computed at fire time: a `!deferred` target is
composed by Dracon when the edge fires, with the fire's variables in scope (no
`!raw` needed inside):

<!-- fragment: edge -->
```yaml
!OnOutput
source: {groups: [trials]}
match: "val_loss="
extract: {loss: "val_loss=([\\d.]+)"}
max_fires: null
do: !deferred
  !if ${float(loss) > 2 * float(jobs.min_meta('loss', group='trials'))}:
    then: !Kill self
    else: ~
```

Define your own sugar with a Dracon `!fn` template:

```yaml
!define RetryWithBackoff: !fn
  !require source: "what to watch"
  !set_default retries: 3
  !fn : !OnStatus
    source: ${source}
    status: failed
    do: !Clone { delay: 30s }
    max_fires: ${retries}

edges:
  - !RetryWithBackoff { source: train }
```

### Channels

```yaml
channels:
  - {name: debate, retention: 100}
jobs:
  - {name: claude, run: claude, group: debaters}
  - {name: gemini, run: gemini, group: debaters}
edges:
  - !Relay { source: {groups: [debaters]}, channel: debate }
  - !OnPost
    channel: debate
    when: !raw "${event.body_json.get('score', 0) > 9}"
    do: !Log "high score"
```

A channel exists from its first post; its `retention` comes from the config the
daemon starts with or from the first compose that declares the channel (a
retention already set stays). `!Relay` types each new channel message into every
running source job, minus those whose sender is the job's own name (so a job
posts with `--from "$BROODMON_JOB_NAME"`); a job's first delivery carries the
channel's backlog. Post from a shell with `broodmon post --channel debate
"your move"` (`--meta k=v` travels with it; `--priority` ranks a mailbox only);
read with `broodmon inbox --channel debate [--since N] [-f]`. An edge reads the
post that fired it as `event.sender`, `event.body`, `event.msg_type`,
`event.meta`, a JSON body as `event.body_json`.

### Supervised failures

`execution.supervisor: "claude -p --model haiku"` (or the `!Supervised` edge)
runs a visible consult job on each failure, with a failure report on stdin.
Its output decides: `RETRY`/`NEXT` clones the failed job (within
`max_retries`), `ABORT`/`DONE` cancels everything outstanding.

### Schedules and time

`!Every { interval: 5m, do: ... }` fires periodically; `!TimeCondition` also
takes `at:` and `cron:`. `broodmon submit "cmd" --cron "0 9 * * *"` (or
`--at`, or `--delay 5m`; `--delay`/`--jitter` also take `uniform(a,b)` and
`normal(m,s)`) registers a time edge that submits the job when due. Time edges
work in the daemon and in `run`.

Time edges run on the daemon's clock, which is the real time unless a pipeline
declares one: `clock: {start: "2026-12-01T10:20", rate: 60}` makes its world
start at 10:20 and run a minute per real second (composing one resets it; a
restart keeps it). A matching time condition sets `${now}`, the clock's time.
Clients read it with `get_clock()` and hear it reset as a `clock` event, which
an open `BroodmonWorld` follows; a job reads `broodmon.clock.now()`, from
`$BROODMON_CLOCK`. A job's `timeout` is counted on that clock too (at `rate:
60`, `timeout: 10m` is ten real seconds).

### Daemon and CLI

```bash
broodmon daemon --name proj --bg             # store: ~/.broodmon/proj.db, log: /tmp/broodmon-proj.log
broodmon --name proj submit "make test" --group ci --retry 2
broodmon --name proj ls
broodmon --name proj output -f test          # follow output
broodmon --name proj attach test             # native tmux attach
broodmon --name proj interact worker --input "go" --wait-pattern DONE -t 600
broodmon --name proj kill --group ci
broodmon --name proj pool +4                 # resize the slot pool
broodmon --name proj meta worker phase=done
broodmon --name proj compose +more-jobs.yaml
broodmon --name proj dashboard               # board for a running daemon
broodmon --name proj shutdown
```

`broodmon run` uses a tmux board on a terminal and falls back to headless
output otherwise. `-j N` sets the slot pool. Several `--wait-*` flags of one
`interact` wait for whichever holds first; any other condition goes in a layered
file under `command:` (`command: {until: !AllOfCondition {...}}`). A request the
daemon cannot serve (a body over 65536 characters, an unknown job, `restart` of a
live job) is an `error:` line and exit 1. Edges and their state survive
daemon restarts, and so does a week of job history: attempts settled in the last
7 days are listed again (never re-run), one the old daemon left running settles as
`failed` with a `lost` event, and the store keeps every attempt's output.

Config layers merge most-specific last: `~/.broodmon/config.yaml`, then
`.broodmon.yaml` found in the current or a parent directory, then `+file.yaml`
arguments, then flags. `broodmon config validate +file.yaml` checks a config.
`+file.yaml` and `++var value` (or `++var=value`) apply to the whole command
line wherever they are typed.

A command typed on the command line (`broodmon "cmd"`, `broodmon submit "cmd"`)
is shell, passed to the job as typed: `$(...)`, `${VAR}` and `$VAR` are the
shell's, never Dracon's (`broodmon submit 'codex exec "$(cat prompt.md)"'`).
Commands in a `+file.yaml` are Dracon strings, so `${...}` interpolates there
(`run: "python train.py --seed ${s}"`); use a YAML job when a command needs a
`++var`.

### What a daemon starts with, what a compose brings

`broodmon --name proj +daemon.yaml daemon --bg` reads the execution settings of
its config: the resource pools (`resources`, `parallelism`, `default_cost`),
`artifact_dir`, `default_env`, `review`, `supervisor`, and the channels'
`retention`. Its edges are registered; its `jobs:` are not run (compose them).

A later `compose` adds jobs, edges, hosts and a `clock:`, and brings what its
settings declare that the daemon lacks: the pools of its `resources:` (before
its jobs are queued), the `retention` of its `channels:`, its named `filters:`.
It never changes one that exists: a pool keeps its capacity (a keeper may be
holding it at 0) and a channel its retention; `!SetResource` resizes a pool.
The daemon's own settings (`default_cost`, `overcommit`, `default_env`,
`review`, `artifact_dir`, `supervisor`) are not applied. The compose says what
it created, kept and did not apply (on stderr from the CLI, as warnings from
`client.compose`). A scoped job cannot create a pool: its compose is refused.

### Terminal or pipes

A job runs in a tmux session by default (`pty: true`): its output is
line-buffered and carries terminal codes, `interact --input` and `!Relay` type
into it, and `attach` works. With `pty: false` it runs on plain pipes: clean
output, but programs block-buffer their stdout (an `on_output:` edge may fire
only when the job ends: use `python -u` or `stdbuf -oL`), input sent to it ends
with a carriage return rather than a newline, and a program that reads a stdin
nobody feeds waits until its timeout. `stdin_text:` or `stdin: file` gives a job
its input as a file, with an end: the way to hand a prompt to a command-line
agent, in either mode. `stdin_from: JOB` is bytes too, in either mode: the
source's output through a fifo, then its end (a stdin so fed is not the one
`interact --input` types into).

### Admission: the ledger, scopes, review

Every write goes through one door (`FireContext.fire`), from the CLI, MCP, the
wire, edges and composing jobs alike, and leaves one entry in the ledger: who
(`user`, or `job:<uuid>` for a client running inside a job), from where (`wire`,
`watcher:<name>`), what it created and touched.

```bash
broodmon --name proj history [JOB] [--layer L]   # newest last; + created, ~ touched
broodmon --name proj explain JOB                 # why it exists, back to the user
broodmon --name proj approve 12                  # a write held for review
```

- **Scope** (`scope:` on a job): what the job, its edges and its clients may
  touch and create; children inherit it. `shutdown` and the resource pools
  (`pool`, `!SetResource`) need an unscoped origin. A guardrail and
  attribution, not security.
- **Review** (`execution.review: !raw "${op.type == 'compose' and origin.actor
  != 'user'}"`): a matching write is held, not applied, until an unscoped origin
  approves it (admitted afresh then) or denies it. A restart expires what is held.

### MCP

```json
{"mcpServers": {"broodmon": {"command": "broodmon", "args": ["--name", "proj", "mcp"]}}}
```

Two tools. `broodmon(yaml)` takes any YAML in the vocabulary and acts on the
type it builds: a pipeline composes, an edge registers, an operation fires
(`!Kill worker`, `!Interact {job: w, input: go, until: !QuietCondition {seconds: 5}}`),
a list does each in order. `broodmon_read(target)` reads `jobs`, `job:<ref>`,
`output:<ref>`, `inbox[:<ref>]` (unread messages, which it marks read),
`channel:<name>`, `edges`, `group:<name>`, `meta:<ref>` or `queue`. `self` is
`$BROODMON_JOB_UUID`, so what defaults to it needs the server to run inside a
job. New operations need no MCP code.

### Python

```python
from broodmon.client import BroodmonClient, InProcessBroodmonClient
from broodmon.conditions import MetaCondition
from broodmon.daemon import DaemonServer
from broodmon.operations import InteractOperation, KillOperation

async with BroodmonClient("proj") as c:
    uid = await c.submit("python worker.py", name="worker", group="batch")
    await c.fire(InteractOperation(job="worker", input="go",
                                   until=MetaCondition(key="phase", value="done")))
    await c.fire(KillOperation(job=uid))
    snaps = await c.wait("group:batch", timeout=60)  # zero-polling, event-driven
    assert all(s.status.is_done for s in snaps)
```

`BroodmonClient.fire` takes any operation; `compose` takes a `Pipeline`;
`watcher_add` takes an `Edge`; `wait(selector, *, timeout=None, require_match=True)`
waits without polling for every job matching any `Selector` or selector string
(`"job"`, `"group:name"`, `"tag:k=v"`, `"tag:k"`). For embedded daemons,
`DaemonServer(name=..., n_parallel=4, resources={"gpu": 1})` configures custom
resource pools alongside `slots` and pairs with `InProcessBroodmonClient(server)`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).
