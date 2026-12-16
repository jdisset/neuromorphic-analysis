"""Host models and command transport."""

from __future__ import annotations

import hashlib
import json
import os
import shlex
from typing import Annotated, Literal

from pydantic import BeforeValidator, model_validator

from . import clock
from .model import Model
from .utils import ENV_NAME

_KEEPALIVE = {"ServerAliveInterval": "30", "ServerAliveCountMax": "3"}
OWNER = (
    "broodmon.owner"  # the label a container carries: the process id of the daemon that started it
)


def _wrap_command(
    command: str,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    init: str | None = None,
) -> str:
    # one && chain: a failing init, cd or export never reaches the command
    if bad := [k for k in env or {} if not ENV_NAME.fullmatch(k)]:
        raise ValueError(f"invalid env var name(s): {bad}")
    steps = [init] if init else []
    if cwd:
        steps.append(f"cd {shlex.quote(cwd)}")
    steps += [f"export {k}={shlex.quote(v)}" for k, v in (env or {}).items()]
    return " && ".join([*steps, f"{{ {command}\n}}" if steps else command])


class Host(Model):
    """Execution environment. Used as-is for local execution."""

    resources: dict[str, float] = {}
    env: dict[str, str] = {}
    cwd: str | None = None
    init: str | None = None
    worktree: bool = False

    def wrap(
        self,
        command: str,
        *,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        tty: bool = True,
        job_uuid: str = "",
    ) -> str:
        merged_env = {**self.env, **(env or {})}
        return _wrap_command(command, cwd=cwd or self.cwd, env=merged_env or None, init=self.init)

    def copy_command(self, cwd: str, pattern: str, dest: str, job_uuid: str = "") -> str | None:
        """Shell command copying `pattern` (a glob relative to `cwd`) into `dest`.
        None = the files are already local and in place."""
        if self.worktree:
            return f"cd {shlex.quote(cwd)} && rsync -a {pattern} {shlex.quote(dest)}/"
        return None


class SSHHost(Host):
    """Remote execution via SSH."""

    ssh: str  # "user@host" or "user@host:port"
    key: str | None = None
    port: int = 22
    ssh_options: dict[str, str] = {}

    @model_validator(mode="before")
    @classmethod
    def _split_port(cls, data):
        if isinstance(data, str):
            data = {"ssh": data}
        if isinstance(data, dict) and isinstance(data.get("ssh"), str):
            target, _, port = data["ssh"].rpartition(":")
            if target and port.isdigit():
                data = {**data, "ssh": target, "port": int(port)}
        return data

    def _ssh_args(self) -> list[str]:
        parts = ["ssh"]
        if self.key:
            parts.extend(["-i", self.key])
        if self.port != 22:
            parts.extend(["-p", str(self.port)])
        for k, v in {**_KEEPALIVE, **self.ssh_options}.items():
            parts.extend(["-o", f"{k}={v}"])
        return parts

    def wrap(self, command: str, *, tty: bool = True, **kw) -> str:
        inner = super().wrap(command, **kw)
        return shlex.join([*self._ssh_args(), *(["-tt"] if tty else []), self.ssh, inner])

    def copy_command(self, cwd: str, pattern: str, dest: str, job_uuid: str = "") -> str:
        # the remote path is expanded by the remote shell: quote cwd, keep the glob
        src = f"{self.ssh}:{shlex.quote(cwd)}/{pattern}"
        ssh_arg = shlex.join(self._ssh_args())
        return f"rsync -az -e {shlex.quote(ssh_arg)} {shlex.quote(src)} {shlex.quote(dest)}/"

    def __str__(self) -> str:
        return self.ssh if self.port == 22 else f"{self.ssh}:{self.port}"


class ContainerHost(Host):
    """Execution inside a container via docker/podman. `build` is a Dockerfile the image is built
    from, with `build_args`, as its container starts: the runtime's cache makes every build after the
    first with the same arguments a no-op.
    With `clock`, a job sees the daemon's world time, through the libfaketime its image preloads."""

    image: str
    runtime: str = "docker"
    volumes: list[str] = []
    lifetime: Literal["shared", "per_job"] = "shared"
    network: str | None = None
    user: str | None = None
    build: str | None = None
    build_args: dict[str, str] = {}
    clock: bool = False

    def _cname(self, job_uuid: str = "") -> str:
        if self.lifetime == "shared":
            sig = f"{self.runtime}:{self.image}:{self.volumes}:{self.network}:{self.user}"
            return f"bm-{hashlib.sha256(sig.encode()).hexdigest()[:12]}"
        return f"bm-{job_uuid[:12]}" if job_uuid else f"bm-{os.urandom(6).hex()}"

    def wrap(
        self, command: str, *, job_uuid: str = "", env: dict[str, str] | None = None, **kw
    ) -> str:
        if self.clock and (world := (env or {}).get(clock.ENV)):
            env = {**(env or {}), **clock.Clock.model_validate_json(world).faketime()}
        inner = super().wrap(command, env=env, **kw)
        return f"{self.runtime} exec -i {self._cname(job_uuid)} sh -c {shlex.quote(inner)}"

    def copy_command(self, cwd: str, pattern: str, dest: str, job_uuid: str = "") -> str:
        # docker cp can't expand globs: tar inside the container, untar locally
        pack = f"cd {shlex.quote(cwd)} && tar cf - {pattern}"
        return (
            f"{self.runtime} exec {self._cname(job_uuid)} sh -c {shlex.quote(pack)}"
            f" | tar xf - -C {shlex.quote(dest)}"
        )

    def start_container(self, job_uuid: str = "", owner: str = "") -> str:
        """Start the container, labelled with the `owner` (a process id) that will stop it. A shared one
        still running under its name was left by a daemon that is gone (see `owner_lives`), and is
        removed first."""
        cname = self._cname(job_uuid)
        args = [self.runtime, "run", "-d", "--rm", "--name", cname, "--label", f"{OWNER}={owner}"]
        if self.network:
            args.extend(["--network", self.network])
        if self.user:
            args.extend(["--user", self.user])
        for v in self.volumes:
            args.extend(["-v", v])
        run = shlex.join([*args, self.image, "sleep", "infinity"])
        if self.build:
            ctx = os.path.dirname(self.build) or "."
            given = [a for k, v in self.build_args.items() for a in ("--build-arg", f"{k}={v}")]
            build = [self.runtime, "build", "-q", "-t", self.image, *given, "-f", self.build, ctx]
            run = f"{shlex.join(build)} && {run}"
        if self.lifetime == "shared":
            run = f"{self.runtime} rm -f {cname} >/dev/null 2>&1; {run}"
        return run

    def owner_lives(self, job_uuid: str = "") -> str:
        """A shell test: the container runs and the process that started it is alive. A shared container
        belongs to one daemon, which stops it as it ends."""
        label = f"{{{{index .Config.Labels {json.dumps(OWNER)}}}}}"
        inspect = shlex.join(
            [self.runtime, "container", "inspect", "-f", label, self._cname(job_uuid)]
        )
        return f'kill -0 "$({inspect} 2>/dev/null)" 2>/dev/null'

    def stop_container(self, job_uuid: str = "") -> str:
        return f"{self.runtime} rm -f {self._cname(job_uuid)}"


_SUGAR = frozenset({"image", "ssh", "host"})  # a null sugar field is absent


def _detect_host(data: object) -> object:
    """Pick the Host subtype from its distinguishing field."""
    if isinstance(data, str):
        return SSHHost.model_validate(data)
    if isinstance(data, dict):
        data = {k: v for k, v in data.items() if v is not None or k not in _SUGAR}
        if data.get("image"):
            return ContainerHost.model_validate(data)
        if data.get("ssh"):
            return SSHHost.model_validate(data)
        return Host.model_validate(data)
    return data


HostSpec = Annotated[ContainerHost | SSHHost | Host, BeforeValidator(_detect_host)]
