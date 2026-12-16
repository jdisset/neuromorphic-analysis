"""Explicit executable algebra -- the discriminated union of things a job can run."""

from __future__ import annotations

import importlib
import re
import shlex
from typing import Annotated, Literal

from pydantic import BaseModel, Field, model_validator

from .model import Model, Runtime


_SHELL_META = re.compile(r"[&|;<>$`()*?\\~{}\[\]]")


def _resolve_dotted(dotted: str) -> type | None:
    """`module:Class` / `module.Class` -> class. Raises on bad import; None if malformed."""
    dotted = dotted.lstrip("!")
    module_name, _, class_name = dotted.rpartition(":")
    if not module_name:
        module_name, _, class_name = dotted.rpartition(".")
    if not module_name or not class_name:
        return None
    cls = getattr(importlib.import_module(module_name), class_name)
    return cls if isinstance(cls, type) else None


def _import_program_class(dotted: str) -> type[BaseModel]:
    cls = _resolve_dotted(dotted)
    if not (cls and issubclass(cls, BaseModel) and hasattr(cls, "load")):
        raise TypeError(f"program_class {dotted!r} is not a @dracon_program-decorated BaseModel")
    return cls


def _deferred_program_class(node: object) -> type[BaseModel] | None:
    """The runnable program class a deferred node builds (BaseModel with `.run`), else None."""
    tag = getattr(getattr(node, "value", None), "tag", None)
    if not isinstance(tag, str):
        return None
    try:
        cls = _resolve_dotted(tag)
    except (ImportError, AttributeError):
        return None
    if cls and issubclass(cls, BaseModel) and hasattr(cls, "run"):
        return cls
    return None


class ShellExec(Model):
    type: Literal["shell"] = "shell"
    command: Runtime
    args: list[Runtime] = []

    def shell_string(self) -> str:
        quoted = " ".join(shlex.quote(a) for a in self.args)
        return f"{self.command} {quoted}".strip()


class PipelineExec(Model):
    model_config = {"arbitrary_types_allowed": True}
    type: Literal["pipeline"] = "pipeline"
    pipeline: object  # Pipeline (forward ref avoids circular import)


class DraconExec(Model):
    """Run a BaseModel with `.run()`. Exactly one form:

    - `program=<instance>`: ship a constructed model (eager).
    - `program_path` + `context` [+ `program_class`]: worker composes the recipe
      with the given context (lazy); `program_class` routes through the program's
      own `@dracon_program` loader for its `context_types`.
    - `deferred=<DeferredNode>`: program authored inline as a native dracon block
      (`!deferred:pkg:Prog` + `<<: !include` + overrides), composed in launcher
      scope but constructed in the worker. Class and its `context_types` are read
      from the node tag. Full dracon layering, no context map.
    """

    model_config = {"arbitrary_types_allowed": True}
    type: Literal["dracon"] = "dracon"
    program: BaseModel | None = None
    program_path: str | None = None
    program_class: str | None = None
    context: dict[str, object] = {}
    deferred: object | None = None  # dracon DeferredNode (kept opaque to avoid import cycle)
    isolation: Literal["thread", "subprocess"] = "subprocess"

    @model_validator(mode="after")
    def _xor_program(self):
        n_set = sum(x is not None for x in (self.program, self.program_path, self.deferred))
        if n_set != 1:
            raise ValueError("DraconExec needs exactly one of {program, program_path, deferred}")
        if self.program_path is None and (self.context or self.program_class):
            raise ValueError("context: and program_class: only apply with program_path:")
        return self

    def resolve(self) -> BaseModel:
        if self.deferred is not None:
            return self._resolve_deferred()
        if self.program is not None:
            return self.program
        assert self.program_path is not None
        if self.program_class is not None:
            cls = _import_program_class(self.program_class)
            program = cls.load(self.program_path, context=dict(self.context))  # pyright: ignore[reportAttributeAccessIssue]
        else:
            from dracon import DraconLoader

            loader = DraconLoader(capture_globals=True, context=dict(self.context))
            program = loader.load(self.program_path)
        if not isinstance(program, BaseModel):
            raise TypeError(f"program_path {self.program_path!r} did not produce a BaseModel")
        return program

    def _resolve_deferred(self) -> BaseModel:
        cfg = getattr(_deferred_program_class(self.deferred), "_dracon_program_config", None)
        ctx = dict(cfg.get("context", {})) if cfg else {}
        program = self.deferred.construct(context=ctx)  # type: ignore[attr-defined]
        if not isinstance(program, BaseModel):
            raise TypeError(f"deferred executable did not produce a BaseModel, got {type(program)}")
        return program

    @staticmethod
    def inject_program_context(program: BaseModel) -> None:
        cfg = getattr(program, "_dracon_program_config", None)
        if not cfg:
            return
        ctx = cfg.get("context", {})
        if not ctx:
            return
        from dracon.deferred import DeferredNode

        for val in program.__dict__.values():
            if isinstance(val, DeferredNode):
                val._loader.update_context(ctx)  # type: ignore[union-attr]
            elif isinstance(val, list):
                for item in val:
                    if isinstance(item, DeferredNode):
                        item._loader.update_context(ctx)  # type: ignore[union-attr]


class ComposeExec(Model):
    model_config = {"arbitrary_types_allowed": True}
    type: Literal["compose"] = "compose"
    spec: object


ExecutableSpec = Annotated[
    ShellExec | PipelineExec | DraconExec | ComposeExec,
    Field(discriminator="type"),
]


def _shell_exec_from_string(s: str) -> ShellExec:
    if _SHELL_META.search(s):
        return ShellExec(command=s)
    parts = shlex.split(s)
    return ShellExec(command=parts[0], args=parts[1:]) if parts else ShellExec(command="")


def coerce_executable(v: object) -> ExecutableSpec:
    """Coerce raw values into ExecutableSpec for terse authoring."""
    if isinstance(v, (ShellExec, PipelineExec, DraconExec, ComposeExec)):
        return v
    from dracon.deferred import DeferredNode

    if isinstance(v, DeferredNode) and _deferred_program_class(v) is not None:
        return DraconExec(deferred=v.detach())  # detach: bound blob, fail-fast on outer refs
    if isinstance(v, str):
        return _shell_exec_from_string(v)
    if isinstance(v, dict) and "type" in v:
        return v  # type: ignore[return-value]  # let pydantic discriminate
    from .pipeline import Pipeline

    if isinstance(v, Pipeline):
        return PipelineExec(pipeline=v)
    from .operations import ComposeOperation

    if isinstance(v, ComposeOperation):
        return ComposeExec(spec=v.spec)
    if isinstance(v, BaseModel) and hasattr(v, "run"):
        return DraconExec(program=v)
    if hasattr(v, "to_shell"):
        return _shell_exec_from_string(v.to_shell())  # type: ignore[union-attr]
    if isinstance(v, dict):
        return ShellExec(**v)
    return v  # type: ignore[return-value]  # let validation fail naturally
