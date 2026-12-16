"""Configurable output filters as callable Pydantic models."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Annotated, Literal

from pydantic import Field, GetCoreSchemaHandler
from pydantic_core import CoreSchema, core_schema

from .model import Model
from .utils import strip_ansi


# -- pattern types --


class RegexString(str):
    """String validated as a compilable regex."""

    @classmethod
    def __get_pydantic_core_schema__(
        cls, _source_type: type, _handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        def _validate(v: str) -> str:
            re.compile(v)  # raises re.error if invalid
            return v

        return core_schema.no_info_after_validator_function(_validate, core_schema.str_schema())


class Regex(Model):
    type: Literal["regex"] = "regex"
    pattern: RegexString


class IRegex(Model):
    type: Literal["iregex"] = "iregex"
    pattern: RegexString


Pattern = str | Regex | IRegex


def match_line(pattern: Pattern, line: str) -> bool:
    if isinstance(pattern, IRegex):
        return re.search(pattern.pattern, line, re.IGNORECASE) is not None
    if isinstance(pattern, Regex):
        return re.search(pattern.pattern, line) is not None
    return re.search(pattern, line) is not None


# -- filter step base --


class FilterStep(Model):
    def process(self, text: str) -> str:
        raise NotImplementedError

    def __call__(self, text: str) -> str:
        return self.process(text)


# -- filter models --


class AnsiStrip(FilterStep):
    type: Literal["ansi_strip"] = "ansi_strip"

    def process(self, text: str) -> str:
        return strip_ansi(text)


_CONTROL_KEEP = {"\n", "\t"}


class ControlStrip(FilterStep):
    type: Literal["control_strip"] = "control_strip"
    keep: set[str] = Field(default_factory=lambda: set(_CONTROL_KEEP))

    def process(self, text: str) -> str:
        return "".join(c for c in text if c.isprintable() or c in self.keep)


class LineFilter(FilterStep):
    type: Literal["line_filter"] = "line_filter"
    include: list[Pattern] = []
    exclude: list[Pattern] = []

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        result: list[str] = []
        for line in lines:
            stripped = line.rstrip("\n\r")
            if self.include and not any(match_line(p, stripped) for p in self.include):
                continue
            if any(match_line(p, stripped) for p in self.exclude):
                continue
            result.append(line)
        return "".join(result)


class KeepBefore(FilterStep):
    type: Literal["keep_before"] = "keep_before"
    marker: Pattern

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        result: list[str] = []
        for line in lines:
            if match_line(self.marker, line.rstrip("\n\r")):
                break
            result.append(line)
        return "".join(result)


class KeepAfter(FilterStep):
    type: Literal["keep_after"] = "keep_after"
    marker: Pattern

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        last_idx = -1
        for i, line in enumerate(lines):
            if match_line(self.marker, line.rstrip("\n\r")):
                last_idx = i
        if last_idx == -1:
            return text
        return "".join(lines[last_idx + 1 :])


class KeepBetween(FilterStep):
    type: Literal["keep_between"] = "keep_between"
    start: Pattern
    end: Pattern

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        result: list[str] = []
        inside = False
        for line in lines:
            stripped = line.rstrip("\n\r")
            if not inside and match_line(self.start, stripped):
                inside = True
                continue
            if inside and match_line(self.end, stripped):
                inside = False
                continue
            if inside:
                result.append(line)
        return "".join(result)


class RegexReplace(FilterStep):
    type: Literal["regex_replace"] = "regex_replace"
    pattern: RegexString
    replacement: str = ""
    count: int = 0

    def process(self, text: str) -> str:
        return re.sub(self.pattern, self.replacement, text, count=self.count)


class Trim(FilterStep):
    type: Literal["trim"] = "trim"

    def process(self, text: str) -> str:
        lines = [line.strip() for line in text.splitlines()]
        start = next((i for i, ln in enumerate(lines) if ln), len(lines))
        end = next((i for i in range(len(lines) - 1, -1, -1) if lines[i]), -1) + 1
        lines = lines[start:end]
        return "\n".join(lines) + ("\n" if lines else "")


class Deduplicate(FilterStep):
    type: Literal["deduplicate"] = "deduplicate"

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        if not lines:
            return text
        result = [lines[0]]
        for line in lines[1:]:
            if line != result[-1]:
                result.append(line)
        return "".join(result)


class Head(FilterStep):
    type: Literal["head"] = "head"
    n: int

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        return "".join(lines[: self.n])


class Tail(FilterStep):
    type: Literal["tail"] = "tail"
    n: int

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        return "".join(lines[-self.n :] if self.n else [])


class VtRender(FilterStep):
    """Render raw PTY output through a virtual terminal emulator (pyte).

    Feeds output through a real terminal emulator instead of regex-stripping
    ANSI codes. Properly handles cursor movement, screen redraws, in-place
    overwrites -- essential for TUI applications where regex stripping fails.

    Produces the plain text a human would see: scrollback history followed
    by the current screen content.
    """

    type: Literal["vt_render"] = "vt_render"
    cols: int = 120
    rows: int = 40
    max_history: int = 100_000

    def process(self, text: str) -> str:
        import pyte

        screen = pyte.HistoryScreen(self.cols, self.rows, history=self.max_history)
        stream = pyte.Stream(screen)
        stream.feed(text)

        lines: list[str] = []

        for hist_line in screen.history.top:
            rendered = "".join(
                hist_line.get(col, screen.default_char).data for col in range(self.cols)
            )
            lines.append(rendered.rstrip())

        for row in range(self.rows):
            row_data = screen.buffer.get(row, {})
            rendered = "".join(
                row_data.get(col, screen.default_char).data for col in range(self.cols)
            )
            lines.append(rendered.rstrip())

        while lines and not lines[-1]:
            lines.pop()

        return "\n".join(lines) + ("\n" if lines else "")


class CollapseBlank(FilterStep):
    """Collapse runs of consecutive blank lines to at most N."""

    type: Literal["collapse_blank"] = "collapse_blank"
    max_consecutive: int = 1

    def process(self, text: str) -> str:
        lines = text.splitlines(keepends=True)
        result: list[str] = []
        blank_count = 0
        for line in lines:
            if line.strip() == "":
                blank_count += 1
                if blank_count <= self.max_consecutive:
                    result.append(line)
            else:
                blank_count = 0
                result.append(line)
        return "".join(result)


class TailSection(FilterStep):
    """Keep the last N sections, split by a marker pattern.

    Splits text at lines matching ``marker``, keeps the final ``n`` sections.
    Useful for conversation turns, log blocks, test runs -- anything with
    repeating structure.
    """

    type: Literal["tail_section"] = "tail_section"
    marker: Pattern
    n: int = 1
    include_marker: bool = True

    def process(self, text: str) -> str:
        if not text:
            return ""
        lines = text.splitlines(keepends=True)
        sections: list[list[str]] = [[]]
        for line in lines:
            stripped = line.rstrip("\n\r")
            if match_line(self.marker, stripped):
                sections.append([line] if self.include_marker else [])
            else:
                sections[-1].append(line)
        if sections and not sections[0]:
            sections = sections[1:]
        if not sections:
            return ""
        kept = sections[-self.n :] if self.n else []
        return "".join(line for section in kept for line in section)


# -- filter types & composition --

_ALL_FILTERS = (
    AnsiStrip,
    ControlStrip,
    LineFilter,
    KeepBefore,
    KeepAfter,
    KeepBetween,
    RegexReplace,
    Trim,
    Deduplicate,
    Head,
    Tail,
    VtRender,
    CollapseBlank,
    TailSection,
)

FilterStepUnion = Annotated[
    AnsiStrip
    | ControlStrip
    | LineFilter
    | KeepBefore
    | KeepAfter
    | KeepBetween
    | RegexReplace
    | Trim
    | Deduplicate
    | Head
    | Tail
    | VtRender
    | CollapseBlank
    | TailSection,
    Field(discriminator="type"),
]

# a resolved filter is any (str) -> str callable
FilterCallable = Callable[[str], str]

# a filter as a field holds it: a builtin or named filter, a step (data, which
# dumps and validates back), or any other callable
Filter = str | FilterStepUnion | FilterCallable


def compose_filters(*steps: FilterCallable) -> FilterCallable:
    """Chain multiple (str)->str callables into one."""
    if len(steps) == 1:
        return steps[0]

    def _chain(text: str) -> str:
        for step in steps:
            text = step(text)
        return text

    _chain._steps = steps  # type: ignore[attr-defined]
    return _chain


# -- builtins --

BUILTIN_FILTERS: dict[str, FilterCallable] = {
    "ansi": AnsiStrip(),
    "clean": compose_filters(AnsiStrip(), ControlStrip(), Trim()),
    "trim": Trim(),
    "tui": compose_filters(VtRender(), Deduplicate(), CollapseBlank(), Trim()),
}


def resolve_filter(
    f: str | FilterCallable | None,
    named: dict[str, FilterCallable] | None = None,
) -> FilterCallable | None:
    if f is None:
        return None
    if callable(f):
        return f
    if named and f in named:
        return named[f]
    if f in BUILTIN_FILTERS:
        return BUILTIN_FILTERS[f]
    raise ValueError(f"Unknown filter: {f}")


# types for Dracon tag resolution
FILTER_CONTEXT: dict[str, type] = {cls.__name__: cls for cls in (*_ALL_FILTERS, Regex, IRegex)}
