"""Restrict a process and its descendants to a view without the specified directories."""

import json
import sys
from pathlib import Path


def hide_directories(paths: tuple[Path, ...]) -> list[str]:
    """Command prefix for a private filesystem view. Other paths retain their usual permissions."""
    if not paths:
        return []
    dirs = sorted({str(p.resolve(strict=True)) for p in paths})
    if sys.platform == "darwin":
        rules = " ".join(f"(subpath {json.dumps(path)})" for path in dirs)
        return ["sandbox-exec", "-p", f"(version 1)(allow default)(deny file-read* file-write* {rules})"]
    if sys.platform.startswith("linux"):
        return ["bwrap", "--dev-bind", "/", "/", *[arg for path in dirs for arg in ("--tmpfs", path, "--remount-ro", path)], "--"]
    raise RuntimeError(f"directory isolation is unavailable on {sys.platform}")
