"""Virtual terminal helpers: tmux capture-pane."""

from __future__ import annotations


def tmux_capture_pane(session: str, ansi: bool = True, history: bool = True) -> bytes:
    """Capture the current pane content from a tmux session.

    With ansi=True, includes escape sequences (colors, attributes).
    With history=True (default), -S - captures from start of scrollback history.
    With history=False, only the current visible screen is captured — use this
    for activity-filter checks where historical content would give false positives.
    """
    from .processpty import TmuxCommandError, _tmux

    cmd_parts = ["capture-pane", "-t", session, "-p"]
    if history:
        cmd_parts += ["-S", "-"]
    if ansi:
        cmd_parts.append("-e")
    try:
        result = _tmux(*cmd_parts)
    except TmuxCommandError:
        return b""
    return result.encode("utf-8")


def tmux_capture_pane_plain(session: str, history: bool = True) -> str:
    """Capture pane content as plain text (no ANSI escapes).

    Pass history=False to capture only the current visible screen, without
    scrollback. This is the right choice for activity-filter checks in
    wait_for_quiet, where historical content can cause false positives.
    """
    return tmux_capture_pane(session, ansi=False, history=history).decode("utf-8", errors="replace")
