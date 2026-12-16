"""Single source of truth for job-status presentation: glyphs, colors, durations.

Shared by the headless CLI printer, the tmux status bar / reconciler, and the
popup picker. No UI-library dependency -- just strings and hex colors.
"""

from .status import JobStatus

STATUS_ICONS: dict[JobStatus, str] = {
    JobStatus.PENDING: "-",
    JobStatus.WAITING: "⏳",
    JobStatus.QUEUED: "⏳",
    JobStatus.BLOCKED: "⛔",
    JobStatus.RUNNING: "▶",
    JobStatus.PAUSED: "⏸",
    JobStatus.SUCCESS: "✓",
    JobStatus.FAILED: "\U00010102",
    JobStatus.CANCELLED: "\U00010102",
}

STATUS_COLORS: dict[JobStatus, str] = {
    JobStatus.PENDING: "#BBBBBB",
    JobStatus.WAITING: "#BBBBBB",
    JobStatus.QUEUED: "#BBBBBB",
    JobStatus.BLOCKED: "#EC7D76",
    JobStatus.RUNNING: "#B47ADB",
    JobStatus.PAUSED: "#F3CD73",
    JobStatus.SUCCESS: "#80EBBB",
    JobStatus.FAILED: "#EC7D76",
    JobStatus.CANCELLED: "#EC7D76",
}


def status_icon(status: JobStatus) -> str:
    return STATUS_ICONS.get(status, "-")


def status_color(status: JobStatus) -> str:
    return STATUS_COLORS.get(status, "#BBBBBB")


def format_duration(seconds: float) -> str:
    """'X.Ys' (<60s) or 'XmYYs' (>=60s)."""
    if seconds < 60:
        return f"{seconds:.1f}s"
    m, s = divmod(int(seconds), 60)
    return f"{m}m{s:02d}s"
