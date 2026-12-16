"""Channel -- named append-only message log for N-way process communication."""

from __future__ import annotations

from .model import Model


class Channel(Model):
    name: str
    retention: int = 0  # 0 = unlimited


CHANNEL_CONTEXT: dict[str, type] = {"Channel": Channel}
