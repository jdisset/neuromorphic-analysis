"""The broodmon board: a live, headless-style mission-control view.

A foreground Rich program (run in any pane). Shows aggregate progress + a
selectable job list, and lets you jump into a job's output as a split in your
*current* tmux (`$TMUX`), or full-screen when you're not in tmux. Reads the
daemon directly as a client; the daemon needs no UI code.
"""

import asyncio
import base64
import os
import shutil
import subprocess
import sys
import termios
import time
import tty

from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from .client import BroodmonClient
from .status import DONE_STATUSES, JobStatus
from .display import format_duration, status_color, status_icon
from .processpty import TMUX_SOCKET
from .protocol import SOCKET_DIR

_KEYHINT = (
    "[#999999]↑↓[/] select  [#999999]↵[/] output  [#999999]a[/] attach  [#999999]y[/] copy  "
    "[#999999]x[/] kill  [#999999]r[/] restart  [#999999]p[/] pause/resume  "
    "[#999999]+/-[/] parallelism  [#999999]q[/] quit"
)


class Board:
    def __init__(
        self,
        name: str,
        *,
        socket_dir: str = SOCKET_DIR,
        title: str = "",
        autoexit: float | None = None,
    ):
        self.name = name
        self.socket_dir = socket_dir
        self.title = title or name
        self.autoexit = autoexit
        self.jobs: list = []
        self.sel = 0
        self.t0 = time.time()
        self.pool: tuple[float, float] = (0.0, 0.0)
        self.paused = False
        self.all_done = False
        self._done_at: float | None = None
        self._quit = False
        self._preview_cache: tuple[str, str, float] | None = None
        self._flash: tuple[str, float] | None = None

    def _client(self) -> BroodmonClient:
        return BroodmonClient(self.name, socket_dir=self.socket_dir)

    @property
    def _cli(self) -> str:
        """The broodmon invocation that reaches this board's daemon."""
        return f"broodmon --name {self.name} --socket-dir {self.socket_dir}"

    # -- data --

    async def _load(self, c: BroodmonClient) -> None:
        self.jobs = await c.list_jobs()
        res = await c.get_resources()
        self.pool = res.get("slots") or (next(iter(res.values())) if res else (0.0, 0.0))
        state = await c.get_queue_state()
        self.paused = state.get("is_paused", False)
        self.all_done = state.get("all_done", False)
        self.sel = max(0, min(self.sel, len(self.jobs) - 1))

    def _counts(self) -> dict[JobStatus, int]:
        out: dict[JobStatus, int] = {}
        for j in self.jobs:
            out[j.status] = out.get(j.status, 0) + 1
        return out

    # -- rendering --

    @staticmethod
    def _bar(done: int, total: int, width: int = 28) -> Text:
        frac = done / total if total else 0.0
        filled = int(frac * width)
        t = Text()
        t.append("█" * filled, style="#80EBBB")
        t.append("░" * (width - filled), style="#444444")
        t.append(f"  {int(frac * 100)}%", style="#999999")
        return t

    def _dur(self, j) -> str:
        return format_duration(j.elapsed) if j.started_at else ""

    def _header(self) -> Text:
        c = self._counts()
        total = len(self.jobs)
        done = sum(c.get(s, 0) for s in DONE_STATUSES)
        elapsed = int(time.time() - self.t0)
        h = Text()
        h.append(f"{self.title}  ", style="bold")
        h.append(f"{done}/{total} done", style="#cccccc")
        for label, st in (
            ("▶", JobStatus.RUNNING),
            ("✓", JobStatus.SUCCESS),
            ("✗", JobStatus.FAILED),
        ):
            n = c.get(st, 0) + (c.get(JobStatus.CANCELLED, 0) if st == JobStatus.FAILED else 0)
            h.append(f"   {label} {n}", style=status_color(st))
        pending = (
            c.get(JobStatus.PENDING, 0) + c.get(JobStatus.WAITING, 0) + c.get(JobStatus.QUEUED, 0)
        )
        if pending:
            h.append(f"   ⏳ {pending}", style="#bbbbbb")
        u, tot = self.pool
        h.append(f"   pool {self._n(u)}/{self._n(tot)}", style="#5DA1BB")
        h.append(f"   ⏱ {elapsed // 60}:{elapsed % 60:02d}", style="#999999")
        if self.paused:
            h.append("   PAUSED", style="bold #F3CD73")
        return h

    def _table(self) -> Table:
        t = Table.grid(padding=(0, 1))
        t.add_column(width=1)  # cursor
        t.add_column(width=2)  # icon
        t.add_column(justify="right", width=4)  # index
        t.add_column(ratio=1)  # label
        t.add_column(justify="right")  # duration / exit
        rows = max(4, (Console().size.height or 24) - 6)
        top = max(0, min(self.sel - rows // 2, max(0, len(self.jobs) - rows)))
        for i in range(top, min(top + rows, len(self.jobs))):
            j = self.jobs[i]
            sel = i == self.sel
            color = status_color(j.status)
            right = self._dur(j)
            if j.status == JobStatus.FAILED and j.exit_code not in (None, 0):
                right = f"{right}  exit={j.exit_code}".strip()
            label = Text(str(j), style="bold" if sel else "")
            t.add_row(
                Text("▸", style=color) if sel else "",
                Text(status_icon(j.status), style=color),
                Text(f"#{i}", style="#777777"),
                label,
                Text(right, style="#999999"),
                style="reverse" if sel else "",
            )
        return t

    @staticmethod
    def _capture(session: str | None) -> str:
        """Live rendered screen of a job's tmux session (running or kept-finished)."""
        if not session:
            return ""
        r = subprocess.run(
            ["tmux", "-L", TMUX_SOCKET, "capture-pane", "-p", "-e", "-t", session],
            capture_output=True,
            text=True,
        )
        return r.stdout if r.returncode == 0 else ""

    def _preview(self) -> Panel:
        if not self.jobs:
            return Panel(Text(""), title="preview", border_style="#444444")
        j = self.jobs[self.sel]
        now = time.time()
        if not (
            self._preview_cache
            and self._preview_cache[0] == j.uuid
            and now - self._preview_cache[2] < 0.8
        ):
            self._preview_cache = (j.uuid, self._capture(j.session), now)
        raw = self._preview_cache[1].rstrip("\n")
        body = (
            Text.from_ansi(raw) if raw else Text("no live session — ↵ for output", style="#777777")
        )
        color = status_color(j.status)
        return Panel(
            body,
            title=f"[{color}]{status_icon(j.status)}[/] {str(j)[:60]}",
            title_align="left",
            border_style=color,
        )

    def _render(self) -> Group:
        c = self._counts()
        done = sum(c.get(s, 0) for s in DONE_STATUSES)
        body = Table.grid(expand=True)
        body.add_column(ratio=2)
        body.add_column(ratio=3)
        body.add_row(self._table(), self._preview())
        footer = _KEYHINT
        if self._flash and time.time() - self._flash[1] < 2.0:
            footer += f"   {self._flash[0]}"
        return Group(
            self._header(),
            self._bar(done, len(self.jobs)),
            Text(""),
            body,
            Text(""),
            Text.from_markup(footer),
        )

    @staticmethod
    def _n(v: float) -> int | float:
        return int(v) if v == int(v) else v

    # -- actions --

    def _spawn(self, live: Live | None, argv: list[str]) -> None:
        """Run argv as a tmux split of the user's session, or full-screen when
        not in tmux (pausing the board's Live)."""
        if os.environ.get("TMUX"):
            subprocess.run(["tmux", "split-window", "-h", "--", *argv])
        elif live is not None:
            live.stop()
            subprocess.run(argv)
            live.start(refresh=True)

    def _open(self, live: Live | None) -> None:
        """Full output in a pager -- no nested tmux, q to close."""
        if not self.jobs:
            return
        j = self.jobs[self.sel]
        follow = "-f " if j.status == JobStatus.RUNNING else ""
        pos = "+F" if j.status == JobStatus.RUNNING else "+G"
        pager = f"{self._cli} output {follow}{j.uuid} 2>&1 | less -R {pos}"
        self._spawn(live, ["sh", "-c", pager])

    def _attach(self, live: Live | None) -> None:
        """Interactive nested attach -- opt-in, for when you need to type in."""
        if not self.jobs:
            return
        j = self.jobs[self.sel]
        ro = [] if j.status == JobStatus.RUNNING else ["-r"]
        self._spawn(live, [*self._cli.split(), "attach", *ro, j.uuid])

    def _copy_handle(self) -> None:
        """Copy a ready-to-run attach command to the system clipboard, so you can
        open the job anywhere -- closing that pane never kills it."""
        if not self.jobs:
            return
        j = self.jobs[self.sel]
        _clipboard(f"{self._cli} attach {j.uuid}")
        self._flash = ("[#80EBBB]✓ copied attach command[/]", time.time())

    async def _handle(self, key: str, c: BroodmonClient, live: Live) -> None:
        n = len(self.jobs)
        if key in ("j", "\x1b[B"):
            self.sel = min(self.sel + 1, max(0, n - 1))
        elif key in ("k", "\x1b[A"):
            self.sel = max(self.sel - 1, 0)
        elif key == "g":
            self.sel = 0
        elif key == "G":
            self.sel = max(0, n - 1)
        elif key in ("\r", "\n", "l", "o"):
            self._open(live)
        elif key == "a":
            self._attach(live)
        elif key == "y":
            self._copy_handle()
        elif key == "q":
            self._quit = True
        elif self.jobs and key in ("x", "r", "p", "+", "-"):
            try:
                await self._act(key, self.jobs[self.sel], c)
            except RuntimeError as e:  # a daemon refusal is a message, not a crash
                self._flash = (f"[#EC7D76]✗ {e}[/]", time.time())
            await self._load(c)

    @staticmethod
    async def _act(key: str, j, c: BroodmonClient) -> None:
        if key == "x":
            await c.kill(j.uuid)
        elif key == "r":
            await c.clone_and_resubmit(j.uuid)
        elif key == "p" and j.status == JobStatus.PAUSED:
            await c.resume(j.uuid)
        elif key == "p" and j.status == JobStatus.RUNNING:
            await c.pause(j.uuid)
        elif key in ("+", "-"):
            state = await c.get_queue_state()
            await c.set_pool_size(max(1, state["n_parallel"] + (1 if key == "+" else -1)))

    # -- loop --

    async def run(self) -> None:
        async with self._client() as c:
            await self._load(c)
            loop = asyncio.get_running_loop()
            keys: asyncio.Queue[str] = asyncio.Queue()
            loop.add_reader(sys.stdin.fileno(), lambda: _read_keys(keys))
            watch = asyncio.create_task(self._watch())
            try:
                with Live(self._render(), screen=True, auto_refresh=False) as live:
                    while not self._quit:
                        live.update(self._render())
                        live.refresh()
                        if self._should_exit():
                            return
                        try:
                            key = await asyncio.wait_for(keys.get(), timeout=0.5)
                        except asyncio.TimeoutError:
                            continue
                        await self._handle(key, c, live)
            finally:
                loop.remove_reader(sys.stdin.fileno())
                watch.cancel()

    def _should_exit(self) -> bool:
        if self.autoexit is None or not self.all_done:
            self._done_at = None
            return False
        self._done_at = self._done_at or time.time()
        return time.time() - self._done_at >= self.autoexit

    async def _watch(self) -> None:
        try:
            async with self._client() as cw, self._client() as cr:
                async for _ in cw.subscribe():
                    await self._load(cr)
        except (ConnectionError, OSError):
            pass


def _clipboard(text: str) -> None:
    """Copy to the system clipboard. Prefers a native tool (reliable, local);
    falls back to OSC 52 (tmux-wrapped) for SSH/no-tool environments."""
    data = text.encode()
    for tool in (["pbcopy"], ["wl-copy"], ["xclip", "-selection", "clipboard"], ["xsel", "-ib"]):
        if shutil.which(tool[0]):
            try:
                subprocess.run(tool, input=data, check=False)
                return
            except OSError:
                continue
    seq = f"\x1b]52;c;{base64.b64encode(data).decode()}\x07"
    if os.environ.get("TMUX"):
        seq = f"\x1bPtmux;\x1b{seq}\x1b\\"
    sys.stdout.write(seq)
    sys.stdout.flush()


def _read_keys(q: "asyncio.Queue[str]") -> None:
    data = os.read(sys.stdin.fileno(), 64).decode(errors="replace")
    i = 0
    while i < len(data):
        if data[i : i + 2] == "\x1b[":
            q.put_nowait(data[i : i + 3])
            i += 3
        else:
            q.put_nowait(data[i])
            i += 1


def run_board(
    name: str, *, socket_dir: str = SOCKET_DIR, title: str = "", autoexit: float | None = None
) -> None:
    fd = sys.stdin.fileno()
    old = termios.tcgetattr(fd)
    try:
        tty.setcbreak(fd)
        board = Board(name, socket_dir=socket_dir, title=title, autoexit=autoexit)
        asyncio.run(board.run())
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old)
