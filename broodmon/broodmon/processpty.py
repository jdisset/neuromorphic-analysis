import contextlib
import errno
import os
import queue
import re
import shlex
import signal
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import BinaryIO

from .utils import ENV_NAME


DEFAULT_COLS = 80
DEFAULT_ROWS = 24
TMUX_SOCKET = os.environ.get("BROODMON_TMUX_SOCKET", "broodmon")
# the broodmon server sources the user's ~/.tmux.conf like any tmux server; we
# only override the prefix so a nested attach doesn't collide with their C-b
TMUX_PREFIX = "C-a"

_BLOCK_RE = re.compile(r"^%(begin|end|error) \d+ \d+ \d+$")
_READY = "__bmctl_ready"


def _alive(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


class TmuxCommandError(RuntimeError):
    """A tmux command returned an error via control mode."""


class _Response:
    """Thread-safe container for a single control-mode response."""

    __slots__ = ("lines", "is_error", "event")

    def __init__(self):
        self.lines: list[str] = []
        self.is_error: bool = False
        self.event = threading.Event()


class TmuxControlClient:
    """Persistent tmux control-mode client.

    Holds a single ``tmux -L <socket> -C`` subprocess.  All tmux commands
    go through its stdin; responses come back as ``%begin``/``%end`` delimited
    blocks on stdout.  This eliminates the fork+exec overhead of spawning
    the tmux binary for every operation.

    Commands are serialized (one in flight at a time) via ``_cmd_lock``.  The
    lock is released before waiting for the response so that ``close()`` can
    proceed without deadlocking.  A thread-safe ``queue.Queue`` transfers the
    completed ``_Response`` from the reader thread to the caller.
    """

    def __init__(self, socket_name: str = TMUX_SOCKET):
        self._socket = socket_name
        self._cmd_lock = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._response_q: queue.Queue[_Response]
        self._current: _Response | None = None  # only touched by reader thread
        self._reader_thread: threading.Thread | None = None
        self._start()

    def _start(self):
        # Ensure the control session exists (creates tmux server if needed).
        # Retry once after cleaning a stale socket ("server exited unexpectedly").
        for attempt in range(2):
            result = subprocess.run(
                [
                    "tmux",
                    "-L",
                    self._socket,
                    "new-session",
                    "-d",
                    "-s",
                    "__bmctl",
                    "-x",
                    "1",
                    "-y",
                    "1",
                    # a command of its own (argv form: tmux runs it without a shell), never the
                    # user's shell, which for a service account is `nologin` and ends the session
                    "--",
                    "sleep",
                    "2147483647",
                ],
                capture_output=True,
            )
            if result.returncode == 0 or b"duplicate" in result.stderr:
                break
            if attempt == 0 and b"server exited" in result.stderr:
                _remove_stale_socket(self._socket)
                continue
            break
        # Attach in control mode — persistent text-based protocol over pipes.
        proc = subprocess.Popen(
            ["tmux", "-L", self._socket, "-C", "attach-session", "-t", "__bmctl"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        self._proc = proc
        try:
            proc.wait(timeout=0.05)
            raise RuntimeError("tmux control client exited immediately")
        except subprocess.TimeoutExpired:
            pass  # still running — success

        self._response_q = queue.Queue(maxsize=1)
        self._reader_thread = threading.Thread(
            target=self._reader_loop, args=(self._response_q,), daemon=True
        )
        self._reader_thread.start()
        try:
            self._sync()
        except (OSError, TmuxCommandError):
            proc.kill()
            proc.wait()
            raise

    def _sync(self):
        """Send a no-op command and wait for the response."""
        assert self._proc and self._proc.stdin
        self._proc.stdin.write(f"display-message -p {_READY}\n".encode())
        self._proc.stdin.flush()
        try:
            response = self._response_q.get(timeout=5.0)
        except queue.Empty as err:
            raise TimeoutError("tmux control client startup timed out") from err
        if response.is_error:
            raise TmuxCommandError("\n".join(response.lines))

    def _reader_loop(self, responses: queue.Queue[_Response]):
        assert self._proc and self._proc.stdout
        stdout = self._proc.stdout  # capture ref before close() clears _proc
        current: _Response | None = None
        syncing = True

        while True:
            try:
                raw = stdout.readline()
            except (OSError, ValueError):
                break
            if not raw:
                break
            line = raw.decode("utf-8", errors="replace").rstrip("\n")

            m = _BLOCK_RE.match(line)
            if m:
                kind = m.group(1)
                if kind == "begin":
                    current = _Response()
                elif kind in ("end", "error") and current is not None:
                    if kind == "error":
                        current.is_error = True
                    # attach-session produces its own reply before the synchronization command
                    if syncing and not current.is_error and current.lines != [_READY]:
                        current = None
                        continue
                    syncing = False
                    try:
                        responses.put_nowait(current)
                    except queue.Full:
                        pass
                    current = None
            elif current is not None:
                current.lines.append(line)

        # Wake pending waiter on EOF
        try:
            r = _Response()
            r.is_error = True
            r.lines = ["control client EOF"]
            responses.put_nowait(r)
        except queue.Full:
            pass

    def send_command(self, command: str, timeout: float = 10.0) -> str:
        """Send a command and wait for the response.  Returns response text.

        The full send+receive cycle is serialized so concurrent callers
        cannot drain each other's responses.
        """
        with self._cmd_lock:
            if self._proc is None or self._proc.poll() is not None:
                self._start()

            # Drain any stale response from a previous timed-out command
            while not self._response_q.empty():
                try:
                    self._response_q.get_nowait()
                except queue.Empty:
                    break

            assert self._proc and self._proc.stdin
            self._proc.stdin.write(command.encode("utf-8") + b"\n")
            self._proc.stdin.flush()

            try:
                resp = self._response_q.get(timeout=timeout)
            except queue.Empty as err:
                raise TimeoutError(f"tmux command timed out: {command!r}") from err

        result = "\n".join(resp.lines)
        if resp.is_error:
            raise TmuxCommandError(result)
        return result

    @property
    def alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def close(self):
        if self._proc:
            try:
                if self._proc.stdin:
                    self._proc.stdin.write(b"kill-session -t __bmctl\n")
                    self._proc.stdin.flush()
            except (OSError, BrokenPipeError):
                pass
            try:
                self._proc.terminate()
                self._proc.wait(timeout=2)
            except (OSError, subprocess.TimeoutExpired):
                try:
                    self._proc.kill()
                except OSError:
                    pass
            self._proc = None
        if self._reader_thread and self._reader_thread.is_alive():
            self._reader_thread.join(timeout=2)


# -- Singleton management --

_clients: dict[str, TmuxControlClient] = {}
_clients_lock = threading.Lock()


def _remove_stale_socket(socket_name: str = TMUX_SOCKET):
    """Remove a stale tmux socket file (left after unclean server exit)."""
    import getpass

    candidates = [
        f"/tmp/tmux-{os.getuid()}/{socket_name}",
        f"/tmp/tmux-{getpass.getuser()}/{socket_name}",
    ]
    for path in candidates:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass


def _get_client(socket_name: str = TMUX_SOCKET) -> TmuxControlClient:
    created = False
    with _clients_lock:
        client = _clients.get(socket_name)
        if client is not None and not client.alive:
            client.close()
            client = None
        if client is None:
            client = TmuxControlClient(socket_name)
            _clients[socket_name] = client
            created = True
    if created:
        # server just bootstrapped (and sourced ~/.tmux.conf) -- set our prefix
        try:
            client.send_command(f"set-option -g prefix {TMUX_PREFIX}")
        except (TmuxCommandError, TimeoutError):
            pass
    return client


def _reset_client(socket_name: str = TMUX_SOCKET):
    with _clients_lock:
        client = _clients.pop(socket_name, None)
        if client is not None:
            client.close()


_PANE_OWNED = frozenset({"TMUX", "TMUX_PANE", "SHLVL", "_"})


def _env_script() -> str:
    """Shell exports reproducing this process's env inside a tmux pane."""
    return "".join(
        f"export {k}={shlex.quote(v)}\n"
        for k, v in os.environ.items()
        if k not in _PANE_OWNED and ENV_NAME.fullmatch(k)
    )


def _tmux(*args: str) -> str:
    """Execute a tmux command via control client.  Returns response text."""
    client = _get_client()
    return client.send_command(" ".join(shlex.quote(a) for a in args))


def _tmux_q(session: str, fmt: str) -> str:
    """Query a tmux session format variable via control client."""
    client = _get_client()
    return client.send_command(
        f"display-message -p -t {shlex.quote(session)} {shlex.quote(fmt)}"
    ).strip()


class Feed:
    """Bytes for a process's stdin, written by a thread of their own: a caller
    never blocks on a full pipe. `end()` closes it, the reader's end of input."""

    def __init__(self, open_stream: Callable[[], BinaryIO]):
        self._data: queue.Queue[bytes | None] = queue.Queue()
        threading.Thread(target=self._run, args=(open_stream,), daemon=True).start()

    def write(self, data: bytes):
        self._data.put(data)

    def end(self):
        self._data.put(None)

    def _run(self, open_stream: Callable[[], BinaryIO]):
        try:
            with open_stream() as stream:  # a fifo's open waits for its reader
                while (data := self._data.get()) is not None:
                    stream.write(data)
                    stream.flush()
        except OSError:  # the reader is gone: what it did not read is dropped
            pass


class Process:
    """Unified process wrapper.  pty=True (default) runs in a tmux session
    with full terminal emulation; pty=False uses a plain subprocess with
    pipes.  Dispatch closures are wired once at start() — no per-call
    branching after that.
    """

    def __init__(
        self,
        command: str,
        *,
        pty: bool = True,
        session_name: str | None = None,
        keep_session: bool = False,
        stdin: bytes | str | None = None,
        fed: bool = False,
    ):
        self.command = command
        self._pty = pty
        # bytes = stdin content, str = path to a file, `fed` = a fifo the daemon
        # writes as it goes (`feed`): all by redirect, never through the tty line
        # discipline (no echo, no MAX_CANON, binary safe)
        self._stdin = stdin
        self._fed = fed
        self.feed: Feed | None = None
        # when True, the finished pane is held open (sleep) so the session stays
        # attachable; reaped by kill_session(). Must be known at launch time.
        self.keep_session = keep_session
        self._session: str = session_name or f"bm-{os.urandom(6).hex()}"
        self._pid: int | None = None
        self._exit_code: int | None = None
        self._output_buffer: queue.Queue[bytes] = queue.Queue()
        self._reader_thread: threading.Thread | None = None
        self._terminated = threading.Event()
        self._started = False
        self._do_input = lambda _d: None
        self._do_terminate = lambda: None
        self._do_cleanup = lambda: None
        self._do_fetch_exit = lambda: None
        self._do_kill_session = lambda: None

    @property
    def session_name(self) -> str:
        return self._session

    def _tmp(self, suffix: str) -> str:
        return f"/tmp/{self._session}.{suffix}"

    def _shell_command(self) -> str:
        """The command with stdin redirected from a file when one was given, or
        from the fifo its feed writes."""
        src = self._stdin
        if self._fed:
            src = self._tmp("feed")
            self._mkfifo(src)
            self.feed = Feed(lambda: open(src, "wb"))
        elif src is None:
            return self.command
        elif isinstance(src, bytes):
            fd = os.open(self._tmp("stdin"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(src)
            src = self._tmp("stdin")
        return f"/bin/sh -c {shlex.quote(self.command)} < {shlex.quote(src)}"

    # -- shared reader (both modes feed an fd) --

    def _reader_loop(self, open_fd):
        fd = -1
        try:
            fd = open_fd()
            while True:
                try:
                    chunk = os.read(fd, 4096)
                except OSError as e:
                    if e.errno == errno.EINTR:
                        continue
                    break
                except Exception:
                    break
                if not chunk:
                    break
                self._output_buffer.put(chunk)
        except OSError:
            pass
        finally:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
        try:
            self._do_fetch_exit()
        except Exception:
            pass
        self._terminated.set()

    # -- tmux launch path --

    @staticmethod
    def _mkfifo(path: str):
        try:
            os.mkfifo(path)
        except FileExistsError:
            os.unlink(path)
            os.mkfifo(path)

    def _launch_tmux(self):
        fifo, sync_fifo, exit_file = self._tmp("pipe"), self._tmp("sync"), self._tmp("exit")
        session = self._session

        self._mkfifo(fifo)
        self._mkfifo(sync_fifo)

        # keep-alive: after the command, stop pipe-pane so the reader sees EOF
        # (termination is detected), then hold the pane open with sleep so the
        # session stays attachable until kill_session() reaps it.
        keep_suffix = (
            f"; tmux -L {shlex.quote(TMUX_SOCKET)} pipe-pane -t {shlex.quote(session)}"
            "; exec sleep 2147483647"
            if self.keep_session
            else ""
        )
        # the sync fifo also carries the daemon's env: panes otherwise inherit
        # the tmux server's (stale) env, unlike pipe-mode jobs
        wrapper = (
            f'eval "$(cat {shlex.quote(sync_fifo)})"; rm -f {shlex.quote(sync_fifo)}; '
            f"/bin/sh -c {shlex.quote(self._shell_command())}; echo $? > {shlex.quote(exit_file)}"
            f"{keep_suffix}"
        )
        new_session_cmd = [
            "tmux",
            "-L",
            TMUX_SOCKET,
            "new-session",
            "-d",
            "-s",
            session,
            "-x",
            str(DEFAULT_COLS),
            "-y",
            str(DEFAULT_ROWS),
            "--",
            "/bin/sh",
            "-c",
            wrapper,
        ]
        result = subprocess.run(new_session_cmd, capture_output=True)
        if result.returncode != 0 and b"server exited" in result.stderr:
            _remove_stale_socket()
            subprocess.run(new_session_cmd, capture_output=True, check=True)
        elif result.returncode != 0:
            raise subprocess.CalledProcessError(
                result.returncode, new_session_cmd, result.stdout, result.stderr
            )
        try:
            self._pid = int(_tmux_q(session, "#{pane_pid}"))
        except (ValueError, TmuxCommandError, TimeoutError):
            pass

        _tmux("pipe-pane", "-t", session, f"cat > {shlex.quote(fifo)}")

        def fetch_exit():
            if self._exit_code is not None:
                return
            for _ in range(10):
                try:
                    text = open(exit_file).read().strip()
                    if text:
                        self._exit_code = int(text)
                        return
                except (FileNotFoundError, ValueError):
                    pass
                time.sleep(0.05)
            self._exit_code = -1

        def send_input(data):
            try:
                _tmux("send-keys", "-t", session, "-H", *[f"{b:02x}" for b in data])
            except (TmuxCommandError, TimeoutError):
                pass

        def terminate():
            self._end_group(lambda: not _alive(self._pid))
            if not self._terminated.is_set():
                self._terminated.set()

        def cleanup():
            if not self.keep_session:
                self._try_tmux_kill(session)
            for p in (fifo, sync_fifo, exit_file, self._tmp("stdin"), self._tmp("feed")):
                Path(p).unlink(missing_ok=True)

        self._do_fetch_exit = fetch_exit
        self._do_input = send_input
        self._do_terminate = terminate
        self._do_cleanup = cleanup
        self._do_kill_session = lambda: self._try_tmux_kill(session)

        def sync():
            with open(sync_fifo, "w") as f:
                f.write(_env_script())

        return lambda: os.open(fifo, os.O_RDONLY), sync

    # -- pipe launch path --

    def _launch_pipe(self):
        proc = subprocess.Popen(
            ["/bin/sh", "-c", self._shell_command()],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self._pid = proc.pid
        assert proc.stdout is not None
        read_fd = os.dup(proc.stdout.fileno())
        proc.stdout.close()

        def fetch_exit():
            if self._exit_code is not None:
                return
            try:
                self._exit_code = proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._exit_code = -1

        stdin = Feed(lambda: proc.stdin)  # type: ignore[arg-type,return-value]

        def terminate():
            self._end_group(lambda: proc.poll() is not None)
            if not self._terminated.is_set():
                self._terminated.set()

        def cleanup():
            stdin.end()
            for p in (self._tmp("stdin"), self._tmp("feed")):
                Path(p).unlink(missing_ok=True)
            if proc.poll() is None:
                try:
                    proc.kill()
                    proc.wait(timeout=1)
                except (OSError, subprocess.TimeoutExpired):
                    pass

        self._do_fetch_exit = fetch_exit
        self._do_input = stdin.write
        self._do_terminate = terminate
        self._do_cleanup = cleanup

        return lambda: read_fd, lambda: None

    # -- helpers shared by closures --

    @staticmethod
    def _try_tmux_kill(session: str):
        try:
            _tmux("kill-session", "-t", session)
        except (TmuxCommandError, TimeoutError):
            pass

    # -- public interface (identical for both modes) --

    def start(self):
        if self._started:
            return
        self._started = True
        open_fd, post_hook = self._launch_tmux() if self._pty else self._launch_pipe()
        self._reader_thread = threading.Thread(
            target=self._reader_loop, args=(open_fd,), daemon=True
        )
        self._reader_thread.start()
        post_hook()

    def _end_group(self, exited, grace: float = 2.0):
        """SIGTERM the job's process group, give its shell `grace` seconds to exit, then SIGKILL what remains of the
        group: a child that ignores the polite signal must not act after its job has ended."""
        if self._pid is None:
            return
        self.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + grace
        while not exited() and time.monotonic() < deadline:
            time.sleep(0.02)
        try:
            os.killpg(self._pid, signal.SIGKILL)  # the shell leads its own group, which outlives it while children remain
        except (ProcessLookupError, PermissionError):
            pass

    def send_signal(self, sig: int):
        if self._pid is None:
            return
        try:
            os.killpg(os.getpgid(self._pid), sig)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(self._pid, sig)
            except (ProcessLookupError, PermissionError, OSError):
                pass

    def send_input(self, data: bytes):
        if not self._started or self._terminated.is_set():
            return
        self._do_input(data)

    def terminate(self):
        if not self._started:
            return
        self._do_terminate()

    def cleanup(self):
        if self.feed:  # over: a writer still waiting for the job to open its fifo is let go
            self.feed.end()
            with contextlib.suppress(OSError):
                os.close(os.open(self._tmp("feed"), os.O_RDONLY | os.O_NONBLOCK))
        self._do_cleanup()

    def kill_session(self):
        """Reap a kept-alive tmux session (no-op for pipe processes)."""
        self._do_kill_session()

    def session_alive(self) -> bool:
        """True if the job's tmux session still exists (running or kept-finished)."""
        if not self._pty or not self._started:
            return False
        try:
            _tmux("has-session", "-t", self._session)
            return True
        except (TmuxCommandError, TimeoutError):
            return False

    def get_terminal_size(self) -> tuple[int, int]:
        if not self._pty or not self._started or self._terminated.is_set():
            return DEFAULT_COLS, DEFAULT_ROWS
        try:
            w = _tmux_q(self._session, "#{pane_width}")
            h = _tmux_q(self._session, "#{pane_height}")
            return int(w), int(h)
        except (ValueError, TmuxCommandError, TimeoutError):
            return DEFAULT_COLS, DEFAULT_ROWS

    def resize_terminal(self, cols: int, rows: int):
        if not self._pty or not self._started or self._terminated.is_set():
            return
        try:
            _tmux("resize-window", "-t", self._session, "-x", str(cols), "-y", str(rows))
        except (TmuxCommandError, TimeoutError):
            pass

    def has_terminated(self) -> bool:
        return self._terminated.is_set()

    def is_running(self) -> bool:
        return self._started and not self._terminated.is_set()

    def read_output(self, timeout: float = 0.0) -> bytes:
        chunks: list[bytes] = []
        try:
            block = timeout > 0
            chunk = self._output_buffer.get(block=block, timeout=timeout if block else None)
            chunks.append(chunk)
        except queue.Empty:
            return b""
        while True:
            try:
                chunks.append(self._output_buffer.get_nowait())
            except queue.Empty:
                break
        return b"".join(chunks)

    def wait(self, timeout: float | None = None) -> int:
        if not self._started:
            raise RuntimeError("Process not started")
        if not self._terminated.wait(timeout=timeout):
            raise TimeoutError(f"Process did not terminate within {timeout} seconds")
        if self._exit_code is None:
            self._do_fetch_exit()
        return self._exit_code if self._exit_code is not None else -1

    @property
    def pid(self) -> int | None:
        return self._pid

    @property
    def exit_code(self) -> int | None:
        if self._exit_code is None and self._terminated.is_set():
            self._do_fetch_exit()
        return self._exit_code
