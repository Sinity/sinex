"""Sinex: report kitty events to `sinex-session`'s integration socket.

In kitty.conf:

    watcher /path/to/sinex_watcher.py

With Sinex's shell integration, a command's start and end carry the
execution token the shell made for it (`execution`), the same token the
shell's own report carries.

Each event is one JSON line on the socket ($SINEX_SESSION_SOCKET, or
$XDG_RUNTIME_DIR/sinex/session.sock). When nothing listens the event is
dropped: kitty never waits on Sinex. Command start and end need kitty's shell
integration; a command's end carries what it printed.

Every window's scrollback is sent too, only lines not sent before: the rows
that scrolled into its history every $SINEX_KITTY_SCROLLBACK_SECONDS (180 by
default), and the rest, the screen included, when the window closes or kitty
quits. A window showing its alternate screen (an editor, a pager) has no
history to send then. What was sent is remembered only while kitty runs.

Kitty keeps a bounded history. When more rows entered a window's history
since the last send than the history holds, the oldest of them scrolled out
unread: the scrollback event then carries their count as `rows_lost`, which
Sinex records as a gap.
"""

import json
import os
import re
import socket
import subprocess
import tempfile
import uuid
from dataclasses import dataclass

_HOST = socket.gethostname()
try:
    with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as boot:
        _BOOT_ID = boot.read().strip()
except OSError:
    _BOOT_ID = None
_ROW_END = re.compile(r"(\r\n|\r)")
_OUTPUT_START = re.compile(r"^(?:\x1b\[[0-9;]*m)*\x1b\]133;C\x1b\\")
_timer = None
# Window id -> kitty's count of rows added to that window's history when its
# scrollback was last sent.
_sent = {}
# Windows whose scrollback was sent in full as kitty quit.
_finished = set()
# Only a Kitty span with matching shell start and end tokens may disclose output.
@dataclass
class Execution:
    token: str
    phase: str = "waiting"
    anchor: tuple | None = None
    output: tuple[str, str | None] | None = None


_execution = {}


def _path():
    p = os.environ.get("SINEX_SESSION_SOCKET")
    if p:
        return p
    run = os.environ.get("XDG_RUNTIME_DIR")
    return os.path.join(run, "sinex", "session.sock") if run else None


def _write(line):
    path = _path()
    if not path:
        return
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(0.2)
            s.connect(path)
            s.sendall((json.dumps(line) + "\n").encode())
    except OSError:
        pass


def _git_identity(cwd):
    """Observe repository identity now; failed probes stay explicitly unknown."""
    if not cwd:
        return None

    def git(*args):
        try:
            result = subprocess.run(
                ["git", "--no-optional-locks", "-C", cwd, *args],
                capture_output=True, text=True, timeout=0.2, check=False,
            )
            return result.stdout.strip() if result.returncode == 0 else None
        except (OSError, subprocess.TimeoutExpired, UnicodeError):
            return None

    common = git("rev-parse", "--path-format=absolute", "--git-common-dir")
    roots = git("rev-list", "--max-parents=0", "HEAD")
    if not common or roots is None:
        return None
    return {"common_dir": common, "root_commits": sorted(roots.splitlines()),
            "head": git("rev-parse", "HEAD"),
            "branch": git("symbolic-ref", "--quiet", "--short", "HEAD")}


def _report(event, window, **fields):
    line = {"source": "kitty", "event": event, "window_id": window.id}
    try:
        line["cwd"] = window.cwd_of_child
    except Exception:
        pass
    line["terminal_identity"] = {
        "host": _HOST, "boot_id": _BOOT_ID, "adapter": "kitty", "process_id": os.getpid(),
        "parent_process_id": os.getppid(), "window_id": str(window.id),
    }
    line.update({k: v for k, v in fields.items() if v is not None})
    return line


def _send(event, window, **fields):
    line = _report(event, window, **fields)
    line["git_identity"] = _git_identity(line.get("cwd"))
    _write(line)


def _queue_output(line):
    # Hand the captured bytes to the existing owner. A capture process
    # restart does not require Kitty to reconstruct the screen later.
    try:
        with tempfile.TemporaryFile() as report:
            report.write(json.dumps(line).encode())
            report.seek(0)
            proc = subprocess.Popen(
                [os.environ.get("SINEX_SESSION_BIN", "sinex-session"), "report-output"],
                stdin=report, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                env={**os.environ, "SINEX_EXECUTION_CAPTURE": "1"},
            )
        from kitty.fast_data_types import add_timer
        add_timer(lambda _: _reap(proc), 0.25, False)
    except OSError:
        pass


def _reap(proc):
    if proc.poll() is None:
        from kitty.fast_data_types import add_timer
        add_timer(lambda _: _reap(proc), 0.25, False)


def _rows(text):
    """Split `as_text(add_wrap_markers=True)` into rows, each with its end:
    `\\r\\n` ends a line, a lone `\\r` a row the line wraps from."""
    parts = _ROW_END.split(text)
    rows = [parts[i] + parts[i + 1] for i in range(0, len(parts) - 1, 2)]
    if parts[-1]:
        rows.append(parts[-1])
    return rows


def _scrollback(window, final):
    """Send the rows of `window` not sent before: new history rows, and the
    screen too when `final`."""
    if window.id in _finished:
        return
    if final:
        _finished.add(window.id)
    screen = window.screen
    if screen.is_using_alternate_linebuf():
        return
    added = screen.history_line_added_count
    last = _sent.get(window.id, 0)
    if added < last:
        last = added
    text = window.as_text(as_ansi=True, add_history=True, add_wrap_markers=True)
    rows = _rows(text)
    history = min(screen.historybuf.count, len(rows))
    start = history - min(added - last, history)
    end = len(rows) if final else history
    # Rows that entered the history since the last send and left it again
    # before this one.
    lost = max(0, added - last - history)
    _sent[window.id] = added
    if end <= start and not lost:
        return
    _send(
        "scrollback",
        window,
        host=_HOST,
        kitty_pid=os.getpid(),
        title=window.title,
        lines=len(rows),
        from_line=start,
        text="".join(rows[start:end]),
        rows_lost=lost or None,
    )


def _every_window(boss, final):
    for window in list(boss.all_windows):
        try:
            _scrollback(window, final)
        except Exception:
            pass


def on_load(boss, data):
    global _timer
    if _timer is not None:
        return
    from kitty.fast_data_types import add_timer

    try:
        seconds = float(os.environ.get("SINEX_KITTY_SCROLLBACK_SECONDS", "180"))
    except ValueError:
        seconds = 180.0
    _timer = add_timer(lambda timer_id: _every_window(boss, False), seconds, True)


def on_quit(boss, window, data):
    if data.get("confirmed"):
        _every_window(boss, True)


def on_focus_change(boss, window, data):
    if data.get("focused"):
        _send("focus", window, title=window.title)


def on_title_change(boss, window, data):
    _send("title", window, title=data.get("title"))


def on_close(boss, window, data):
    try:
        _scrollback(window, True)
    except Exception:
        pass
    _sent.pop(window.id, None)
    _finished.discard(window.id)
    _execution.pop(window.id, None)
    _send("close", window)


def _token(value):
    try:
        token = uuid.UUID(value)
    except (ValueError, TypeError, AttributeError):
        return None
    return str(token) if token.version == 7 else None


def forget_execution(boss, window, data):
    _execution.pop(window.id, None)


def on_resize(boss, window, data):
    command = _execution.get(window.id)
    if command is not None:
        command.anchor = None


def on_set_user_var(boss, window, data):
    key = data.get("key")
    if key not in ("sinex_execution", "sinex_execution_end"):
        return
    token = _token(data.get("value"))
    if key == "sinex_execution":
        _execution.pop(window.id, None)
        if token:
            _execution[window.id] = Execution(token)
        return
    command = _execution.get(window.id)
    if command is None or command.token != token:
        return
    if command.phase == "waiting":
        _execution.pop(window.id)
        _queue_output(_report("cmd_end", window, execution=token, output_coverage="unavailable"))
    elif command.phase == "running":
        # Freeze the span before subsequent prompt hooks can print into it.
        command.output = _output(window.screen, command.anchor)
        command.phase = "ended"


def _anchor(screen):
    # Stock Kitty exposes the retained history count, which is only an
    # absolute row offset until the buffer fills. A patched Kitty exposes
    # the total pushed even after eviction.
    total = getattr(screen, "history_line_added_count", None)
    if total is None:
        total = screen.historybuf.count
        if total >= screen.historybuf.ynum:
            return None
    return total + screen.cursor.y, screen.lines, screen.columns, screen.alternate_screen_entered_at


def _output(screen, start):
    if screen.is_using_alternate_linebuf():
        return "unavailable", None
    try:
        end = _anchor(screen)
        if start is None or end is None or start[1:] != end[1:]:
            return "partial", None
        from kitty.window import CommandOutput

        chunks = []
        # Read the native span directly. Window.cmd_output can prepend pager
        # history and removes the marker needed to prove the boundary.
        needs_pager = screen.cmd_output(CommandOutput.last_run, chunks.append, True, True)
        text = "".join(chunks)
        mark = _OUTPUT_START.match(text)
        if needs_pager or not mark:
            return "partial", None
        body = text[mark.end():]
        rows = _rows(body)
        if "\x1b]133;" in body or len(rows) != end[0] - start[0] + 1:
            return "partial", None
        # A left-edge cursor leaves the final row outside the output span.
        # That row can already contain transient prompt rendering.
        return "complete", "".join(rows[:-1]) if screen.cursor.x == 0 else body
    except Exception:
        return "unavailable", None


def on_cmd_startstop(boss, window, data):
    command = _execution.pop(window.id, None)
    if command is None:
        return
    if data.get("is_start"):
        if command.phase == "waiting":
            command.phase = "running"
            screen = window.screen
            try:
                if not screen.is_using_alternate_linebuf() and screen.cursor.x == 0 and not str(screen.line(screen.cursor.y)):
                    command.anchor = _anchor(screen)
            except AttributeError:
                pass
            _execution[window.id] = command
        return
    if command.output is None:
        return

    coverage, output = command.output
    _queue_output(_report(
        "cmd_end", window, execution=command.token, output=output, output_coverage=coverage,
    ))
