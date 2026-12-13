"""Exercise real zsh, Kitty's terminal parser, and temporary Atuin databases.

Run with Kitty's Python and zsh and atuin on PATH:
  kitty +runpy 'import runpy, sys; runpy.run_path(sys.argv[1], run_name="__main__")' integrations/kitty/test_zsh_capture.py

The fixture intercepts both producers where they write to the durable queue.
"""

import base64
from contextlib import ExitStack, closing
import os
from pathlib import Path
import pty
import select
import shlex
import signal
import sqlite3
import tempfile
import time

from kitty.constants import shell_integration_dir
from kitty.fast_data_types import Screen
import runpy

integration = Path(__file__).resolve().parent
watcher = runpy.run_path(str(integration / "sinex_execution_watcher.py"))
reported = []
watcher["on_set_user_var"].__globals__["_queue_output"] = reported.append
command = """export KITTY_WINDOW_ID=999 KITTY_PID=999; printf '%s\\n' "$SYNTHETIC_OUTPUT"; (exit 7)"""


class Terminal:
    cwd_of_child = None

    def __init__(self, window_id):
        self.id = window_id
        self.screen = Screen(self, 24, 80, 100)
        self.execution_marks = 0

    def on_activity_since_last_focus(self, *_):
        pass

    def cmd_output_marking(self, start, cmdline=""):
        watcher["on_cmd_startstop"](None, self, {"is_start": start, "cmdline": cmdline})

    def desktop_notify(self, code, data):
        text = bytes(data).decode()
        if code == 1337 and text.startswith("SetUserVar="):
            key, value = text.removeprefix("SetUserVar=").split("=", 1)
            if key in ("sinex_execution", "sinex_execution_end"):
                self.execution_marks += 1
            watcher["on_set_user_var"](None, self, {"key": key, "value": base64.b64decode(value).decode()})


def until_prompt(fd, terminal):
    received = bytearray()
    deadline = time.monotonic() + 5
    while b"synthetic> " not in received:
        if not select.select([fd], [], [], max(0, deadline - time.monotonic()))[0]:
            raise AssertionError(f"zsh prompt did not arrive: {received!r}")
        part = os.read(fd, 8192)
        received.extend(part)
        terminal.screen.restore_scrollback(part)


def stop(pid, fd):
    os.close(fd)
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)


def launch(stack, home, window_id, mode):
    home.mkdir()
    config = home / ".config" / "atuin"
    config.mkdir(parents=True)
    (config / "config.toml").write_text(
        f'db_path = "{home / "history.db"}"\nauto_sync = false\nupdate_check = false\n'
    )
    sink = home / "report"
    sink.write_text(
        "#!/bin/sh\n"
        "printf '%s\\n' \"$@\" > \"$HOME/report.partial\"\n"
        "mv \"$HOME/report.partial\" \"$HOME/report.args\"\n"
    )
    sink.chmod(0o700)
    kitty = Path(shell_integration_dir) / "zsh/kitty-integration"
    (home / ".zshrc").write_text(
        f"export PATH={shlex.quote(os.environ['PATH'])}\n"
        "PS1='synthetic> '\n"
        f"autoload -Uz -- {shlex.quote(str(kitty))}\nkitty-integration\n"
        f"source {shlex.quote(str(integration.parent / 'shell' / 'sinex.zsh'))}\n"
        'eval "$(atuin init zsh --disable-up-arrow)"\n'
        '_fixture_prompt() { printf \'%s\\n\' "$SINEX_LAST_EXECUTION" "$SINEX_EXECUTION" > "$HOME/tokens"; }\n'
        'precmd_functions+=(_fixture_prompt)\n'
    )
    env = dict(
        PATH=os.environ["PATH"], HOME=str(home), ZDOTDIR=str(home), TERM="xterm",
        KITTY_SHELL_INTEGRATION=mode, SINEX_EXECUTION_CAPTURE="1", SINEX_SESSION_BIN=str(sink),
        ATUIN_CONFIG_DIR=str(config), SYNTHETIC_OUTPUT=f"output-{window_id}",
    )
    if window_id != 10:
        env.update(KITTY_WINDOW_ID=str(window_id), KITTY_PID=str(os.getpid()))
    terminal = Terminal(window_id)
    pid, fd = pty.fork()
    if not pid:
        os.chdir(home)
        os.execvpe("zsh", ["zsh", "-di"], env)
    stack.callback(stop, pid, fd)
    until_prompt(fd, terminal)
    return fd, terminal, home


def check(home, terminal):
    report = home / "report.args"
    history = home / "history.db"
    deadline = time.monotonic() + 5
    args, rows = [], []
    while time.monotonic() < deadline:
        if report.exists() and history.exists():
            args = report.read_text().splitlines()
            with closing(sqlite3.connect(f"{history.as_uri()}?mode=ro", uri=True)) as db:
                rows = db.execute("SELECT id, session, cwd, exit, duration FROM history WHERE command=?", (command,)).fetchall()
            if len(rows) == 1 and rows[0][-1] >= 0:
                break
        time.sleep(0.01)
    assert args and len(rows) == 1, f"window {terminal.id} has no paired report and Atuin row"
    assert args[0] == "report-command", args

    def arg(name):
        return args[args.index(name) + 1]

    atuin_id, session, cwd, status, duration = rows[0]
    assert (atuin_id, session, cwd, status) == (arg("--atuin-id"), arg("--atuin-session"), str(home), 7)
    assert duration >= 0
    assert arg("--cwd") == str(home) and arg("--exit") == "7" and args[-1] == command
    token = arg("--execution")
    assert (home / "tokens").read_text() == f"{token}\n\n"
    matches = [row for row in reported if row["event"] == "cmd_end" and row.get("execution") == token]
    if terminal.id == 10:
        assert "--kitty-output-window" not in args and "--kitty-pid" not in args and not matches
        return "no adapter"
    event, = matches
    assert event["window_id"] == terminal.id
    assert arg("--kitty-output-window") == str(terminal.id) and arg("--kitty-pid") == str(os.getpid())
    assert event["terminal_identity"]["process_id"] == os.getpid()
    if terminal.id == 9:
        assert event["output_coverage"] == "unavailable" and "output" not in event
    else:
        assert event["output_coverage"] == "complete" and event["output"] == f"output-{terminal.id}\r\n", event
    return event["output_coverage"]


def check_opt_out(fd, terminal, home):
    report = (home / "report.args").read_bytes()
    os.write(fd, b"unset SINEX_EXECUTION_CAPTURE\n")
    until_prompt(fd, terminal)
    marks = terminal.execution_marks
    prior_token = (home / "tokens").read_text()
    os.write(fd, b": synthetic-opt-out\n")
    until_prompt(fd, terminal)
    assert terminal.execution_marks == marks
    assert (home / "report.args").read_bytes() == report
    assert (home / "tokens").read_text() != prior_token


if __name__ == "__main__":
    # Kitty's standalone Python has no child monitor for its wake signal.
    signal.signal(signal.SIGUSR1, signal.SIG_IGN)
    mode = "no-title no-cursor no-complete no-sudo no-cwd"
    with tempfile.TemporaryDirectory(prefix="sinex-zsh-capture-") as tmp, ExitStack() as stack:
        shells = [
            launch(stack, Path(tmp) / str(n), n, mode + (" no-prompt-mark" if n == 9 else ""))
            for n in (7, 8, 9, 10)
        ]
        for fd, *_ in shells:
            os.write(fd, command.encode() + b"\n")
        for fd, terminal, home in reversed(shells):
            until_prompt(fd, terminal)
            print(f"window {terminal.id}: {check(home, terminal)}, Atuin row and session matched, exit 7")
        check_opt_out(*shells[0])
        print("opt-out: no report or Kitty marks, last execution token advances")
