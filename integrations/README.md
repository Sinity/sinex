# Integrations

Sinex's session producer admits editor and terminal observations from the
`session.integrations` source. The general integration socket is
`$SINEX_SESSION_SOCKET` or `$XDG_RUNTIME_DIR/sinex/session.sock`. Editor events
and general Kitty observations are best effort. The source is guarded.

## Shell executions

Set `SINEX_EXECUTION_CAPTURE=1` in the session producer and interactive
shells to select `$XDG_RUNTIME_DIR/sinex/executions.sock` for this source.
`SINEX_EXECUTION_SOCKET` overrides that path in an isolated setup. The
execution queue beside this socket is separate from the general integration
queue. The installed reader must be configured for the same socket.

Load `shell/sinex.{zsh,bash,fish}` in the interactive shell. Preexec mints a
UUIDv7 and exposes it as `SINEX_EXECUTION`. When the prompt returns, the hook
sets `SINEX_LAST_EXECUTION` and clears the active ID. These are shell
variables for editor integration. Bash needs bash-preexec and Bash 5.1.
When capture is enabled, the hook sends start and end tokens to Kitty and
queues the finished report through `sinex-session report-command` in the
background. An explicitly attributed origin of `automation` or `assisted`
may be set in `SINEX_EXECUTION_ORIGIN` before preexec. Other executions retain
unknown origin. The Atuin row named by a report, if any, is independent
evidence used by fusion.

For execution capture alone, load the packaged
`kitty/sinex_execution_watcher.py` through Kitty's `watcher` option and
enable Kitty's prompt marks. The watcher pairs the shell tokens with Kitty's
own start and end callbacks. It queues the rendered span only if Kitty
retained the original output-start marker. A lost marker supplies a partial
observation without an unanchored body. A surviving, empty rendered span
is distinct from missing evidence. Rendered terminal output is different
from a byte recording of stdout and stderr.

Use `sinexctl --json execution UUID` for references, the accepted commit
position, and visible command and output states. `--as-of SEQ` reads the
specified historical position under current grants. `--include-contents`
includes authorized text for local use or an explicitly authorized egress
path. A caller without guarded read access cannot match the execution UUID
inside the guarded payload. An unobserved result is not evidence of an
empty output. The shell can present it as pending for its own last execution.

## General integrations

- `neovim/`: `require("sinex").setup()` reports buffer, write, directory,
  focus and exit events.
- `kitty/sinex_watcher.py`: reports focus, title, close and captured
  scrollback when deliberately enabled. The execution-only entry point
  loads none of those callbacks.

General Kitty observations with a cwd include the repository identity
observed at capture time. Failed probes leave that identity unknown.

Run the watcher and worktree checks with
`python3 -B integrations/kitty/test_watcher.py`.
