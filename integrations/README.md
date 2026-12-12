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
background. The NixOS module installs these hooks only when
`session.integrations` is enabled. An explicitly attributed origin of `automation` or `assisted`
may be set in `SINEX_EXECUTION_ORIGIN` before preexec. Other executions retain
unknown origin. The report keeps the Atuin row ID and its session when
available. Fusion uses the row ID as independent evidence.

For execution capture alone, load the packaged
`kitty/sinex_execution_watcher.py` through Kitty's `watcher` option and
enable Kitty's prompt marks. The watcher pairs the shell tokens with Kitty's
own start and end callbacks. The shell records the original Kitty process
and window when it sends the start token. Lookup matches that identity and
the execution token. The watcher queues rendered output only when Kitty can
establish its original screen span. Marker loss, resize, alternate-screen
transitions and dependence on pager history can prevent capture of the span.
The watcher omits output text in these cases. Rendered terminal output can
differ from the bytes written to stdout and stderr.

Use `sinexctl --json execution UUID` for references, the accepted commit
position, and visible command and output states. `--as-of SEQ` reads the
specified historical position under current grants. `--include-contents`
includes authorized text for local use or an explicitly authorized egress
path. A caller without guarded read access cannot match the execution UUID
inside the guarded payload. `empty` means a verified empty span. An
`unavailable` result can record that the shell had no output adapter or that
Kitty could not observe the span. `unobserved` means no matching evidence is
visible at that cut. Older shell reports without a terminal binding still
supply command context and leave output unobserved.

### Dedicated shell credential

Pass `--nats ADDRESS --subject-root ROOT --password-file FILE` to
`sinexctl --json execution UUID` to use the dedicated `sinnix-shell`
credential through the authenticated event-read subject. The daemon
requires both guarded execution kinds and reads only exact matching
observations from `session.integrations`. It rechecks these grants on
every request, including reads at a historical cut. Use `--include-contents`
only for authorized disclosure. The default result includes the accepted
cut, evidence references and states.

### Confirmed updates

`sinexctl execution-feed --nats ADDRESS --subject-root ROOT --password-file FILE`
uses the dedicated `sinnix-shell` identity. The daemon grants it guarded
`command.reported` and `terminal.reported` kinds only, an indexed catalog
for those kinds, and no write access. The credential is read from the file
and stays out of command-line arguments.

Without `--cursor FILE`, the command returns a snapshot page. Apply its
snapshot only on a complete snapshot and pass each page's `next` to read
the continuation. After the snapshot, a complete reply contains references
and lifecycle changes through its broker-confirmed commit and a `next`
cursor. Store that cursor with the applied result. `idle` leaves the cursor
unchanged. `gap` and `snapshot_required` require a new snapshot. The feed
discloses only references and lifecycle state. Use the exact execution lookup to read the corresponding evidence.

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
Use Kitty's Python for native span checks and the four-PTY zsh and Atuin test.
The PTY test uses temporary history databases and intercepts both queue handoffs.

```sh
kitty +runpy 'import runpy; runpy.run_path("integrations/kitty/test_watcher.py", run_name="__main__")'
kitty +runpy 'import runpy; runpy.run_path("integrations/kitty/test_zsh_capture.py", run_name="__main__")'
```
