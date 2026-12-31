# Sinex

Sinex keeps a searchable record of activity on your computers. You can find a failed command, see which directory it ran in and follow the result back to the record that reported it. People and agents query the same archive under their own access grants.

A source can be a shell integration, a terminal recording, a browser or an imported export. Sinex keeps the material it received and records how each event was read from it. When a file policy records only a listing, the evidence ends at that listing. A derived result, such as a period of activity, cites the events used to compute it.

## First questions

If you have access to a running daemon, start with the installed client.

```sh
sinexctl status
sinexctl help query
```

**What ran in this project in the past seven days?** Replace `/src/tide` with a directory prefix. The following query shows up to ten recent commands.

```sh
sinexctl 'commands where cwd ^ /src/tide AND when in last 7d | sort by when desc | limit 10'
```

**Which commands reported a failure?** Select execution events with a recorded positive exit code. A missing exit code tells you nothing about whether a command succeeded.

```sh
sinexctl 'events where event_type = command.executed AND payload.exit_code > 0 | fields id | limit 5'
```

Use a returned event ID in place of `EVENT_ID` to open the record and inspect its sources.

```sh
sinexctl sinex:ev/EVENT_ID read
sinexctl sinex:ev/EVENT_ID read --view trace
```

Add `--explain` to a query to inspect its interpretation without running it. If an answer is empty, check [source coverage](docs/sources.md) and [access grants](docs/privacy.md). A timeout leaves the question unanswered.

## Run it locally

Review the [source catalog](nix/catalog.json) and [privacy rules](docs/privacy.md) before enabling capture. Some sources start collecting as soon as the daemon finds their files. Shell commands and terminal output can contain sensitive text.

The [NixOS module](docs/operations.md#deployment) sets up the daemon, PostgreSQL with TimescaleDB, database roles and the NATS broker. The Home Manager module configures capture in the user's session. See [configuration](docs/operations.md#configuration) for storage paths, authentication and exclusions.

To build from a checkout with Nix flakes enabled, run

```sh
nix build
./result/bin/sinexctl --help
```

Building the package leaves deployment and database setup to you. For source changes, use the [development guide](docs/development.md) and [test database](docs/testing.md).

## Read next

| Task | Guide |
| --- | --- |
| Understand what was captured and when | [Materials](docs/materials.md) and [events](docs/events.md) |
| Reconstruct a work session | [Query](docs/query.md) and [recall](docs/recall.md) |
| Connect an agent | [MCP tools](docs/interfaces.md#mcp) |
| Send records from another program | [Producer and consumer contracts](docs/producers.md) |
| Protect an archive | [Backup and restore](docs/operations.md#backup-and-restore) and [retention](docs/lifecycle.md) |

[Documentation](docs/README.md) · [Architecture](docs/architecture.md) · [Contributing instructions](AGENTS.md) · [MIT licence](LICENSE)
