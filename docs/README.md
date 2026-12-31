# Sinex documentation

For commands you can run today, start with the [README](../README.md#first-questions), `sinexctl --help` and `sinexctl help query`. The MCP schemas describe the installed tools. The [generated catalog](../nix/catalog.json) lists source and derivation declarations.

These pages describe the intended design. In particular, examples using `sinex` describe the [target client](interfaces.md#cli). The packaged client is `sinexctl`. Check its help before using a design example in a script.

## Pages

### Investigate a record

| Question | Guide |
| --- | --- |
| What happened in this directory? | [Query](query.md) by working directory and time. [Recall](recall.md) assembles evidence around a selection. |
| Where did this result come from? | Follow the [event identity](events.md#identity) back to its [source material](materials.md) or the [derivation](derivations.md) that combined earlier events. |
| Why is a result missing? | Check [capture policy](sources.md), [source families](source-families.md), [access grants](privacy.md) and [lifecycle state](lifecycle.md). |
| How can another client read this? | See [interfaces](interfaces.md) for the CLI and MCP, [the reader](web.md) for browser access and [producer contracts](producers.md) for external programs. |

### Operate a deployment

[Operations](operations.md) covers the NixOS and Home Manager modules, configuration and backup. For a second machine, read [hosts](hosts.md) and [streams](streams.md) together. They explain where observations originate and what happens while a producer is offline. [Admission](admission.md) explains when a write becomes durable.

### Interpret derived results

[Activity and attention](higher-layer.md) explains which observations count as evidence. [Personal analysis](evidence.md) and the [media library](library.md) describe applications that consume Sinex records.

### Work on Sinex

Start with [architecture](architecture.md) and [vocabulary](vocabulary.md). See [development](development.md), [testing](testing.md) and [repository instructions](../AGENTS.md) for changes. Shared components live in [Common](https://github.com/Sinity/polylogue-sinex-common). Polylogue's [primary mode](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md) describes a proposed integration.

## Conventions

- **One fact, one page.** Each page states what it owns and links to the page
  that owns anything else.
- **Decisions.** A page states the decided behaviour in its own words and
  carries no session identifiers or project history, because these pages are
  public. Everything unlabelled is the design. A default the operator may
  still change is marked "(default; open operator question)".
- **Target only.** A page describes the design, not the state of the code;
  generated help describes the build, and the work between them is tracked
  outside the repository.
- **Generated artifacts** are changed through their declarations, not by
  hand.
