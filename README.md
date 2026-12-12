# SingularityBits

> **Staging repository — not production code.**
> Everything here is experimental work-in-progress for the **Singularity**
> agentic app. It exists to prototype and evaluate features before they are
> reviewed and adopted elsewhere. Interfaces, on-disk formats, file layouts and
> command-line flags **will change without notice and without migration paths**.
> The code has **not** been security-audited, fuzz-tested, or hardened, and it
> can corrupt or lose data if you point it at a store you care about.
> **Proceed with caution**: do not use it with real or irreplaceable data, and
> treat every run as potentially destructive.

## What this repository is for

Singularity is being implemented as a **plugin** for an agentic application.
Features are first staged *here*, where they can be developed and **tested on
DeepSeek Harness (dsh)** as the host runtime, before being carried into the
main Singularity implementation.

This repository in particular stages the **session-persistence layer**: how an
agent session is written to disk, indexed, recovered after a crash, and carried
over from an older store format. It was built against a real dsh instance —
`session_storage_dsh` is a Cordis plugin plus a sidecar process that replaces
dsh's default JSONL session backend — so it is coupled to dsh's (still moving)
plugin API and session-format conventions.

| Crate | What it stages |
|---|---|
| `session_storage/` | The backend-agnostic contract: traits, types, error classes, storage-contract validation, `WorkspaceLayout`, and the eight persistence invariants. |
| `session_storage_backend/` | One concrete physical format: an append-only tar archive of zstd-compressed immutable JSONL segments, indexed by SQLite, plus a content-addressed attachment archive. |
| `session_storage_dsh/` | The dsh (Cordis) adapter that exercises the above: the `sessionPersistence` plugin (`js/`) and the `ssb-bridge` wire process that owns the durable store. |
| `session_storage_dsh_migrate/` | Import tooling: moves a legacy dsh JSONL store into the new layout, with a read-only `parity-check` that proves the import before the old store is deleted. |

Related public repositories: [GaldrixRuntime](https://github.com/GaldrixProject/GaldrixRuntime)
(the sandboxed module runtime), [GaldrixVisual](https://github.com/GaldrixProject/GaldrixVisual)
(rendering).

## Status and expectations

- **Experimental.** APIs and data formats are chosen for evaluation speed, not
  stability. There are no compatibility guarantees between commits.
- **Moving target.** The dsh plugin API, session event schema and store layout
  this code targets are themselves under development; a dsh upgrade can break
  it without an error saying so.
- **Incomplete.** Known gaps are documented in each crate's `README.md`
  (for example: no cross-process write leases, no generic file attachments,
  image requests passed through without re-encoding).
- **Destructive tooling.** `dsh-migrate` writes into a workspace store and
  `parity-check` reads a legacy store; run them only against copies until you
  understand exactly what they touch.

## Store layout (current experiment)

Each workspace owns its store; nothing is global except the workspace registry
and one shared attachment archive:

```text
<workspace>/.singularity/store/v1/
    session/<session-id>/history.tar      # append-only segments YYYYMMDD-NNNN.jsonl.zst
    session/<session-id>/index.sqlite3    # per-session index + meta
    attachment/{data.tar,index.sqlite3}   # or one shared archive under $DSH_HOME

$DSH_HOME/storages/ssb-workspaces.json    # workspace -> store root registry
$DSH_HOME/storages/ssb-attachments/       # shared, deduplicated attachment archive
```

This layout is an experiment, not a published format.

## Building and testing

Built and tested with a recent stable Rust toolchain. The workspace is empty on
`trunk`; development happens on `fasttrack`:

```sh
git switch fasttrack

cargo build --workspace --all-targets
cargo test  --workspace
```

The bridge executable used by the dsh plugin:

```sh
cargo build --release -p session_storage_dsh --bin ssb-bridge
```

`session_storage_dsh/js/` carries no `node_modules`; its peer dependencies are
resolved by the dsh installation that hosts the plugin. See each crate's
`README.md` for format details, the wire protocol, and verification steps.

## License

MIT. See [LICENSE](LICENSE) for the full text.

Copyright (c) 2025-2026 GaldrixProject contributors.

The MIT license is a permission to use the code, **not** a warranty: it is
provided "as is", without warranty of any kind, and the authors are not liable
for any damage arising from its use.
