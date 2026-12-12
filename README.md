# SingularityBits

Session-storage crates for **Singularity**, the Galdrix agent workspace.

Singularity persists agent sessions on disk. The storage contract is
backend-agnostic: the logical session format (append-only, contiguous sequence
numbers, immutable events, content-addressed attachments) is fixed, while the
physical format is a pluggable backend. This repository holds the Rust side of
that contract and the bridge that plugs it into a dsh (Cordis) runtime.

| Crate | Role |
|---|---|
| `session_storage/` | Core library: traits, types, error classes, storage-contract validation, `WorkspaceLayout`, the eight persistence invariants. No physical format, no external dependencies. |
| `session_storage_backend/` | Concrete backend: an append-only tar archive of zstd-compressed immutable JSONL segments, indexed by SQLite, with a content-addressed attachment archive. |
| `session_storage_dsh/` | dsh (Cordis) adapter: the `sessionPersistence` plugin in `js/` and the `ssb-bridge` wire process that owns the durable store. |
| `session_storage_dsh_migrate/` | One-shot importer: legacy dsh JSONL store → per-workspace store, rewriting attachment references and verifying contiguity before writing. |

Related repositories: [GaldrixRuntime](https://github.com/GaldrixProject/GaldrixRuntime)
(the sandboxed module runtime), [GaldrixVisual](https://github.com/GaldrixProject/GaldrixVisual)
(rendering), [Singularity](https://github.com/GaldrixProject/Singularity)
(the daemon/client processes that own sessions and providers).

## Store layout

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

## Building

Requires a recent stable Rust toolchain (edition 2024, Rust 2024 let chains,
native `async fn in trait`). The
workspace is empty on `trunk`; development happens on `fasttrack`:

```sh
git switch fasttrack

cargo build --workspace --all-targets
cargo test  --workspace
```

The bridge executable used by the dsh plugin:

```sh
cargo build --release -p session_storage_dsh --bin ssb-bridge
```

See each crate's `README.md` for its format details, wire protocol, and
verification steps.

## License

MIT. See [LICENSE](LICENSE) for the full text.

Copyright (c) 2025-2026 GaldrixProject contributors.
