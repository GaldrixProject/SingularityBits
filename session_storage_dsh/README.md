# session_storage_dsh — Cordis bridge for the Rust session store

This crate is the **dsh (Cordis) side** of the Rust storage backend. It has two
parts that are deployed together:

| part | path | role |
|------|------|------|
| Cordis plugin | `js/lib/index.js` | implements the abstract `SessionPersistence` service (`ctx.sessionPersistence`) |
| Wire process  | `src/bin/ssb-bridge.rs` | owns the durable store and the open handles |

`src/lib.rs` keeps the adapter's documentation surface; the executable that
ships is `ssb-bridge`.

## Why a process boundary

The store's durability work is blocking `fsync` of a tarball plus a SQLite
commit. Running it in its own process keeps that off the Cordis event loop, so
a slow disk never stalls an agent turn, and the Rust crate builds without a
Node/N-API dependency chain. The cost is a JSON hop per operation.

## Wire protocol

Newline-delimited JSON, one request per line, one response per request, strictly
serialized by the Cordis side (the store keeps single-writer lease state, so
interleaved mutations would make ownership races look like transport bugs).

```
--> {"id":1,"method":"create","params":{...}}
<-- {"id":1,"result":{...}}
<-- {"id":1,"error":{"kind":"already-owned","sessionId":"s1"}}
```

| method | params | result |
|---|---|---|
| `create` | `root?, header, inheritedEventCount` | `{header, handleId, root}` |
| `open` | `root?, sessionId, access` | `{header, handleId}` |
| `read` | `sessionId, offset, length` | `{events}` |
| `next-seq` | `sessionId` | `{nextSeq}` |
| `append` | `sessionId, events` | `{}` |
| `flush` | `sessionId` | `{}` |
| `flush-all` | — | `{}` |
| `close` | `sessionId, access` | `{}` |
| `stat` | `root?, sessionId` | snapshot or `null` |
| `list` | `root?` | `[snapshot]` |
| `locate` | `sessionId` | `{root, store}` or `null` |
| `save-image` | `root?, dataBase64, mediaType, name?` | `{ref}` |
| `read-image` | `root?, attachmentId, ...` | `{ref, dataBase64}` |
| `register-ws` | `workspace` | `{workspace, store, added}` |
| `workspaces` | — | `[{workspace, store, addedAt}]` |

`root?` is optional: absent means "route by session id" (see below).

Errors carry a `kind` discriminant that maps 1:1 onto
`session_storage::errors::SessionError`; the JS side translates each into the
stable dsh error class (`SessionAlreadyOwnedError`, `SessionReadOnlyError`,
`SessionPersistenceCorruptionError`, ...).

## Per-workspace store roots

A session belongs to **one workspace**, and that workspace owns its store:

```text
<workspace cwd>/.singularity/store/v1/
    session/<session-id>/{history.tar,index.sqlite3}
```

The set of roots therefore cannot live inside any root. It lives in a
self-maintained registry outside every store:

```text
$DSH_HOME/storages/ssb-workspaces.json      # fallback ~/.dsh
$DSH_HOME/storages/ssb-workspaces.lock      # best-effort update lock (no state)
$DSH_HOME/storages/ssb-attachments/         # the ONE shared attachment archive
```

```json
{
  "format": 1,
  "createdAt": 1700000000,
  "workspaces": {
    "/abs/project": { "store": "/abs/project/.singularity/store/v1", "addedAt": 1700000000 }
  }
}
```

| rule | detail |
|---|---|
| keys | canonical absolute workspace paths (symlinks resolved, else lexical `..`-normalized) |
| `store` | derived, always `<workspace>/.singularity/store/v1` |
| write | read-modify-write of the whole file, temp file + fsync + rename; in-process mutex plus a best-effort `flock` (a lost update is accepted, a torn file never happens) |
| corrupt file | reported, **never** overwritten (that would drop roots the user added) |
| prune | `list` drops entries whose store root disappeared |

### Routing

| method | how the root is chosen |
|---|---|
| `create` | `header.cwd` (process cwd when absent) → `<cwd>/.singularity/store/v1`; the workspace is **registered before** the session is created there |
| `open` / `stat` / `next-seq` | explicit `root`, then the process-local id → root cache (filled by create/open/stat/list), then a scan of every registry root's `session/` directory; a hit is remembered |
| `read` / `append` / `flush` / `close` | never scan: they reach the open handle by `handleId`, or the cache for `next-seq` |
| `list` | every registered workspace; `<store>/session/*`; prunes missing roots |
| images | **not** per workspace — see below |

A workspace that no one registered is invisible to `list` no matter what
exists on disk: nothing scans the filesystem for stray `.singularity`
directories. It becomes visible when a session is created in it, or through
`register-ws`.

### Attachments are shared, not rooted

Attachment bytes are deduplicated content addresses, and the same image can
be sent from any workspace. A root-local `data.tar` would therefore stop being
shared the moment roots split, so there is exactly one archive, at
`$DSH_HOME/storages/ssb-attachments/{data.tar,index.sqlite3}`. Saving the same
bytes from two workspaces yields one tar entry and one index row, and reading
them back works from either workspace's root.

### Handles and the registry

`BridgeState` keeps one `SessionStore` and one `StoreLock` per root, created
lazily and never dropped: a store owns the in-process write leases, so
replacing one would orphan a lease whose handle is still open. The heartbeat
thread refreshes the lock of every root the process has served.

## Timestamp crossing

The two sides disagree about the unit of `createdAt`: dsh uses **epoch
milliseconds**, the Rust core stores unix **seconds**. The conversion is
centralized in `headerToWire`/`headerFromWire` (`js/lib/index.js`) and mirrored
by `WireHeader` in the bridge; the wire carries both so neither side re-derives
the other's value.

## Multimodal images

The session log carries only serializable `ImageAttachmentRef` values; the bytes
live in the shared content-addressed `attachment/data.tar`, and the log entry
names the object by its sha1.

```
user/message content: [ {type:'text',text:'...'}, {type:'image', attachmentId:'3ac884...', width, height, mediaType, bytes} ]
                                      \_______________/
                                               \
                         attachment/data.tar entry named 3ac884...
```

Two consequences worth knowing:

- **Deduplication spans every workspace.** The same bytes uploaded under a
  different display name, from a different session or a different workspace,
  resolve to one tar entry and one index row in the shared archive under
  `<DSH_HOME>/storages/ssb-attachments`. Only the reference — not the file — is
  per-session.
- **Reads verify the hash.** Flipping one byte inside the tar makes
  `read-image` refuse with a `corruption` error rather than returning bytes that
  no longer match the reference the log recorded.

The plugin mounts this as `ctx.attachments` alongside `ctx.sessionPersistence`,
sharing one bridge process so session writes and attachment writes never race
through separate handles on the same store.

## Concurrency, crashes and the store lock

### One process, one plugin instance

A dsh profile is the **launch configuration unit**: `dsh --profile <name>` loads
one plugin tree in one process. A workspace is not a *process* isolation unit —
many workspaces, many sessions and parallel subagents all share the single
`ctx.sessionPersistence` instance, and therefore the single `ssb-bridge` child
(which routes each session to its own workspace's root). Inside that child
requests are serialized, so single-process contention does not exist by
construction.

Two dsh processes opening the same store is an **accident**, not a supported
mode. Everything below is about making that accident visible and survivable,
never about making it work well.

### Correctness does not depend on the lock

The storage format is already sound under a double writer:

- segments are immutable and append-only, so a second writer can never corrupt
  a committed one;
- the index row is committed only *after* the tar bytes are durable, so a
  segment that never reached the index is invisible to readers — permanently,
  and without repair.

### `<root>/store.lock` — best effort, by design

```json
{"format":1,"holderId":"<pid>-<root>","hostname":"…","pid":1234,
 "startedAt":1796823491,"heartbeatAt":1796823491}
```

| behaviour | detail |
|---|---|
| Never blocks startup | a contended or unwritable lock is **reported**, not enforced |
| Advisory `flock` | a hint only; CIFS with `nobrl` and some NFS servers can grant it twice |
| Heartbeat | rewritten every 10 s; older than 60 s counts as stale |
| Atomic replace | temp file + rename, with an in-place fallback for shares that reject rename-over-open |

Measured on a real CIFS mount (`vers=3.1.1, cache=strict, nobrl, soft`): `flock`,
`O_EXCL`, and SQLite WAL all behaved correctly *from one client*, but 6
concurrent SQLite writers produced one `database is locked`. That is why writes
and schema creation retry, and why the lock is not trusted.

### Network filesystem caveats

- `flush` guarantees the bytes reached the filesystem API. With `soft` mounts and
  client-side caching it does **not** guarantee they reached the server disk.
- Schema creation retries (50 attempts, linear backoff) because every statement is
  `CREATE ... IF NOT EXISTS`; a concurrent first-open converges instead of failing.

### Bridge restart

If the child dies, read-only requests (`read`, `stat`, `list`, `next-seq`)
transparently respawn it and retry once — they observe the store and change
nothing. Writes are **never** replayed: an `append` whose response was lost may
already be buffered, and replaying it would duplicate events. They surface
`SessionOwnershipLostError` instead, and the caller reopens the session.

### Handle identity

Each `open` allocates a unique `handleId`; read handles are no longer keyed by
session id. Three readers of one session coexist, and closing one cannot
invalidate another.
## Mounting it

```yaml
- id: session-persistence-jsonl
  disabled: true          # one backend registers ctx.sessionPersistence

- insert:
    - id: session-persistence-ssb
      name: "file:/path/to/session_storage_dsh/js/lib/index.js"
      config:
        binary: /path/to/target/release/ssb-bridge
```

Leave `root` unset: each session then lands in its own workspace's
`<cwd>/.singularity/store/v1`. Setting `root` pins every workspace to one fixed
store (useful for a single project or a test) — sessions created that way are
not part of the per-workspace registry.

## Four traps this bridge had to solve

All four were found by running the plugin in a real instance, not by reading the
types — each one fails silently or somewhere far from its cause.

1. **The service must not inject itself.** `SessionPersistence` registers via
   `super(ctx)` → `ctx.reflect.provide('sessionPersistence', ...)`. Declaring
   `inject: ['sessionPersistence']` on the same plugin makes the service depend
   on its own registration, and it never activates (consumers sit forever at
   "pending (waiting for service: sessionPersistence)").

2. **Cordis wraps service instances, so `#private` fields break.** A tracing
   proxy is what callers actually receive, and private-field access does not
   forward through it: `Cannot read private member #channel from an object whose
   class did not declare it`. Both `SsbSessionPersistence` and
   `SsbSessionHandle` therefore use plain properties.

3. **A backend must subscribe to the session lifecycle.** Persistence is not a
   passive sink: the agent publishes through `session/event`, and only a
   backend listening there (plus `session/flush` and `session/disposed`)
   turns those into stored records. Without the listeners a session materializes
   with its header and **zero events** (`next_seq = 0`) and the agent appears to
   run normally.

4. **An idle child process must not hold the event loop.** Spawning the bridge
   and awaiting its responses keeps Node alive for as long as the child exists —
   a CLI run that had already printed its answer sat until `timeout` killed it
   (`exit 124`, output written but process hung). Unref'ing unconditionally is
   the opposite bug: the loop empties mid-request and Node exits with
   "unsettled top-level await". The channel therefore refs the child while any
   request is outstanding and unrefs it when the last one settles.

## Status

Verified against a real isolated dsh instance (`DSH_HOME` override + `--patch`
overlay with the JSONL backend disabled) running a full agent turn with a tool
call: the turn persists as immutable segments (25 events across 8 segments,
seqs contiguous from 0, every segment's row count matching its sqlite index row)
and the CLI exits cleanly in ~3 s. `cargo build --workspace --all-targets` has
zero warnings and `cargo test --workspace` is green.

Images are wired end-to-end (`ctx.attachments` → `save-image` → shared dedup
tar → reference in `user/message`), verified in a Cordis runtime: 320×200 PNG
stored once across two sessions and two display names, byte-identical on
read-back, corrupted payload refused.

Not yet covered: generic file attachments (`saveFile`/`readFile` — the bridge
advertises no host path and the seam returns `undefined`); image re-encoding for
model requests (the request projection is a deliberate byte pass-through);
cross-process write leases.
