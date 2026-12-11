# session_storage_backend

A concrete backend for the `session_storage` crate: an **append-only tar archive
of zstd-compressed, immutable JSONL segments**, indexed by **SQLite**.

```
base/session/<encode_segment(session_id)>/history.tar      # segments (append-only)
base/session/<encode_segment(session_id)>/index.sqlite3    # per-session index + meta
base/attachment/data.tar                                   # shared, deduplicated blobs
base/attachment/index.sqlite3                              # sha1 -> (offset, size)
```

`base` is the constructor parameter (`SessionStore::open(base)`). The session
directory name is `session_storage::layout::encode_segment(id)`, so unusual ids
can never escape the store.

The `session_storage` crate itself is unchanged: this crate implements
`SessionPersistence`, `SessionHandle` and `AttachmentStore` from it.

---

## Module map

| module | contents |
| --- | --- |
| `lib.rs` | crate docs, re-exports, `Deref<SessionStore> -> AttachmentBackend` |
| `session.rs` | `SessionStore` / `SessionHandleImpl`, write leases, flush pipeline |
| `attachment.rs` | `AttachmentBackend`, sha1 content addressing, image dimension probing |
| `segment.rs` | segment naming + rolling rules, the JSONL line schema, zstd |
| `tar.rs` | append-only ustar writer, offset-based header/payload reader |
| `db.rs` | SQLite schemas; one fresh `Connection` per operation |
| `date.rs` | `Clock` trait, `SystemClock`, `TestClock`, Hinnant UTC date math |
| `json.rs` | lossless `JsonValue` <-> `serde_json` conversion |
| `workspace.rs` | the per-workspace store registry (`<DSH_HOME>/storages/ssb-workspaces.json`) |

---

## Per-workspace store roots

A store root is `<workspace>/.singularity/store/v1`; `session/<id>/` and
`attachment/` live inside it exactly as described below. Because the list of
roots cannot live inside any root, `workspace.rs` maintains it at
`<DSH_HOME>/storages/ssb-workspaces.json` (`DSH_HOME` env, else `~/.dsh`):

```json
{"format":1,"workspaces":{"/abs/project":{"store":"/abs/project/.singularity/store/v1","addedAt":1700000000}}}
```

* `WorkspaceManifest::register` is idempotent and writes the whole file via
  temp file + fsync + rename, under an in-process mutex and a best-effort
  `flock` on `ssb-workspaces.lock`: a lost update between two processes is
  accepted, a torn file is not possible.
* A corrupt manifest is reported (`Err`), never silently replaced.
* `prune_missing` drops entries whose store root disappeared.
* Nothing scans the filesystem for stray workspaces: an unregistered workspace
  is invisible until something registers it.
* `AttachmentBackend::at_dir` exists so a caller can place ONE shared archive
  (`<DSH_HOME>/storages/ssb-attachments`) outside every workspace root; with
  split roots a root-local archive would stop being shared.

---

## Segment rolling

A segment is a file entry inside `history.tar` named `YYYYMMDD-NNNN.jsonl.zst`:

* `YYYYMMDD` — UTC civil date of the **flush instant** (never an event's
  `.time`; the clock is only read in `flush`).
* `NNNN` — zero-padded, per-day index starting at `0000`.

Rules:

1. Each flush splits its pending buffer into chunks of **at most 1000 events**
   and writes every chunk as a **new** segment. Existing segments are never
   extended, rewritten or renumbered — the log is append-only.
2. Segment length may be **< 1000 events**: any flush of fewer than 1000 events
   produces a short segment (and the last chunk of a larger flush may be short).
3. Same day: `NNNN = max(existing NNNN for that date) + 1`.
4. New day: the first segment for that date is `NNNN = 0000`; numbering restarts
   per day.
5. The date only changes things at flush time: a day rollover between append and
   flush is invisible; two flushes in one process seconds apart are two
   segments `0000` and `0001`.

### JSONL line schema

One JSON object per line, newline-terminated, then zstd-compressed (level 3):

```json
{"type":"message","seq":1200,"time":1700001200,"data":{"zeta":1200,"nested":[null,true,150.0,"héllo \"q\" 世界 #1200",{"b":-1,"a":9223372036854775807}],"alpha":""},"surface_op":"project","source_event_seqs":[1199,1200],"ignorable":true}
```

* `surface_op` and `source_event_seqs` are **omitted** when `None`; all other
  keys are always present.
* Round-trip is lossless for everything `session_storage::JsonValue` can
  represent: object key order is preserved (objects are serialised through an
  ordered wrapper and parsed with a document-order `Deserialize`, never via
  `serde_json::Map`), `Int`/`Float` keep their exact values, strings are
  JSON-escaped (`"`, `\n`, control chars, non-ASCII passes through as UTF-8).
* Floats are re-rendered by serde_json in its canonical shortest form
  (`150` -> `150.0`, `1e300` -> `1e+300`); the *value* is identical, the token
  spelling may differ. Non-finite floats are rejected (no JSON form).

---

## Tar scheme

`history.tar` (and `data.tar`) are **little-endian (POSIX/GNU-agnostic) ustar**
archives, written with the `tar` crate and read with a hand-written seek reader.

### Write

1. Open the archive (create if absent), `set_len(size - 1024)` — dropping the
   trailing two 512-byte zero blocks (an empty or <= 1024-byte file becomes 0).
2. Seek to the end. For every new segment, `append_data(compressed_bytes,
   Path::new(name))`: one 512-byte ustar header (mode 0644, uid/gid 0, mtime 0,
   deterministic fields) followed by the payload padded to 512-byte blocks. The
   `tar::Builder` end marker is written too, counted, then truncated away again.
3. Verify the exact layout, append one 1024-byte end marker, `flush`, `fsync`.
4. Only afterwards insert the index rows (see below).

Entry names are segment names (< 100 chars), so the basic ustar `name` field is
enough.

### Read

Reads **never** stream the archive looking for things. For every index row:

1. `seek(offset)`, read 512 bytes;
2. `name = bytes[0..100]` up to the first NUL; `size = bytes[124..136]`, a
   12-byte octal field up to NUL/space;
3. read `size` payload bytes, zstd-decompress, parse JSONL.

Because only index-listed entries are read, a torn tail (a partially written
append) can never reach a reader. Every read also verifies that the tar header
matches the index row (name + size), else `SessionError::Corruption`.

The archives are ordinary tarballs: `tar -tvf history.tar` lists the segments
(see the verification section).

---

## SQLite

Fresh `Connection` per operation (no `Connection` is ever stored, keeping all
futures `Send` and `Sync`-safe). Every open applies:

```sql
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
```

Indexes are additionally fsynced (`-wal` included) after commit.

### Session `index.sqlite3`

```sql
CREATE TABLE IF NOT EXISTS "index" (
    name TEXT PRIMARY KEY,
    first_seq INTEGER NOT NULL,
    count INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    size INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_index_first_seq ON "index"(first_seq);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
```

(`index` is quoted in the DDL/DML because `INDEX` is an SQL keyword.)

`meta` keys — all TEXT values:

| key | meaning |
| --- | --- |
| `format_version` | storage format version (`"1"`) |
| `session_id` | session id |
| `created_at` | unix seconds from the header |
| `cwd` | header cwd (`""` = none) |
| `parent_session` | parent id (`""` = none) |
| `is_seeded` | `"true"` / `"false"` |
| `origin` | (`""` = none) |
| `delegation_depth` | integer text (`""` = none) |
| `agent_preset` | (`""` = none) |
| `next_seq` | next expected seq = number of committed events |
| `revision` | u64, +1 per non-empty flush |

### Attachment `index.sqlite3`

```sql
CREATE TABLE IF NOT EXISTS "index" (hash TEXT PRIMARY KEY, offset INTEGER NOT NULL, size INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
```

`hash` is the lowercase hex SHA-1 of the payload (also the tar entry name);
`meta` holds `format_version` (`"1"`).

---

## Semantics and invariants

### Single writer

* `SessionStore` owns `Mutex<HashMap<SessionId, WriteLease>>`; a `WriteLease`
  holds `{ buffer: Vec<SessionEvent>, next_seq, revision, committed, owner }`.
* `create` and `open(Write)` take the lease. A second `open(Write)`
  (or a `create` on an owned, but not yet materialized, id) returns
  `SessionError::AlreadyOwned`.
* `close` flushes the buffer and removes the lease; `Drop` does the same
  best-effort, so a forgotten handle never deadlocks the session.
* Read handles never touch the registry for ownership and may coexist with the
  writer. Because the lease lives in the registry, readers *do* see pending
  (unflushed) events of the same store instance — read-your-writes.

### create

`AlreadyExists` if the session directory exists. Otherwise: `create_dir_all`,
write an empty 1024-byte archive (two zero blocks), create the schema, write the
header meta with `next_seq=0`, `revision=0`, fsync, return a write handle.

### append

`assert_contiguous(id, events, SessionSeq(next_seq))` (contiguity / gap
detection), then push into the lease and bump `next_seq` / `revision` **in
memory**. No disk I/O. On a read handle: `SessionError::ReadOnly`.

### flush (handle and store)

1. Drain the lease buffer (empty -> no-op, no revision bump, no new segment).
2. Read the existing index rows; `date = utc_date(clock.now_unix())` at flush
   time; plan `<= 1000`-event chunks with the per-day numbering rule above.
3. Encode JSONL, zstd level 3, append every chunk as a new tar entry, fsync.
4. One SQLite transaction: insert the index rows **and** update
   `meta.next_seq` / `meta.revision`; fsync the database.
5. Publish the new committed state in the lease; the buffer stays empty.

`SessionStore::flush` runs this for every leased session and aggregates
failures into `SessionError::Aggregate { failures }`. On any failure the drained
events are put back into the buffer, so a later flush retries them. If the index
commit fails after the tar append, the tar holds orphaned bytes that no index row
points at — readers never see them, and the next flush simply appends after
them.

Ordering rationale: tar first (fsync) then index — an index row may only ever
describe bytes that are already durable. The reverse order could expose a
torn/unwritten segment to readers.

### read

1. Open the index, read rows ordered by `first_seq`.
2. Read only index-listed segments that overlap `[offset, offset+len)`; each is
   decompressed and decoded (decoded event count must equal the index `count`).
3. Merge the lease's pending events (`seq >= committed next_seq`), sort by seq,
   slice `[offset, offset+len)` (`length=None` => all, `length=0` => none).
4. Verify the returned seqs are exactly `offset, offset+1, ...`.

Result is `ReadResult { event_state: Detached, events }`.

### stat / list

* `stat`: `None` if the session directory is missing, else
  `SessionSnapshot { header, format_status: Some(Current), revision,
  event_count: Some(sum count), size_bytes: Some(history.tar length) }`.
  If the same store instance holds pending events, `revision` and
  `event_count` include them.
* `list`: scans `base/session/*`, reads each `meta`, optionally filters on
  `cwd`, returns snapshots (committed state only).

### revision

A `u64` meta counter incremented once per non-empty flush (and per append in
memory). Comparable only within one store instance and session.

### Attachments

* `save_image` / `save_file`: id = `sha1(bytes)` (hex). Existing index row =>
  dedup: nothing written, same id returned. Otherwise append entry named
  `sha1` to `data.tar` (fsync), insert the index row (fsync).
* Image dimensions are probed from the header: PNG (IHDR at 16..24 BE), JPEG
  (first SOF marker), GIF (logical screen 6..10 LE), WebP (VP8 / VP8L / VP8X),
  BMP (18..26 LE, negative height = top-down). Unrecognised formats give
  `0x0` and are still stored byte-exact.
* `read_image` / `read_file`: index row missing => `AttachmentError::NotFound`;
  seek + read the tar entry, re-hash the bytes, mismatch => `Corrupt`.
* `read_image_request` returns the stored bytes (no re-encoding is implemented);
  `image_host_path` returns `None` (blobs live inside a tar).

### Clock injection

```rust
let clock = Arc::new(TestClock::new(1_704_067_200)); // 2024-01-01T00:00:00Z
let store = SessionStore::open_with_clock(base, clock.clone());
clock.advance_days(1); // the next flush writes 20240102-0000.jsonl.zst
```

`Clock` is `{ fn now_unix(&self) -> u64 }`; `SystemClock` is the default,
`TestClock` is an `AtomicU64` (so it stays `Send + Sync`).

---

## Tradeoffs / limitations

* **Single process.** Write ownership is an in-process mutex; there is no
  cross-process lock or lease. Two processes writing the same store would
  both append to the tar and race the index (the reader-side tar header
  validation would report the damage as corruption rather than silently
  mis-read).
* **No fsync of the containing directories** after creating `history.tar` /
  `index.sqlite3`; a crash can lose a freshly `create`d (empty) session
  entirely — which matches invariant 6 ("un-materialized sessions vanish").
* **Reads decompress whole segments** and re-read them per call; fine for
  ~1000-event segments, no caching (a cache would complicate the "freshness"
  invariant).
* **Orphaned tar bytes** after an index-commit failure are not reclaimed; the
  archive is append-only by design.
* **JSON `u64 > i64::MAX`** cannot be represented by
  `session_storage::JsonValue::Int`; such values are preserved as strings (and
  returned as `Verbatim` numbers by the serde bridge). Floats are re-rendered in
  canonical form (value-identical).
* **Attachment dedup is per store**, not global; identical images in different
  stores are stored twice. `read_image_request` does not produce resized /
  re-encoded projections.
* **`NNNN`** is formatted with 4 digits; beyond 9999 segments per day the name
  keeps growing (`10000`), which `parse_segment_name` rejects — numbering then
  restarts from the highest *parseable* name. Not expected in practice.
* **No clock-skew protection**: a clock that jumps back a day writes a segment
  into the earlier day's numbering space (still append-only and readable).

---

## Verification

```sh
cargo build -p session_storage_backend      # 0 warnings
cargo test  -p session_storage_backend      # 26 unit + 11 integration tests
```

Integration tests (`tests/backend.rs`) cover: create/append/flush/read
round-trip, single-writer `AlreadyOwned` and reopen-after-close, >1000-event
flushes producing `YYYYMMDD-NNNN.jsonl.zst` segments, clock day-rollover,
attachment dedup + sha1, reopening from a fresh `SessionStore`, and
`tar -tvf` listing, plus close/flush, store-level flush, torn-tail and meta
rows.

To inspect a sample store outside the workspace:

```sh
SSB_SAMPLE_DIR=/var/tmp/ssb-sample \
  cargo test -p session_storage_backend --test sample_store -- --ignored
S=/var/tmp/ssb-sample
tar -tvf $S/session/sample-session/history.tar
tar -tvf $S/attachment/data.tar
sqlite3 "$S/session/sample-session/index.sqlite3" 'select * from "index"; select * from meta;'  # needs the sqlite3 CLI
```

Sample output:

```text
$ tar -tvf history.tar
-rw-r--r-- 0/0           13386 1970-01-01 08:00 20240101-0000.jsonl.zst
-rw-r--r-- 0/0            3035 1970-01-01 08:00 20240101-0001.jsonl.zst
-rw-r--r-- 0/0             309 1970-01-01 08:00 20240102-0000.jsonl.zst

$ tar -tvf data.tar
-rw-r--r-- 0/0             300 1970-01-01 08:00 916a731e2e8f09aecadb7879c537876c18427ac8

$ select * from "index"
[('20240101-0000.jsonl.zst', 0, 1000, 0, 13386),
 ('20240101-0001.jsonl.zst', 1000, 200, 14336, 3035),
 ('20240102-0000.jsonl.zst', 1200, 5, 17920, 309)]

$ select * from meta
[('format_version', '1'), ('session_id', 'sample-session'), ('created_at', '1700000000'),
 ('cwd', '/home/user/project'), ('parent_session', ''), ('is_seeded', 'false'),
 ('origin', ''), ('delegation_depth', ''), ('agent_preset', ''), ('next_seq', '1205'),
 ('revision', '2')]
```
