//! Session persistence: `SessionPersistence` / `SessionHandle` over
//! `history.tar` + `index.sqlite3`.
//!
//! ## Physical layout (relative to the store base)
//!
//! ```text
//! <base>/session/<encode_segment(session_id)>/history.tar
//! <base>/session/<encode_segment(session_id)>/index.sqlite3
//! ```
//!
//! ## Write path
//!
//! - `create` / `open(Write)` take a [`WriteLease`] in the store registry
//!   (single writer, in-process). A second `open(Write)` fails with
//!   `AlreadyOwned`; `close` releases the lease.
//! - `append` only validates contiguity (`assert_contiguous`) and pushes into
//!   the lease buffer (shared through the registry, so every handle of the
//!   store sees it); `next_seq` and `revision` advance **in memory**. No I/O.
//! - `flush` chunks the buffer into <= 1000 event segments, compresses each,
//!   appends them to `history.tar` (append-only, fsync) and then commits the
//!   index rows plus `meta.next_seq`/`meta.revision` in one SQLite
//!   transaction. The tar is the durability anchor: an index row only ever
//!   describes bytes that are already fsynced.
//! - Segment date = UTC date of the **flush** instant (see `segment`).
//!
//! ## Read path
//!
//! Only index-listed entries are read (never a torn tail). Committed segments
//! are merged with the lease's not-yet-flushed buffer (events with
//! `seq >= committed next_seq`), sorted by seq and sliced by the requested
//! offset/length, which gives read-your-writes to every handle of the store.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;

use session_storage::errors::SessionError;
use session_storage::layout::encode_segment;
use session_storage::storage_contract::{
    assert_contiguous, assert_stored_id, assert_version, materialize_append_batch,
    materialize_create_header,
};
use session_storage::traits::{SessionHandle, SessionPersistence};
use session_storage::types::{
    CreateOptions, EventState, FormatStatus, ListOptions, OpenOptions, ReadResult, SessionAccess,
    SessionEvent, SessionHeader, SessionId, SessionLogOffset, SessionPersistenceRevision,
    SessionSeq, SessionSnapshot, StatOptions,
};

use crate::attachment::AttachmentBackend;
use crate::date::{utc_date_stamp, Clock, SystemClock};
use crate::db;
use crate::segment::{self, SegmentRow, SEGMENT_MAX_EVENTS};
use crate::tar;

/// Name of the per-session append-only segment archive.
pub const HISTORY_FILE: &str = "history.tar";
/// Name of the per-session SQLite index.
pub const SESSION_INDEX_FILE: &str = "index.sqlite3";
/// Directory (under the base) holding per-session directories.
pub const SESSIONS_DIR: &str = "session";

/// An empty, valid history archive: two zero end-of-archive blocks.
pub const EMPTY_HISTORY_TAR: [u8; 1024] = [0u8; 1024];

/// Per-session next-seq + revision held by one write handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LeaseState {
    next_seq: u64,
    revision: u64,
}

/// The single-writer lease for one session.
///
/// Held in the store registry for the whole lifetime of a write handle, so
/// pending (unflushed) events are visible to every handle of the same store.
struct WriteLease {
    /// Appended-but-not-flushed events.
    buffer: Vec<SessionEvent>,
    /// Next expected seq (committed + buffered).
    next_seq: u64,
    /// In-memory revision (committed + one per append).
    revision: u64,
    /// Last state committed to `meta` (what an out-of-process reader sees).
    committed: LeaseState,
    /// The owning handle; the lease is removed when that handle closes.
    owner: Option<HandleId>,
}

/// Opaque identity of a handle instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HandleId(u64);

static NEXT_HANDLE_ID: AtomicU64 = AtomicU64::new(1);

impl HandleId {
    fn fresh() -> Self {
        HandleId(NEXT_HANDLE_ID.fetch_add(1, Ordering::Relaxed))
    }
}

/// Per-store write-ownership registry. Guarded by one mutex; critical sections
/// are tiny (no file or database I/O happens while it is held).
type Registry = Arc<Mutex<HashMap<SessionId, WriteLease>>>;

fn lock(registry: &Registry) -> MutexGuard<'_, HashMap<SessionId, WriteLease>> {
    // Mutations are single inserts/removals, so a panic inside a critical
    // section cannot leave the map structurally inconsistent.
    registry
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The tar + SQLite session backend.
///
/// Construct with [`SessionStore::open`] (system clock) or
/// [`SessionStore::open_with_clock`] (injected clock; tests use it to roll the
/// segment date forward).
pub struct SessionStore {
    base: PathBuf,
    clock: Arc<dyn Clock>,
    registry: Registry,
    attachment: AttachmentBackend,
}

impl SessionStore {
    /// Open (or lazily create) a session store rooted at `base`.
    pub fn open(base: impl Into<PathBuf>) -> Self {
        Self::open_with_clock(base, Arc::new(SystemClock))
    }

    /// Open a session store with an injected clock (the segment-date source).
    pub fn open_with_clock(base: impl Into<PathBuf>, clock: Arc<dyn Clock>) -> Self {
        let base = base.into();
        SessionStore {
            attachment: AttachmentBackend::new(base.clone()),
            base,
            clock,
            registry: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// The store base directory.
    pub fn base(&self) -> &Path {
        &self.base
    }

    /// The injected clock.
    pub fn clock(&self) -> &dyn Clock {
        self.clock.as_ref()
    }

    /// `<base>/session`.
    pub fn sessions_root(&self) -> PathBuf {
        self.base.join(SESSIONS_DIR)
    }

    /// `<base>/session/<encode_segment(id)>`.
    pub fn session_dir(&self, id: &SessionId) -> PathBuf {
        self.sessions_root().join(encode_segment(&id.0))
    }

    /// `<base>/session/<encode_segment(id)>/history.tar`.
    pub fn history_path(&self, id: &SessionId) -> PathBuf {
        self.session_dir(id).join(HISTORY_FILE)
    }

    /// `<base>/session/<encode_segment(id)>/index.sqlite3`.
    pub fn index_path(&self, id: &SessionId) -> PathBuf {
        self.session_dir(id).join(SESSION_INDEX_FILE)
    }

    // -- synchronous core --------------------------------------------------

    fn create_sync(&self, header: &SessionHeader) -> Result<Box<dyn SessionHandle>, SessionError> {
        let header = materialize_create_header(header)?;
        let id = header.id.clone();
        let dir = self.session_dir(&id);

        let mut registry = lock(&self.registry);
        if dir.exists() {
            return Err(SessionError::AlreadyExists { session_id: id });
        }
        std::fs::create_dir_all(&dir).map_err(|e| internal(&dir, e))?;
        write_empty_history(&self.history_path(&id))?;
        let index_path = self.index_path(&id);
        db::init_session_db(&index_path, &header_meta(&header))
            .map_err(|detail| internal(&index_path, detail))?;

        let handle_id = HandleId::fresh();
        registry.insert(
            id.clone(),
            WriteLease {
                buffer: Vec::new(),
                next_seq: 0,
                revision: 0,
                committed: LeaseState {
                    next_seq: 0,
                    revision: 0,
                },
                owner: Some(handle_id),
            },
        );
        drop(registry);
        Ok(Box::new(SessionHandleImpl {
            store: self.registry.clone(),
            clock: self.clock.clone(),
            id,
            dir,
            access: SessionAccess::Write,
            owner: Some(handle_id),
            closed: false,
        }))
    }

    fn open_sync(
        &self,
        id: &SessionId,
        access: SessionAccess,
    ) -> Result<Box<dyn SessionHandle>, SessionError> {
        let dir = self.session_dir(id);
        let index_path = self.index_path(id);
        if !dir.is_dir() {
            return Err(SessionError::NotFound {
                session_id: id.clone(),
            });
        }
        if !index_path.exists() {
            return Err(SessionError::Corruption {
                session_id: id.clone(),
                location: index_path.display().to_string(),
                detail: "session directory exists but index.sqlite3 is missing".into(),
            });
        }
        let mut owner = None;
        if access == SessionAccess::Write {
            let mut registry = lock(&self.registry);
            let committed = match registry.get(id) {
                Some(lease) if lease.owner.is_some() => {
                    return Err(SessionError::AlreadyOwned {
                        session_id: id.clone(),
                    })
                }
                Some(lease) => lease.committed,
                None => self.committed_state(&index_path, id)?,
            };
            if !dir.is_dir() {
                return Err(SessionError::NotFound {
                    session_id: id.clone(),
                });
            }
            let handle_id = HandleId::fresh();
            registry.insert(
                id.clone(),
                WriteLease {
                    buffer: Vec::new(),
                    next_seq: committed.next_seq,
                    revision: committed.revision,
                    committed,
                    owner: Some(handle_id),
                },
            );
            owner = Some(handle_id);
        }
        Ok(Box::new(SessionHandleImpl {
            store: self.registry.clone(),
            clock: self.clock.clone(),
            id: id.clone(),
            dir,
            access,
            owner,
            closed: false,
        }))
    }

    fn stat_sync(&self, id: &SessionId) -> Result<Option<SessionSnapshot>, SessionError> {
        let dir = self.session_dir(id);
        if !dir.is_dir() {
            return Ok(None);
        }
        let index_path = self.index_path(id);
        let meta = db::read_meta(&index_path).map_err(|detail| internal(&index_path, detail))?;
        if meta.is_empty() {
            return Ok(None);
        }
        let header = header_from_meta(id, &meta)?;
        let rows = db::read_session_segments(&index_path)
            .map_err(|detail| internal(&index_path, detail))?;
        let committed_count: u64 = rows.iter().map(|r| r.count).sum();
        let size_bytes = std::fs::metadata(self.history_path(id))
            .map(|m| m.len())
            .unwrap_or(0);
        let mut snapshot = snapshot_from(
            header,
            meta_u64(&meta, db::META_REVISION, id, &index_path)?,
            committed_count,
            size_bytes,
        );
        // Pending (not yet flushed) events are visible in-process.
        if let Some(lease) = lock(&self.registry).get(id) {
            if !lease.buffer.is_empty() {
                snapshot.revision = SessionPersistenceRevision(lease.revision);
                snapshot.event_count = Some(committed_count + lease.buffer.len() as u64);
            }
        }
        Ok(Some(snapshot))
    }

    fn list_sync(&self, cwd: Option<&str>) -> Result<Vec<SessionSnapshot>, SessionError> {
        let root = self.sessions_root();
        let mut out = Vec::new();
        let entries = match std::fs::read_dir(&root) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(internal(&root, e)),
        };
        let mut dirs = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| internal(&root, e))?;
            if entry.path().is_dir() {
                dirs.push(entry.path());
            }
        }
        dirs.sort();
        for dir in dirs {
            let index_path = dir.join(SESSION_INDEX_FILE);
            let meta = db::read_meta(&index_path).map_err(|detail| internal(&index_path, detail))?;
            if meta.is_empty() {
                continue;
            }
            let meta_id = match meta.iter().find(|(k, _)| k == db::META_SESSION_ID) {
                Some((_, value)) => SessionId(value.clone()),
                None => continue,
            };
            let header = header_from_meta(&meta_id, &meta)?;
            if let Some(want) = cwd {
                if header.cwd.as_deref() != Some(want) {
                    continue;
                }
            }
            let rows = db::read_session_segments(&index_path)
                .map_err(|detail| internal(&index_path, detail))?;
            let committed_count: u64 = rows.iter().map(|r| r.count).sum();
            let size_bytes = std::fs::metadata(dir.join(HISTORY_FILE))
                .map(|m| m.len())
                .unwrap_or(0);
            let revision = meta_u64(&meta, db::META_REVISION, &meta_id, &index_path)?;
            out.push(snapshot_from(header, revision, committed_count, size_bytes));
        }
        Ok(out)
    }

    fn flush_sync(&self) -> Result<(), SessionError> {
        let ids: Vec<SessionId> = lock(&self.registry).keys().cloned().collect();
        let mut failures = Vec::new();
        for id in ids {
            if let Err(e) = flush_lease(&self.registry, &self.id_paths(&id), self.clock.as_ref(), &id) {
                failures.push(e.with_session(&id));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(SessionError::Aggregate { failures })
        }
    }

    /// The attachment seam sharing this store's base directory.
    pub fn attachment_backend(&self) -> &AttachmentBackend {
        &self.attachment
    }

    fn id_paths(&self, id: &SessionId) -> SessionPaths {
        SessionPaths {
            dir: self.session_dir(id),
        }
    }

    fn committed_state(
        &self,
        index_path: &Path,
        id: &SessionId,
    ) -> Result<LeaseState, SessionError> {
        let meta = db::read_meta(index_path).map_err(|detail| internal(index_path, detail))?;
        if meta.is_empty() {
            return Err(SessionError::NotFound {
                session_id: id.clone(),
            });
        }
        Ok(LeaseState {
            next_seq: meta_u64(&meta, db::META_NEXT_SEQ, id, index_path)?,
            revision: meta_u64(&meta, db::META_REVISION, id, index_path)?,
        })
    }
}

#[async_trait]
impl SessionPersistence for SessionStore {
    async fn create(
        &self,
        header: &SessionHeader,
        _opts: CreateOptions,
    ) -> Result<Box<dyn SessionHandle>, SessionError> {
        self.create_sync(header)
    }

    async fn open(
        &self,
        id: &SessionId,
        access: SessionAccess,
        _opts: OpenOptions,
    ) -> Result<Box<dyn SessionHandle>, SessionError> {
        self.open_sync(id, access)
    }

    async fn flush(&self) -> Result<(), SessionError> {
        self.flush_sync()
    }

    async fn stat(
        &self,
        id: &SessionId,
        _opts: StatOptions,
    ) -> Result<Option<SessionSnapshot>, SessionError> {
        self.stat_sync(id)
    }

    async fn list(&self, opts: ListOptions) -> Result<Vec<SessionSnapshot>, SessionError> {
        self.list_sync(opts.cwd.as_deref())
    }
}

/// The two files of one session directory.
#[derive(Clone, Debug)]
struct SessionPaths {
    dir: PathBuf,
}

impl SessionPaths {
    fn history(&self) -> PathBuf {
        self.dir.join(HISTORY_FILE)
    }

    fn index(&self) -> PathBuf {
        self.dir.join(SESSION_INDEX_FILE)
    }
}

/// A session handle (read or write).
pub struct SessionHandleImpl {
    store: Registry,
    clock: Arc<dyn Clock>,
    id: SessionId,
    dir: PathBuf,
    access: SessionAccess,
    owner: Option<HandleId>,
    closed: bool,
}

impl SessionHandleImpl {
    /// The session this handle points at.
    pub fn session_id(&self) -> &SessionId {
        &self.id
    }

    /// The session directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The segment archive.
    pub fn history_path(&self) -> PathBuf {
        self.dir.join(HISTORY_FILE)
    }

    /// The SQLite index.
    pub fn index_path(&self) -> PathBuf {
        self.dir.join(SESSION_INDEX_FILE)
    }

    fn paths(&self) -> SessionPaths {
        SessionPaths {
            dir: self.dir.clone(),
        }
    }

    fn check_open(&self, operation: &'static str) -> Result<(), SessionError> {
        if self.closed {
            Err(SessionError::HandleClosed {
                session_id: self.id.clone(),
                operation,
            })
        } else {
            Ok(())
        }
    }

    fn append_sync(&mut self, events: Vec<SessionEvent>) -> Result<(), SessionError> {
        self.check_open("append")?;
        if self.access != SessionAccess::Write {
            return Err(SessionError::ReadOnly {
                session_id: self.id.clone(),
                operation: "append",
            });
        }
        let owner = self.owner.expect("write handle owns a lease");
        let events = materialize_append_batch(&events)?;
        let mut registry = lock(&self.store);
        let lease = registry
            .get_mut(&self.id)
            .filter(|lease| lease.owner == Some(owner))
            .ok_or_else(|| SessionError::OwnershipLost {
                session_id: self.id.clone(),
            })?;
        assert_contiguous(&self.id, &events, SessionSeq(lease.next_seq))?;
        lease.next_seq += events.len() as u64;
        lease.revision += 1;
        lease.buffer.extend(events);
        Ok(())
    }

    fn read_sync(
        &self,
        offset: SessionLogOffset,
        length: Option<usize>,
    ) -> Result<ReadResult, SessionError> {
        self.check_open("read")?;
        let paths = self.paths();
        let index_path = paths.index();
        let rows = db::read_segments_or_empty(&index_path)
            .map_err(|detail| internal(&index_path, detail))?;

        // Snapshot of the lease (committed state + pending events). `try_lock`
        // cannot block, so a call made from inside a registry critical section
        // falls back to the committed (on-disk) state instead of deadlocking.
        let leased = self
            .store
            .try_lock()
            .ok()
            .and_then(|guard| guard.get(&self.id).map(|l| (l.committed.next_seq, l.buffer.clone())));
        let (committed_next, pending) = match leased {
            Some(state) => state,
            None => {
                let meta =
                    db::read_meta(&index_path).map_err(|detail| internal(&index_path, detail))?;
                (
                    meta_u64(&meta, db::META_NEXT_SEQ, &self.id, &index_path)?,
                    Vec::new(),
                )
            }
        };

        let target = offset.0;
        let end = length
            .map(|len| target.saturating_add(len as u64))
            .filter(|end| *end > target);
        let mut events: Vec<SessionEvent> = Vec::new();
        if committed_next > target {
            let history = paths.history();
            if !rows.is_empty() && !history.exists() {
                return Err(SessionError::Corruption {
                    session_id: self.id.clone(),
                    location: history.display().to_string(),
                    detail: "index lists segments but history.tar is missing".into(),
                });
            }
            // Only index-listed entries are ever read: no torn tail.
            if history.exists() {
                let mut reader =
                    tar::TarReader::open(&history).map_err(|e| internal(&history, e))?;
                for row in &rows {
                    if row.first_seq + row.count <= target {
                        continue;
                    }
                    if end.is_some_and(|end| row.first_seq >= end) {
                        break;
                    }
                    events.extend(read_segment(&mut reader, row, &self.id, &history)?);
                }
            }
        }
        // Events appended but not yet flushed live at seq >= committed_next.
        events.extend(pending.into_iter().filter(|ev| ev.seq.0 >= committed_next));
        events.sort_by_key(|ev| ev.seq.0);
        events.retain(|ev| ev.seq.0 >= target && end.is_none_or(|end| ev.seq.0 < end));
        for (i, ev) in events.iter().enumerate() {
            let expected = target + i as u64;
            if ev.seq.0 != expected {
                return Err(SessionError::Corruption {
                    session_id: self.id.clone(),
                    location: "read".into(),
                    detail: format!("expected seq {expected} but got {}", ev.seq.0),
                });
            }
        }
        Ok(ReadResult {
            event_state: EventState::Detached,
            events,
        })
    }

    fn flush_sync(&self) -> Result<(), SessionError> {
        if self.closed {
            return Err(SessionError::HandleClosed {
                session_id: self.id.clone(),
                operation: "flush",
            });
        }
        if self.access == SessionAccess::Read {
            return Ok(());
        }
        flush_lease(&self.store, &self.paths(), self.clock.as_ref(), &self.id)
    }

    /// Complete pending persistence (write handles) and release the lease.
    fn release(&mut self) -> Result<(), SessionError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if self.access != SessionAccess::Write {
            return Ok(());
        }
        let outcome = flush_lease(&self.store, &self.paths(), self.clock.as_ref(), &self.id);
        let owner = self.owner.take();
        let mut registry = lock(&self.store);
        let still_owner = registry
            .get(&self.id)
            .is_some_and(|lease| lease.owner == owner && owner.is_some());
        if still_owner {
            registry.remove(&self.id);
        }
        outcome.map_err(|e| e.with_session(&self.id))
    }
}

#[async_trait]
impl SessionHandle for SessionHandleImpl {
    async fn read(
        &self,
        offset: SessionLogOffset,
        length: Option<usize>,
    ) -> Result<ReadResult, SessionError> {
        self.read_sync(offset, length)
    }

    async fn append(&mut self, events: Vec<SessionEvent>) -> Result<(), SessionError> {
        self.append_sync(events)
    }

    async fn flush(&self) -> Result<(), SessionError> {
        self.flush_sync()
    }

    async fn close(&self) -> Result<(), SessionError> {
        // `close` takes &self; releasing a write lease is safe because the
        // lease lives in the (interior-mutable) registry, not in this value.
        if self.access != SessionAccess::Write || self.closed {
            return Ok(());
        }
        let owner = self.owner;
        let outcome = flush_lease(&self.store, &self.paths(), self.clock.as_ref(), &self.id);
        let mut registry = lock(&self.store);
        let still_owner = registry
            .get(&self.id)
            .is_some_and(|lease| lease.owner == owner && owner.is_some());
        if still_owner {
            registry.remove(&self.id);
        }
        outcome.map_err(|e| e.with_session(&self.id))
    }
}

impl Drop for SessionHandleImpl {
    fn drop(&mut self) {
        if !self.closed {
            // Best-effort: never leak a lease, never panic in a destructor.
            let _ = self.release();
        }
    }
}

// ---------------------------------------------------------------------------
// flushing
// ---------------------------------------------------------------------------

/// Split a `count`-event run starting at `start` into <= 1000 event chunks,
/// assigning per-day segment names from `rows` (the existing index) and
/// `date_stamp` (the flush date).
///
/// The first chunk takes `max(existing NNNN for the flush date) + 1` (`0000`
/// on a new day); later chunks continue upward without consulting the index
/// again. Pure function (no I/O), so the naming rule is directly testable.
fn plan_segments(rows: &[SegmentRow], date_stamp: &str, start: u64, count: u64) -> Vec<SegmentRow> {
    let mut next_index = db::max_segment_index_for_date(rows, date_stamp)
        .map(|(_, next)| next)
        .unwrap_or(0);
    let mut plan = Vec::new();
    let mut first = start;
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(SEGMENT_MAX_EVENTS as u64);
        plan.push(SegmentRow {
            name: segment::format_segment_name(date_stamp, next_index),
            first_seq: first,
            count: n,
            offset: 0,
            size: 0,
        });
        next_index = next_index.saturating_add(1);
        first += n;
        remaining -= n;
    }
    plan
}

/// Flush one session's lease: append segments to the tar (fsync), then commit
/// index rows + `meta.next_seq`/`meta.revision` in one SQLite transaction and
/// clear the buffer.
///
/// Idempotent when the buffer is empty (no tar write, no row insert).
/// The registry mutex is taken once to drain the buffer and once to publish
/// the result, never during I/O.
fn flush_lease(
    registry: &Registry,
    paths: &SessionPaths,
    clock: &dyn Clock,
    id: &SessionId,
) -> Result<(), SessionError> {
    let (events, next_seq, revision) = {
        let mut guard = lock(registry);
        let Some(lease) = guard.get_mut(id) else {
            return Ok(());
        };
        let events = std::mem::take(&mut lease.buffer);
        (events, lease.next_seq, lease.revision)
    };
    if events.is_empty() {
        return Ok(());
    }

    match write_segments(paths, clock, id, &events, next_seq, revision) {
        Ok(new_state) => {
            if let Some(lease) = lock(registry).get_mut(id) {
                lease.committed = new_state;
            }
            Ok(())
        }
        Err(e) => {
            // Put the events back so a later flush retries them.
            if let Some(lease) = lock(registry).get_mut(id) {
                let mut restored = events;
                restored.append(&mut lease.buffer);
                lease.buffer = restored;
            }
            Err(e)
        }
    }
}

/// Write `events` as new segments and commit the index; returns the new
/// committed [`LeaseState`].
fn write_segments(
    paths: &SessionPaths,
    clock: &dyn Clock,
    id: &SessionId,
    events: &[SessionEvent],
    next_seq: u64,
    revision: u64,
) -> Result<LeaseState, SessionError> {
    let index_path = paths.index();
    let rows = db::read_segments_or_empty(&index_path)
        .map_err(|detail| internal(&index_path, detail))?;
    let date_stamp = utc_date_stamp(clock.now_unix());
    let plan = plan_segments(&rows, &date_stamp, next_seq - events.len() as u64, events.len() as u64);

    let mut entries: Vec<(String, Vec<u8>)> = Vec::with_capacity(plan.len());
    for (chunk, planned) in events.chunks(SEGMENT_MAX_EVENTS).zip(&plan) {
        let body = segment::encode_jsonl(chunk).map_err(|e| SessionError::Internal {
            detail: format!("cannot encode segment {}: {e}", planned.name),
        })?;
        let compressed = segment::compress(&body)
            .map_err(|e| internal(&paths.history(), format!("zstd: {e}")))?;
        entries.push((planned.name.clone(), compressed));
    }
    if entries.len() != plan.len() {
        return Err(SessionError::Internal {
            detail: "segment plan does not match chunking".into(),
        });
    }

    // 1. Durability anchor: tar entries, append-only + fsync.
    let history = paths.history();
    let offsets = tar::append_entries(&history, &entries).map_err(|e| match e {
        tar::AppendError::Io(io) => internal(&history, io),
        other => SessionError::Internal {
            detail: format!("{}: {other}", history.display()),
        },
    })?;

    // 2. Index + meta in one transaction. Failure here leaves orphaned tar
    //    bytes but no visible events (nothing torn reaches a reader).
    let rows: Vec<SegmentRow> = plan
        .into_iter()
        .zip(offsets)
        .zip(&entries)
        .map(|((planned, offset), (_, payload))| SegmentRow {
            offset,
            size: payload.len() as u64,
            ..planned
        })
        .collect();
    db::commit_session_flush(
        &index_path,
        &rows,
        &[
            (db::META_NEXT_SEQ.to_string(), next_seq.to_string()),
            (db::META_REVISION.to_string(), revision.to_string()),
        ],
    )
    .map_err(|detail| internal(&index_path, detail))?;
    let _ = id;
    Ok(LeaseState { next_seq, revision })
}

// ---------------------------------------------------------------------------
// free helpers
// ---------------------------------------------------------------------------

fn internal(path: &Path, detail: impl std::fmt::Display) -> SessionError {
    SessionError::Internal {
        detail: format!("{}: {detail}", path.display()),
    }
}

fn write_empty_history(path: &Path) -> Result<(), SessionError> {
    std::fs::write(path, EMPTY_HISTORY_TAR).map_err(|e| internal(path, e))?;
    let file = std::fs::File::open(path).map_err(|e| internal(path, e))?;
    file.sync_all().map_err(|e| internal(path, e))
}

fn meta_u64(
    meta: &[(String, String)],
    key: &str,
    id: &SessionId,
    location: &Path,
) -> Result<u64, SessionError> {
    match meta.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()) {
        Some(value) => value.parse::<u64>().map_err(|e| SessionError::Corruption {
            session_id: id.clone(),
            location: format!("{}#{key}", location.display()),
            detail: format!("invalid integer: {e}"),
        }),
        None => Err(SessionError::Corruption {
            session_id: id.clone(),
            location: location.display().to_string(),
            detail: format!("missing meta key '{key}'"),
        }),
    }
}

fn header_from_meta(
    id: &SessionId,
    meta: &[(String, String)],
) -> Result<SessionHeader, SessionError> {
    let get = |key: &str| {
        meta.iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    let location = "index.sqlite3#meta";
    // The logical version is implied by the storage format (schema v1 only
    // ever stores SESSION_FORMAT_VERSION headers); a future format bump would
    // record "session_version" here and be gated by assert_version.
    let version = session_storage::SESSION_FORMAT_VERSION;
    let format_version = get(db::META_FORMAT_VERSION).unwrap_or_default();
    if format_version != db::FORMAT_VERSION {
        return Err(SessionError::FormatUnsupported {
            session_id: id.clone(),
            location: location.into(),
            detail: format!(
                "storage format version '{format_version}' (expected '{}')",
                db::FORMAT_VERSION
            ),
        });
    }
    let header = SessionHeader {
        version,
        id: SessionId(get(db::META_SESSION_ID).unwrap_or_default()),
        created_at: get(db::META_CREATED_AT)
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        cwd: get(db::META_CWD).filter(|v| !v.is_empty()),
        parent_session: get(db::META_PARENT_SESSION)
            .filter(|v| !v.is_empty())
            .map(SessionId),
        is_seeded: get(db::META_IS_SEEDED).is_some_and(|v| v == "true"),
        origin: get(db::META_ORIGIN).filter(|v| !v.is_empty()),
        delegation_depth: get(db::META_DELEGATION_DEPTH).and_then(|v| v.parse().ok()),
        agent_preset: get(db::META_AGENT_PRESET).filter(|v| !v.is_empty()),
    };
    assert_stored_id(id, &header)?;
    assert_version(&header, location)?;
    Ok(header)
}

fn header_meta(header: &SessionHeader) -> Vec<(String, String)> {
    let opt = |v: &Option<String>| v.clone().unwrap_or_default();
    vec![
        (db::META_FORMAT_VERSION.into(), db::FORMAT_VERSION.into()),
        (db::META_SESSION_ID.into(), header.id.0.clone()),
        (db::META_CREATED_AT.into(), header.created_at.to_string()),
        (db::META_CWD.into(), opt(&header.cwd)),
        (
            db::META_PARENT_SESSION.into(),
            header
                .parent_session
                .as_ref()
                .map(|p| p.0.clone())
                .unwrap_or_default(),
        ),
        (db::META_IS_SEEDED.into(), header.is_seeded.to_string()),
        (db::META_ORIGIN.into(), opt(&header.origin)),
        (
            db::META_DELEGATION_DEPTH.into(),
            header
                .delegation_depth
                .map(|d| d.to_string())
                .unwrap_or_default(),
        ),
        (db::META_AGENT_PRESET.into(), opt(&header.agent_preset)),
        (db::META_NEXT_SEQ.into(), "0".into()),
        (db::META_REVISION.into(), "0".into()),
    ]
}

fn snapshot_from(
    header: SessionHeader,
    revision: u64,
    event_count: u64,
    size_bytes: u64,
) -> SessionSnapshot {
    SessionSnapshot {
        header,
        format_status: Some(FormatStatus::Current),
        revision: SessionPersistenceRevision(revision),
        event_count: Some(event_count),
        size_bytes: Some(size_bytes),
    }
}

/// Read one index-listed segment: seek in the tar, decompress, decode JSONL.
fn read_segment(
    reader: &mut tar::TarReader,
    row: &SegmentRow,
    id: &SessionId,
    history: &Path,
) -> Result<Vec<SessionEvent>, SessionError> {
    let (header, payload) = reader
        .read_entry_at(row.offset)
        .map_err(|e| internal(history, format!("segment {} at {}: {e}", row.name, row.offset)))?;
    if header.name != row.name || header.size != row.size {
        return Err(SessionError::Corruption {
            session_id: id.clone(),
            location: format!("{}@{}", history.display(), row.offset),
            detail: format!(
                "tar entry '{}' ({} bytes) does not match index '{}' ({} bytes)",
                header.name, header.size, row.name, row.size
            ),
        });
    }
    let body = segment::decompress(&payload).map_err(|e| SessionError::Corruption {
        session_id: id.clone(),
        location: row.name.clone(),
        detail: format!("zstd: {e}"),
    })?;
    segment::decode_jsonl(&body, row.count).map_err(|detail| SessionError::Corruption {
        session_id: id.clone(),
        location: row.name.clone(),
        detail,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(name: &str, first_seq: u64, count: u64) -> SegmentRow {
        SegmentRow {
            name: name.into(),
            first_seq,
            count,
            offset: 0,
            size: 0,
        }
    }

    #[test]
    fn plan_starts_at_zero_on_a_new_day() {
        let rows = vec![row("20240101-0000.jsonl.zst", 0, 10)];
        let plan = plan_segments(&rows, "20240102", 10, 5);
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].name, "20240102-0000.jsonl.zst");
        assert_eq!(plan[0].first_seq, 10);
        assert_eq!(plan[0].count, 5);
    }

    #[test]
    fn plan_extends_the_day_counter() {
        let rows = vec![
            row("20240101-0000.jsonl.zst", 0, 10),
            row("20240101-0003.jsonl.zst", 10, 10),
        ];
        let plan = plan_segments(&rows, "20240101", 20, 2500);
        let names: Vec<&str> = plan.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "20240101-0004.jsonl.zst",
                "20240101-0005.jsonl.zst",
                "20240101-0006.jsonl.zst",
            ]
        );
        let counts: Vec<u64> = plan.iter().map(|r| r.count).collect();
        assert_eq!(counts, vec![1000, 1000, 500]);
        let seqs: Vec<u64> = plan.iter().map(|r| r.first_seq).collect();
        assert_eq!(seqs, vec![20, 1020, 2020]);
    }
}
