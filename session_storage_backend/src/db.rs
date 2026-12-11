//! SQLite index access over the in-memory VFS.
//!
//! ## Shape
//!
//! Each database path owns exactly ONE `Connection`, created lazily and kept
//! behind a `Mutex` in a process-wide registry. The optimization target is
//! latency, not throughput: a session or attachment store sees few operations,
//! and the expensive part of each was never the query — it was opening the
//! file, applying pragmas, and (on a network share) paying round trips for
//! every page. Holding one connection removes all of that.
//!
//! The bridge is single-threaded and serializes requests, so a single mutex held
//! for the duration of one operation costs nothing and removes the `Connection`
//! `!Sync` problem entirely.
//!
//! ## Storage
//!
//! The database file is served by [`crate::memvfs`]: pages live in memory and
//! are written back in place on `xSync`. The rollback journal stays a real file
//! so recovery survives a crash. That requires `journal_mode=DELETE` — WAL would
//! need two extra sidecar files that cannot live in the in-memory image.
//!
//! ## Session index schema
//!
//! ```sql
//! CREATE TABLE IF NOT EXISTS "index" (name TEXT PRIMARY KEY, first_seq INTEGER NOT NULL,
//!     count INTEGER NOT NULL, offset INTEGER NOT NULL, size INTEGER NOT NULL);
//! CREATE INDEX IF NOT EXISTS idx_index_first_seq ON "index"(first_seq);
//! CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
//! ```
//!
//! ## Attachment index schema
//!
//! ```sql
//! CREATE TABLE IF NOT EXISTS "index" (hash TEXT PRIMARY KEY, offset INTEGER NOT NULL,
//!     size INTEGER NOT NULL);
//! CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
//! ```

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::memvfs::{self, Image, PersistTarget};
use crate::segment::{parse_segment_name, SegmentName, SegmentRow};

/// On-disk schema version written into `meta.format_version`.
pub const FORMAT_VERSION: &str = "1";

/// Meta keys mirrored from `SessionHeader` (all TEXT values).
pub const META_FORMAT_VERSION: &str = "format_version";
pub const META_SESSION_ID: &str = "session_id";
pub const META_CREATED_AT: &str = "created_at";
pub const META_CWD: &str = "cwd";
pub const META_PARENT_SESSION: &str = "parent_session";
pub const META_IS_SEEDED: &str = "is_seeded";
pub const META_ORIGIN: &str = "origin";
pub const META_DELEGATION_DEPTH: &str = "delegation_depth";
pub const META_AGENT_PRESET: &str = "agent_preset";
pub const META_NEXT_SEQ: &str = "next_seq";
pub const META_REVISION: &str = "revision";

const SESSION_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS "index" (
    name TEXT PRIMARY KEY,
    first_seq INTEGER NOT NULL,
    count INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    size INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_index_first_seq ON "index"(first_seq);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"#;

const ATTACHMENT_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS "index" (
    hash TEXT PRIMARY KEY,
    offset INTEGER NOT NULL,
    size INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"#;

/// Map any rusqlite failure to a detail string.
pub fn sql_error(err: rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqliteFailure(e, msg) => match msg {
            Some(m) => format!("sqlite error {:?}: {}", e.code, m),
            None => format!("sqlite error {:?}", e.code),
        },
        other => other.to_string(),
    }
}

// ---------------------------------------------------------------------------
// One connection per path
// ---------------------------------------------------------------------------

/// A live connection plus the path it serves.
struct Handle {
    conn: Connection,
    /// False until `open_ready` replaces the placeholder connection.
    ready: bool,
}

/// Process-wide registry: one `Mutex<Handle>` per database path.
fn registry() -> &'static Mutex<HashMap<PathBuf, Arc<Mutex<Handle>>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<Handle>>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Run `f` against the single connection for `path`, opening it on first use.
///
/// `schema` is applied when the connection is created; every statement in it is
/// `CREATE ... IF NOT EXISTS`, so concurrent first-opens converge.
pub fn with_connection<T>(
    path: &Path,
    schema: &str,
    f: impl FnOnce(&mut Connection) -> Result<T, String>,
) -> Result<T, String> {
    let cell = {
        let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
        map.entry(path.to_path_buf())
            .or_insert_with(|| Arc::new(Mutex::new(Handle::placeholder())))
            .clone()
    };
    let mut handle = cell.lock().unwrap_or_else(|e| e.into_inner());
    if !handle.ready {
        handle.conn = open_ready(path, schema)?;
        handle.ready = true;
    }
    // `conn` is not stored for its path, only for its pages, so the path is not
    // retained here; the registry key already identifies it.
    f(&mut handle.conn)
}

/// Drop every cached connection. Used by tests and by an explicit store close.
pub fn close_all() {
    let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
    map.clear();
}

/// Open a connection bound to the memory VFS for `path`.
///
/// The on-disk file is read once into an [`Image`]; from then on every page
/// access is a slice copy and `xSync` writes the image back in place.
fn open_ready(path: &Path, schema: &str) -> Result<Connection, String> {
    let vfs = memvfs::install();
    let key = path.to_string_lossy().into_owned();
    let initial = match std::fs::read(path) {
        Ok(bytes) => Image::from_bytes(&bytes),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Image::default(),
        Err(err) => return Err(format!("{}: {err}", path.display())),
    };
    memvfs::bind(
        &key,
        initial,
        PersistTarget {
            path: path.to_path_buf(),
        },
    );

    let conn = Connection::open_with_flags_and_vfs(
        &key,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE,
        vfs,
    )
    .map_err(sql_error)?;

    // DELETE (not WAL): the rollback journal is a real file on disk, so a
    // crash mid-write-back can be rolled back; WAL would need two sidecars that
    // cannot live in the in-memory image.
    conn.pragma_update(None, "journal_mode", "DELETE")
        .map_err(sql_error)?;
    conn.pragma_update(None, "synchronous", "FULL")
        .map_err(sql_error)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(sql_error)?;
    conn.execute_batch(schema).map_err(sql_error)?;
    Ok(conn)
}

impl Handle {
    fn placeholder() -> Handle {
        // A not-yet-opened handle still needs a valid `Connection` slot; the
        // real one replaces it before any query runs.
        Handle {
            conn: Connection::open_in_memory().expect("in-memory connection"),
            ready: false,
        }
    }
}

/// Fsync a database file so committed pages survive a crash.
pub fn fsync_file(path: &Path) -> std::io::Result<()> {
    if let Ok(file) = std::fs::File::open(path) {
        file.sync_all()?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Session index
// ---------------------------------------------------------------------------

/// Session `index` rows, ordered by `first_seq`.
pub fn read_session_segments(db_path: &Path) -> Result<Vec<SegmentRow>, String> {
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    with_connection(db_path, SESSION_SCHEMA, |conn| {
        let mut stmt = conn
            .prepare(
                "SELECT name, first_seq, count, offset, size FROM \"index\" ORDER BY first_seq ASC",
            )
            .map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(SegmentRow {
                    name: row.get(0)?,
                    first_seq: row.get(1)?,
                    count: row.get(2)?,
                    offset: row.get(3)?,
                    size: row.get(4)?,
                    })
            })
            .map_err(sql_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(sql_error)?);
        }
        Ok(out)
    })
}

/// Read-path entry point: a missing index means "no committed segments".
pub fn read_segments_or_empty(db_path: &Path) -> Result<Vec<SegmentRow>, String> {
    read_session_segments(db_path)
}

/// Highest segment name (as an optional 4-digit index) recorded for `date`.
pub fn max_segment_index_for_date(rows: &[SegmentRow], date: &str) -> Option<(SegmentName, u32)> {
    let mut best: Option<(SegmentName, String)> = None;
    for row in rows {
        if let Some(parsed) = parse_segment_name(&row.name) {
            if parsed.date == *date.as_bytes() {
                // Compare by the raw name so a lexicographically larger 4-digit
                // index wins even if the index itself overflowed.
                let better = match &best {
                    Some((_, b_name)) => &row.name > b_name,
                    None => true,
                };
                if better {
                    best = Some((parsed, row.name.clone()));
                }
            }
        }
    }
    best.map(|(name, _)| (name, name.index + 1))
}

/// All `meta` entries as key/value pairs.
pub fn read_meta(db_path: &Path) -> Result<Vec<(String, String)>, String> {
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    with_connection(db_path, SESSION_SCHEMA, |conn| {
        let mut stmt = conn.prepare("SELECT key, value FROM meta").map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .map_err(sql_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(sql_error)?);
        }
        Ok(out)
    })
}

/// Look up a single `meta` value.
pub fn read_meta_value(db_path: &Path, key: &str) -> Result<Option<String>, String> {
    if !db_path.exists() {
        return Ok(None);
    }
    with_connection(db_path, SESSION_SCHEMA, |conn| {
        conn.query_row("SELECT value FROM meta WHERE key = ?1", params![key], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .map_err(sql_error)
    })
}

/// Create the session schema and write the initial header meta
/// (`next_seq = 0`, `revision = 0`).
pub fn init_session_db(db_path: &Path, meta: &[(String, String)]) -> Result<(), String> {
    with_connection(db_path, SESSION_SCHEMA, |conn| {
        let tx = conn.transaction().map_err(sql_error)?;
        write_meta(&tx, meta)?;
        tx.commit().map_err(sql_error)?;
        Ok(())
    })?;
    fsync_file(db_path).map_err(|e| e.to_string())
}

/// In one transaction: insert `rows` into the session index, overwrite
/// `meta_updates`, and commit.
///
/// The commit is the point where the memory VFS writes the image back (`xSync`
/// runs inside `commit`), so on return the rows are on disk.
pub fn commit_session_flush(
    db_path: &Path,
    rows: &[SegmentRow],
    meta_updates: &[(String, String)],
) -> Result<(), String> {
    with_connection(db_path, SESSION_SCHEMA, |conn| {
        let tx = conn.transaction().map_err(sql_error)?;
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO \"index\" (name, first_seq, count, offset, size) VALUES (?1, ?2, ?3, ?4, ?5)",
                )
                .map_err(sql_error)?;
            for row in rows {
                stmt.execute(params![
                    row.name,
                    row.first_seq,
                    row.count,
                    row.offset,
                    row.size
                ])
                .map_err(sql_error)?;
            }
        }
        write_meta(&tx, meta_updates)?;
        tx.commit().map_err(sql_error)?;
        Ok(())
    })
}

fn write_meta(tx: &Transaction<'_>, pairs: &[(String, String)]) -> Result<(), String> {
    let mut stmt = tx
        .prepare("INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value")
        .map_err(sql_error)?;
    for (key, value) in pairs {
        stmt.execute(params![key, value]).map_err(sql_error)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Attachments
// ---------------------------------------------------------------------------

/// One attachment `index` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentRow {
    pub hash: String,
    pub offset: u64,
    pub size: u64,
}

/// Ensure the attachment database exists (schema + `format_version`).
pub fn init_attachment_db(db_path: &Path) -> Result<(), String> {
    with_connection(db_path, ATTACHMENT_SCHEMA, |conn| write_format_version(conn))?;
    fsync_file(db_path).map_err(|e| e.to_string())
}

fn write_format_version(conn: &Connection) -> Result<(), String> {
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![META_FORMAT_VERSION, FORMAT_VERSION],
    )
    .map_err(sql_error)?;
    Ok(())
}

/// Look up an attachment by its content hash.
pub fn lookup_attachment(db_path: &Path, hash: &str) -> Result<Option<AttachmentRow>, String> {
    if !db_path.exists() {
        return Ok(None);
    }
    with_connection(db_path, ATTACHMENT_SCHEMA, |conn| {
        conn.query_row(
            "SELECT hash, offset, size FROM \"index\" WHERE hash = ?1",
            params![hash],
            |row| {
                Ok(AttachmentRow {
                    hash: row.get(0)?,
                    offset: row.get(1)?,
                    size: row.get(2)?,
                })
            },
        )
        .optional()
        .map_err(sql_error)
    })
}

/// Insert an attachment index row (after its tar entry has been fsynced).
pub fn insert_attachment(db_path: &Path, row: &AttachmentRow) -> Result<(), String> {
    with_connection(db_path, ATTACHMENT_SCHEMA, |conn| {
        conn.execute(
            "INSERT INTO \"index\" (hash, offset, size) VALUES (?1, ?2, ?3)",
            params![row.hash, row.offset, row.size],
        )
        .map_err(sql_error)?;
        write_format_version(conn)
    })
}
