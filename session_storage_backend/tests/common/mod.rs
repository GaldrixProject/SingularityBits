//! Shared helpers for the backend integration tests (the task's scenarios 1-7).
//!
//! Every store lives under `std::env::temp_dir()` (never in the workspace) and
//! is removed again when the guard is dropped.

#![allow(dead_code)]

use std::ffi::OsStr;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use session_storage::types::{
    default_header, JsonValue, SessionEvent, SessionHeader, SessionId, SessionSeq,
};
use session_storage_backend::SessionStore;

// ---------------------------------------------------------------------------
// minimal single-threaded executor
//
// session_storage has no async runtime of its own and every backend method is
// a plain `async fn` that performs no asynchronous waiting, so the tests drive
// them with a no-op-waker executor instead of adding tokio to the deps.
// ---------------------------------------------------------------------------

fn noop_raw_waker() -> RawWaker {
    fn clone(_: *const ()) -> RawWaker {
        noop_raw_waker()
    }
    fn noop(_: *const ()) {}
    const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
    RawWaker::new(std::ptr::null(), &VTABLE)
}

/// Drive `future` to completion on the current thread.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let waker = unsafe { Waker::from_raw(noop_raw_waker()) };
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

// ---------------------------------------------------------------------------
// temp store
// ---------------------------------------------------------------------------

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A unique temp directory that removes itself on drop.
pub struct TempStore {
    pub path: PathBuf,
}

impl TempStore {
    pub fn new(tag: &str) -> Self {
        let unique = format!(
            "ssb-it-{tag}-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&path).unwrap();
        TempStore { path }
    }

    pub fn store(&self) -> SessionStore {
        SessionStore::open(&self.path)
    }

    pub fn session_dir(&self, id: &str) -> PathBuf {
        self.path
            .join("session")
            .join(session_storage::layout::encode_segment(id))
    }

    pub fn history_tar(&self, id: &str) -> PathBuf {
        self.session_dir(id).join("history.tar")
    }

    pub fn index_db(&self, id: &str) -> PathBuf {
        self.session_dir(id).join("index.sqlite3")
    }

    pub fn data_tar(&self) -> PathBuf {
        self.path.join("attachment").join("data.tar")
    }

    pub fn attachment_db(&self) -> PathBuf {
        self.path.join("attachment").join("index.sqlite3")
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

// ---------------------------------------------------------------------------
// fixtures
// ---------------------------------------------------------------------------

/// A header with a fixed timestamp and optional cwd.
pub fn header(id: &str, cwd: Option<&str>) -> SessionHeader {
    let mut h = default_header(SessionId(id.into()), 1_700_000_000);
    h.cwd = cwd.map(str::to_string);
    h
}

/// A JSON payload that exercises every `JsonValue` variant and key order.
pub fn payload(i: u64) -> JsonValue {
    JsonValue::Object(vec![
        ("zeta".into(), JsonValue::Int(i as i64)),
        (
            "nested".into(),
            JsonValue::Array(vec![
                JsonValue::Null,
                JsonValue::Bool(i % 2 == 0),
                JsonValue::Float(0.125 * i as f64),
                JsonValue::String(format!("h\u{e9}llo \"q\" \u{4e16}\u{754c} #{i}")),
                JsonValue::Object(vec![
                    ("b".into(), JsonValue::Int(-1)),
                    ("a".into(), JsonValue::Int(i64::MAX)),
                ]),
            ]),
        ),
        ("alpha".into(), JsonValue::String(String::new())),
    ])
}

/// The `i`-th event of a session log (`seq = i`); the optional surface fields
/// are present on every third event.
pub fn event(i: u64) -> SessionEvent {
    SessionEvent {
        event_type: if i % 2 == 0 { "message" } else { "tool" }.to_string(),
        seq: SessionSeq(i),
        time: 1_700_000_000 + i,
        data: payload(i),
        surface_op: if i % 3 == 0 {
            Some(session_storage::JsonValue::String("project".to_string()))
        } else {
            None
        },
        source_event_seqs: if i % 3 == 0 {
            Some(vec![SessionSeq(i.saturating_sub(1)), SessionSeq(i)])
        } else {
            None
        },
        ignorable: i % 5 == 0,
    }
}

/// `count` consecutive events starting at `start`.
pub fn events(start: u64, count: u64) -> Vec<SessionEvent> {
    (start..start + count).map(event).collect()
}

// ---------------------------------------------------------------------------
// external verification helpers (system tar / python3 sqlite3)
// ---------------------------------------------------------------------------

/// Run `python3 -c SCRIPT args...`, assert success and return stdout.
pub fn python<S: AsRef<OsStr>>(script: &str, args: &[S]) -> String {
    let output = std::process::Command::new("python3")
        .arg("-c")
        .arg(script)
        .args(args)
        .output()
        .expect("python3 must be available");
    assert!(
        output.status.success(),
        "python3 failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// Raw `tar -tvf` output.
pub fn tar_listing(archive: &Path) -> String {
    let output = std::process::Command::new("tar")
        .arg("-tvf")
        .arg(archive)
        .output()
        .expect("system tar must be available");
    assert!(
        output.status.success(),
        "tar -tvf failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// Entry names listed by the system `tar` (last field of `tar -tvf`).
pub fn tar_entry_names(archive: &Path) -> Vec<String> {
    tar_listing(archive)
        .lines()
        .filter_map(|line| line.split_whitespace().last().map(str::to_string))
        .collect()
}

// The query selects the canonical column names (both schemas expose
// `offset`/`size`; the attachment table's hash is aliased to `name`).
const SQL_SCRIPT: &str = "import sqlite3,sys,csv\nc=sqlite3.connect(sys.argv[1])\nw=csv.writer(sys.stdout)\nfor r in c.execute(sys.argv[2]): w.writerow(['' if v is None else v for v in r])";

/// Rows of a query run through Python's sqlite3 module (independent of the
/// backend code).
pub fn sqlite_rows(db: &Path, query: &str) -> Vec<Vec<String>> {
    python(SQL_SCRIPT, &[db.as_os_str(), OsStr::new(query)])
        .lines()
        .map(|line| line.split(',').map(str::to_string).collect())
        .collect()
}

/// `(name, first_seq, count, offset, size)` rows of a session index, by
/// `first_seq`.
pub fn sqlite_index_rows(db: &Path) -> Vec<(String, i64, i64, i64, i64)> {
    // Session index: (name, first_seq, count, offset, size).
    sqlite_rows(
        db,
        "select name, first_seq, count, offset, size from \"index\" order by first_seq",
    )
    .into_iter()
    .map(|r| {
        assert_eq!(r.len(), 5, "row {r:?}");
        (
            r[0].clone(),
            r[1].parse().unwrap(),
            r[2].parse().unwrap(),
            r[3].parse().unwrap(),
            r[4].parse().unwrap(),
        )
    })
    .collect()
}

/// `(hash, offset, size)` rows of the attachment index.
pub fn sqlite_attachment_rows(db: &Path) -> Vec<(String, i64, i64)> {
    sqlite_rows(db, "select hash, offset, size from \"index\" order by hash")
        .into_iter()
        .map(|r| {
            assert_eq!(r.len(), 3, "row {r:?}");
            (r[0].clone(), r[1].parse().unwrap(), r[2].parse().unwrap())
        })
        .collect()
}

/// `(key, value)` rows of a `meta` table.
pub fn sqlite_meta(db: &Path) -> Vec<(String, String)> {
    sqlite_rows(db, "select key,value from meta order by key")
        .into_iter()
        .map(|r| {
            assert_eq!(r.len(), 2, "row {r:?}");
            (r[0].clone(), r[1].clone())
        })
        .collect()
}

/// SHA-256 hex digest of a file, computed by Python.
pub fn python_sha256(path: &Path) -> String {
    python(
        "import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())",
        &[path.as_os_str()],
    )
    .trim()
    .to_string()
}
