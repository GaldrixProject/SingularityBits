//! Best-effort store lock.
//!
//! ## What this is, and what it is not
//!
//! Several dsh processes opening the SAME store is an **accident**, not a
//! supported mode. This lock exists to make that accident *visible* — it never
//! gates correctness. The storage format already keeps data sound under a
//! double writer:
//!
//! - segments are immutable and append-only, so a loser's partial segment can
//!   never corrupt a committed one;
//! - the index is committed AFTER the tar bytes are durable, so a segment that
//!   never reached the index is simply invisible to readers.
//!
//! Two consequences shape the design:
//!
//! 1. **Never refuse to start.** A stale lock on a NAS would otherwise brick a
//!    working setup. Conflicts are reported, not enforced.
//! 2. **Never trust the lock.** Network filesystems (CIFS with `nobrl`, NFS
//!    with mismatched server implementations) may silently grant `flock` to
//!    two clients. The heartbeat file is the honest signal; `flock` is a hint.
//!
//! ## File
//!
//! `<root>/store.lock` holds a small JSON record with the holder id, host, pid,
//! start time and heartbeat time. It is rewritten every heartbeat with
//! write-temp-then-rename, so a reader never observes a half-written record. A
//! record whose heartbeat is older than [`STALE_AFTER`] is treated as leftovers
//! from a dead holder.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Lock file name inside the store root.
pub const LOCK_FILE: &str = "store.lock";

/// A holder that has not refreshed for this long is considered gone.
pub const STALE_AFTER: Duration = Duration::from_secs(60);

/// How often the holder refreshes the heartbeat.
pub const HEARTBEAT_EVERY: Duration = Duration::from_secs(10);

/// Current on-disk format of the lock record.
pub const LOCK_FORMAT: u64 = 1;

/// What happened when this process tried to take the store lock.
#[derive(Debug, Clone, PartialEq)]
pub enum LockOutcome {
    /// This process holds the lock; the record names us.
    Acquired,
    /// Another holder appears to be alive. We continue anyway (best effort).
    Contended {
        /// Human-readable description of the other holder.
        holder: String,
    },
    /// The lock could not be written at all (read-only or exotic filesystem).
    /// The store remains usable; only the diagnostic signal is missing.
    Unavailable {
        /// Why the lock file could not be written.
        reason: String,
    },
}

/// The lock record written to disk.
#[derive(Debug, Clone, PartialEq)]
pub struct LockRecord {
    pub format: u64,
    pub holder_id: String,
    pub hostname: String,
    pub pid: u32,
    pub started_at: u64,
    pub heartbeat_at: u64,
}

impl LockRecord {
    /// Render the record as the on-disk JSON line.
    ///
    /// Hand-written rather than derived: the schema is five flat scalars plus
    /// timestamps, and keeping it explicit means a lock file stays readable
    /// even when opened by a diagnostic tool that knows nothing about the
    /// store.
    pub fn to_json(&self) -> String {
        format!(
            "{{\"format\":{},\"holderId\":\"{}\",\"hostname\":\"{}\",\"pid\":{},\"startedAt\":{},\"heartbeatAt\":{}}}",
            self.format,
            escape(&self.holder_id),
            escape(&self.hostname),
            self.pid,
            self.started_at,
            self.heartbeat_at
        )
    }

    /// Parse a record; `None` when the file is not a lock record.
    pub fn parse(text: &str) -> Option<LockRecord> {
        let value: serde_json::Value = serde_json::from_str(text.trim()).ok()?;
        Some(LockRecord {
            format: value.get("format")?.as_u64()?,
            holder_id: value.get("holderId")?.as_str()?.to_string(),
            hostname: value.get("hostname")?.as_str()?.to_string(),
            pid: value.get("pid")?.as_u64()? as u32,
            started_at: value.get("startedAt")?.as_u64()?,
            heartbeat_at: value.get("heartbeatAt")?.as_u64()?,
        })
    }

    /// Whether the holder has stopped refreshing.
    pub fn is_stale(&self, now: u64) -> bool {
        now.saturating_sub(self.heartbeat_at) > STALE_AFTER.as_secs()
    }

    /// A short description for diagnostics.
    pub fn describe(&self) -> String {
        format!(
            "pid {} on {} (holder {}, started {})",
            self.pid, self.hostname, self.holder_id, self.started_at
        )
    }
}

/// An open store lock. Dropping it releases the advisory flock and, when this
/// process still owns the file, removes the record.
#[derive(Debug)]
pub struct StoreLock {
    path: PathBuf,
    holder_id: String,
    /// Held for the process lifetime; dropping it releases the kernel lock.
    _file: Option<File>,
}

impl StoreLock {
    /// Try to take (or at least advertise) the store lock under `root`.
    ///
    /// Never fails: a lock that cannot be taken or written degrades to a
    /// reported outcome while the store keeps working.
    pub fn acquire(root: &Path, holder_id: String) -> (StoreLock, LockOutcome) {
        let path = root.join(LOCK_FILE);
        let now = now_secs();
        let record = LockRecord {
            format: LOCK_FORMAT,
            holder_id: holder_id.clone(),
            hostname: hostname(),
            pid: std::process::id(),
            started_at: now,
            heartbeat_at: now,
        };

        let file = match OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
        {
            Ok(file) => file,
            Err(error) => {
                return (
                    StoreLock { path, holder_id, _file: None },
                    LockOutcome::Unavailable { reason: error.to_string() },
                )
            }
        };

        // Record whoever was advertising before we overwrite the file. On a
        // network share `flock` may succeed for two clients at once, so this
        // read — not the lock result — is the real overlap signal.
        let previous = existing_holder(&path);
        let locked = advisory_lock(&file).unwrap_or(false);
        let contended = previous.filter(|r| r.holder_id != holder_id && !r.is_stale(now));

        let lock = StoreLock { path, holder_id, _file: Some(file) };
        let _ = locked;
        match lock.write_record(&record) {
            Ok(()) => {
                let outcome = match contended {
                    Some(other) => LockOutcome::Contended { holder: other.describe() },
                    None => LockOutcome::Acquired,
                };
                (lock, outcome)
            }
            Err(reason) => (lock, LockOutcome::Unavailable { reason }),
        }
    }

    /// Refresh the heartbeat in place (atomic replace).
    pub fn heartbeat(&self) -> Result<(), String> {
        let now = now_secs();
        let existing = existing_holder(&self.path);
        let record = LockRecord {
            format: LOCK_FORMAT,
            holder_id: self.holder_id.clone(),
            hostname: hostname(),
            pid: std::process::id(),
            started_at: existing.map(|r| r.started_at).unwrap_or(now),
            heartbeat_at: now,
        };
        self.write_record(&record)
    }

    /// Write the record via a temp file + rename so readers never see a torn
    /// write; a failed rename falls back to an in-place rewrite.
    fn write_record(&self, record: &LockRecord) -> Result<(), String> {
        let text = record.to_json();
        let tmp = self.path.with_extension(format!("lock.tmp{}", std::process::id()));
        let write_temp = || -> Result<(), String> {
            let mut file = File::create(&tmp).map_err(|e| e.to_string())?;
            file.write_all(text.as_bytes()).map_err(|e| e.to_string())?;
            file.write_all(b"\n").map_err(|e| e.to_string())?;
            file.sync_all().map_err(|e| e.to_string())?;
            Ok(())
        };
        if write_temp().is_ok() && fs::rename(&tmp, &self.path).is_ok() {
            return Ok(());
        }
        let _ = fs::remove_file(&tmp);
        // Some network filesystems reject rename over an open file; fall back
        // to rewriting the record in place.
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)
            .map_err(|e| e.to_string())?;
        file.write_all(text.as_bytes()).map_err(|e| e.to_string())?;
        file.write_all(b"\n").map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl Drop for StoreLock {
    fn drop(&mut self) {
        // Only remove the record if it still names this holder: a later
        // process may already have taken over.
        if let Some(record) = existing_holder(&self.path) {
            if record.holder_id == self.holder_id {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

/// Read the current lock record, if any.
pub fn existing_holder(path: &Path) -> Option<LockRecord> {
    let text = fs::read_to_string(path).ok()?;
    LockRecord::parse(&text)
}

/// Take a non-blocking exclusive advisory lock. `Ok(true)` when this process
/// now holds it, `Ok(false)` when somebody else does, `Err` when the platform
/// or filesystem does not support it.
#[cfg(unix)]
fn advisory_lock(file: &File) -> Result<bool, std::io::Error> {
    use std::os::unix::io::AsRawFd;

    // LOCK_EX | LOCK_NB, spelled out to avoid a libc dependency.
    const LOCK_EX: i32 = 2;
    const LOCK_NB: i32 = 4;
    extern "C" {
        fn flock(fd: i32, operation: i32) -> i32;
    }
    // SAFETY: `file` owns a valid descriptor for the duration of the call.
    let rc = unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) };
    if rc == 0 {
        return Ok(true);
    }
    // Every failure mode degrades the same way for our purpose: the advisory
    // lock did not tell us anything, so the heartbeat record decides.
    //   EWOULDBLOCK/EAGAIN (11) - another process holds it
    //   ENOTSUP/EOPNOTSUPP (95), ENOLCK (37) - the filesystem cannot lock
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        _ => Ok(false),
    }
}

#[cfg(not(unix))]
fn advisory_lock(_file: &File) -> Result<bool, std::io::Error> {
    Ok(true)
}

/// Seconds since the unix epoch.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The machine name, used to tell a local conflict from a cross-host one.
pub fn hostname() -> String {
    fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "unknown".into())
}

/// Escape the characters that could break the flat JSON record.
fn escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ssb-lock-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    #[test]
    fn record_round_trips() {
        let record = LockRecord {
            format: LOCK_FORMAT,
            holder_id: "abc-123".into(),
            hostname: "host".into(),
            pid: 42,
            started_at: 1000,
            heartbeat_at: 1010,
        };
        let parsed = LockRecord::parse(&record.to_json()).expect("parses");
        assert_eq!(parsed, record);
    }

    #[test]
    fn stale_detection_uses_the_heartbeat() {
        let record = LockRecord {
            format: LOCK_FORMAT,
            holder_id: "h".into(),
            hostname: "h".into(),
            pid: 1,
            started_at: 0,
            heartbeat_at: 1000,
        };
        assert!(!record.is_stale(1000 + 59));
        assert!(record.is_stale(1000 + 61));
    }

    #[test]
    fn acquire_writes_a_record_and_heartbeat_refreshes_it() {
        let dir = temp_dir("acquire");
        let (lock, outcome) = StoreLock::acquire(&dir, "me".into());
        assert!(!matches!(outcome, LockOutcome::Contended { .. }), "{outcome:?}");
        lock.heartbeat().expect("heartbeat");
        let stored = existing_holder(&dir.join(LOCK_FILE)).expect("record");
        assert_eq!(stored.holder_id, "me");
        assert_eq!(stored.pid, std::process::id());
        drop(lock);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_live_foreign_record_reads_as_contended() {
        let dir = temp_dir("contended");
        let foreign = LockRecord {
            format: LOCK_FORMAT,
            holder_id: "other".into(),
            hostname: "elsewhere".into(),
            pid: 999,
            started_at: now_secs(),
            heartbeat_at: now_secs(),
        };
        fs::write(dir.join(LOCK_FILE), foreign.to_json()).expect("seed");
        // Best effort: contention is REPORTED, never enforced.
        let (lock, outcome) = StoreLock::acquire(&dir, "me".into());
        assert!(matches!(outcome, LockOutcome::Contended { .. }), "{outcome:?}");
        drop(lock);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_stale_record_does_not_count_as_contention() {
        let dir = temp_dir("stale");
        let stale = LockRecord {
            format: LOCK_FORMAT,
            holder_id: "gone".into(),
            hostname: "elsewhere".into(),
            pid: 999,
            started_at: 1000,
            heartbeat_at: 1000,
        };
        fs::write(dir.join(LOCK_FILE), stale.to_json()).expect("seed");
        let (lock, outcome) = StoreLock::acquire(&dir, "me".into());
        assert!(!matches!(outcome, LockOutcome::Contended { .. }), "{outcome:?}");
        drop(lock);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn drop_removes_only_own_record() {
        let dir = temp_dir("own");
        let (lock, _) = StoreLock::acquire(&dir, "me".into());
        drop(lock);
        assert!(existing_holder(&dir.join(LOCK_FILE)).is_none());
        let _ = fs::remove_dir_all(&dir);
    }
}
