//! The per-workspace store registry: `<DSH_HOME>/storages/ssb-workspaces.json`.
//!
//! ## Why a manifest and not a scan
//!
//! Each workspace owns its store root (`<cwd>/.singularity/store/v1`), so the
//! list of roots cannot live inside any one of them. It lives in this
//! self-maintained manifest next to dsh's own `storages/workspace.json`:
//!
//! ```json
//! {"format":1,"workspaces":{"/abs/project":{"store":"/abs/project/.singularity/store/v1","addedAt":1700000000}}}
//! ```
//!
//! - **Keys are canonical absolute workspace paths.** A relative or
//!   non-existent cwd is stored as given (normalized lexically); callers pass
//!   canonical paths, so symlinked spellings of one directory collapse to one
//!   entry.
//! - **`store` is derived, not configured**: always
//!   `<workspace>/.singularity/store/v1`. Keeping it recorded makes a moved or
//!   hand-edited root visible instead of silently searching the wrong place.
//! - **Only registered workspaces exist.** Nothing ever scans the filesystem
//!   for stray `.singularity` directories: a workspace becomes visible when a
//!   session is created in it (registration) or when a user adds it
//!   ([`WorkspaceManifest::add_registered`]).
//!
//! ## Writes
//!
//! Every mutation is read-modify-write of the whole file, serialized inside the
//! process by a mutex and across processes by a best-effort advisory `flock`
//! (the same mechanism as the store lock: a lost update from a second writer
//! is accepted, never a corrupt file). The new content is written to a temp
//! file, fsynced, and renamed over the old one, so a reader (or a crash) sees
//! either the whole old file or the whole new one.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Component, Path, PathBuf};

use serde_json::{json, Map, Value};

use crate::lock;

/// Current on-disk manifest format.
pub const MANIFEST_FORMAT: u64 = 1;

/// Path of the store root inside one workspace (relative to the workspace).
pub const WORKSPACE_STORE_RELATIVE: &[&str] = &[".singularity", "store", "v1"];

/// Lock file guarding manifest updates, next to the manifest itself.
const MANIFEST_LOCK_FILE: &str = "ssb-workspaces.lock";

/// One registered workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceEntry {
    /// Canonical absolute workspace path (the manifest key).
    pub path: PathBuf,
    /// That workspace's store root (`<path>/.singularity/store/v1`).
    pub store: PathBuf,
    /// Unix seconds when the workspace was registered.
    pub added_at: u64,
}

/// `<DSH_HOME>/storages` (`DSH_HOME` env, else `~/.dsh`).
pub fn storages_dir() -> PathBuf {
    let home = std::env::var_os("DSH_HOME")
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
        .or_else(default_dsh_home)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join("storages")
}

/// `~/.dsh` from `HOME` / `USERPROFILE`.
fn default_dsh_home() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|home| PathBuf::from(home).join(".dsh"))
}

/// `<DSH_HOME>/storages/ssb-workspaces.json`.
pub fn default_manifest_path() -> PathBuf {
    storages_dir().join("ssb-workspaces.json")
}

/// The store root of one workspace: `<workspace>/.singularity/store/v1`.
pub fn workspace_store_root(workspace: &Path) -> PathBuf {
    WORKSPACE_STORE_RELATIVE
        .iter()
        .fold(workspace.to_path_buf(), |acc, part| acc.join(part))
}

/// Lexically normalize an absolute path (`.`/`..`/duplicate separators).
///
/// No filesystem access, so it also works for a cwd that no longer exists.
/// A relative path is resolved against the process cwd; if that is
/// unavailable the path is returned as is.
pub fn normalize_path(path: impl AsRef<Path>) -> PathBuf {
    let path = path.as_ref();
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(path),
            Err(_) => path.to_path_buf(),
        }
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from("/")
    } else {
        out
    }
}

/// Resolve the workspace a session belongs to: the header cwd when present,
/// else the process cwd.
pub fn resolve_workspace(cwd: Option<&str>) -> PathBuf {
    let raw = match cwd {
        Some(cwd) if !cwd.is_empty() => PathBuf::from(cwd),
        _ => std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
    };
    // Prefer the on-disk identity (symlinks resolved) so two spellings of one
    // directory share a store; fall back to the lexical form when the directory
    // cannot be resolved (missing cwd, permission denied, network hiccup).
    fs::canonicalize(&raw)
        .map(normalize_path)
        .unwrap_or_else(|_| normalize_path(raw))
}

/// The workspace registry file.
#[derive(Clone, Debug)]
pub struct WorkspaceManifest {
    path: PathBuf,
}

impl Default for WorkspaceManifest {
    fn default() -> Self {
        WorkspaceManifest::at(default_manifest_path())
    }
}

impl WorkspaceManifest {
    /// A manifest at an explicit path (tests, `DSH_HOME` overrides).
    pub fn at(path: impl Into<PathBuf>) -> Self {
        WorkspaceManifest { path: path.into() }
    }

    /// Where the manifest is stored.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Every registered workspace, ordered by path.
    ///
    /// A missing file is an empty registry. A corrupt file is reported, not
    /// silently replaced: overwriting it would destroy roots a user added.
    pub fn entries(&self) -> Result<Vec<WorkspaceEntry>, String> {
        self.load_entries()
    }

    /// Register `workspace` (idempotent). Returns `true` when it was added.
    pub fn register(&self, workspace: impl AsRef<Path>) -> Result<bool, String> {
        let path = normalize_path(workspace.as_ref());
        self.mutate(&path, true)
    }

    /// Register `workspace` (idempotent), recording `store` explicitly.
    ///
    /// The default [`WorkspaceManifest::register`] derives the store as
    /// `<workspace>/.singularity/store/v1`, which is right for a live
    /// workspace. A migrated or relocated workspace keeps the same identity
    /// (`header.cwd` still names the original directory) while its store lives
    /// somewhere else, so the two must be recorded independently.
    pub fn register_with_store(
        &self,
        workspace: impl AsRef<Path>,
        store: impl AsRef<Path>,
    ) -> Result<bool, String> {
        let key = normalize_path(workspace.as_ref());
        let store_path = normalize_path(store.as_ref());
        self.with_file_lock(|| {
            let (mut doc, created_at) = self.read_document()?;
            let k = key.to_string_lossy().to_string();
            let wanted = store_path.to_string_lossy().to_string();
            let changed = match doc.get(&k) {
                Some(existing) if existing.get("store").and_then(|v| v.as_str()) == Some(&wanted) => false,
                _ => {
                    doc.insert(
                        k,
                        json!({ "store": wanted, "addedAt": lock::now_secs() }),
                    );
                    true
                }
            };
            if changed {
                self.write_document(&doc, created_at)?;
            }
            Ok(changed)
        })
    }
    /// Add a workspace the user knows about, even if no session was created
    /// there yet. Same effect as [`WorkspaceManifest::register`]; spelled
    /// separately because callers mean different things.
    pub fn add_registered(&self, workspace: impl AsRef<Path>) -> Result<bool, String> {
        self.register(workspace)
    }

    /// Remove `workspace` from the registry.
    pub fn remove(&self, workspace: impl AsRef<Path>) -> Result<bool, String> {
        let path = normalize_path(workspace.as_ref());
        self.mutate(&path, false)
    }

    /// Drop every entry whose store root no longer exists; returns the removed
    /// workspace paths.
    pub fn prune_missing(&self) -> Result<Vec<PathBuf>, String> {
        let gone: Vec<PathBuf> = self
            .entries()?
            .into_iter()
            .filter(|entry| !entry.store.is_dir())
            .map(|entry| entry.path)
            .collect();
        if gone.is_empty() {
            return Ok(gone);
        }
        // Re-read under the cross-process lock: a concurrent process may have
        // registered a workspace in the meantime and must not lose it.
        self.with_file_lock(|| {
            let (mut doc, created_at) = self.read_document()?;
            let before = doc.len();
            doc.retain(|_, entry| {
                entry
                    .get("store")
                    .and_then(Value::as_str)
                    .map(|store| Path::new(store).is_dir())
                    .unwrap_or(false)
            });
            let changed = doc.len() != before;
            if changed {
                self.write_document(&doc, created_at)?;
            }
            let mut removed = Vec::new();
            for path in gone {
                if !doc.contains_key(path.to_string_lossy().as_ref()) {
                    removed.push(path);
                }
            }
            Ok(removed)
        })
    }

    // -- internals ---------------------------------------------------------

    fn mutate(&self, workspace: &Path, add: bool) -> Result<bool, String> {
        self.with_file_lock(|| {
            let (mut doc, created_at) = self.read_document()?;
            let key = workspace.to_string_lossy().to_string();
            let changed = if add {
                if doc.contains_key(&key) {
                    false
                } else {
                    doc.insert(
                        key,
                        json!({
                            "store": workspace_store_root(workspace).to_string_lossy(),
                            "addedAt": lock::now_secs(),
                        }),
                    );
                    true
                }
            } else {
                doc.remove(&key).is_some()
            };
            if changed {
                self.write_document(&doc, created_at)?;
            }
            Ok(changed)
        })
    }

    fn load_entries(&self) -> Result<Vec<WorkspaceEntry>, String> {
        let (doc, _) = self.read_document()?;
        let mut entries = Vec::with_capacity(doc.len());
        for (path, entry) in doc {
            let store = entry
                .get("store")
                .and_then(Value::as_str)
                .map(PathBuf::from)
                .unwrap_or_else(|| workspace_store_root(Path::new(&path)));
            let added_at = entry.get("addedAt").and_then(Value::as_u64).unwrap_or(0);
            entries.push(WorkspaceEntry {
                path: PathBuf::from(path),
                store,
                added_at,
            });
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(entries)
    }

    /// Read the workspace map plus the document-level `createdAt`.
    fn read_document(&self) -> Result<(Map<String, Value>, Option<u64>), String> {
        let text = match fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok((Map::new(), None))
            }
            Err(error) => return Err(format!("{}: {error}", self.path.display())),
        };
        if text.trim().is_empty() {
            return Ok((Map::new(), None));
        }
        let value: Value = serde_json::from_str(&text)
            .map_err(|error| format!("{}: not valid JSON: {error}", self.path.display()))?;
        let object = value
            .as_object()
            .ok_or_else(|| format!("{}: manifest is not a JSON object", self.path.display()))?;
        if let Some(format) = object.get("format").and_then(Value::as_u64) {
            if format > MANIFEST_FORMAT {
                return Err(format!(
                    "{}: manifest format {format} is newer than this build ({MANIFEST_FORMAT})",
                    self.path.display()
                ));
            }
        }
        let created_at = object.get("createdAt").and_then(Value::as_u64);
        let workspaces = match object.get("workspaces") {
            None | Some(Value::Null) => Map::new(),
            Some(Value::Object(map)) => map.clone(),
            Some(_) => {
                return Err(format!(
                    "{}: 'workspaces' must be a JSON object",
                    self.path.display()
                ))
            }
        };
        Ok((workspaces, created_at))
    }

    /// Serialize a document and replace the manifest atomically.
    ///
    /// Field order is stable (`format`, `createdAt`, `workspaces`; each entry
    /// `store` then `addedAt`, workspaces sorted by path) so the file diffs
    /// cleanly by hand.
    fn write_document(
        &self,
        doc: &Map<String, Value>,
        created_at: Option<u64>,
    ) -> Result<(), String> {
        let dir = self.path.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;

        let mut workspaces = Map::new();
        let mut keys: Vec<&String> = doc.keys().collect();
        keys.sort();
        for key in keys {
            let entry = doc.get(key).and_then(Value::as_object);
            let store = entry
                .and_then(|e| e.get("store"))
                .cloned()
                .unwrap_or_else(|| {
                    Value::String(
                        workspace_store_root(Path::new(key))
                            .to_string_lossy()
                            .to_string(),
                    )
                });
            let added_at = entry
                .and_then(|e| e.get("addedAt"))
                .cloned()
                .unwrap_or_else(|| Value::from(lock::now_secs()));
            workspaces.insert(key.clone(), json!({ "store": store, "addedAt": added_at }));
        }
        let mut root = Map::new();
        root.insert("format".into(), Value::from(MANIFEST_FORMAT));
        root.insert(
            "createdAt".into(),
            Value::from(created_at.unwrap_or_else(lock::now_secs)),
        );
        root.insert("workspaces".into(), Value::Object(workspaces));
        let text = serde_json::to_string_pretty(&Value::Object(root))
            .map_err(|e| format!("manifest encode: {e}"))?;

        let tmp = dir.join(format!(
            ".ssb-workspaces.{}.{}.tmp",
            std::process::id(),
            lock::now_secs()
        ));
        let write = || -> std::io::Result<()> {
            let mut file = File::create(&tmp)?;
            file.write_all(text.as_bytes())?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            Ok(())
        };
        if let Err(error) = write() {
            let _ = fs::remove_file(&tmp);
            return Err(format!("{}: {error}", tmp.display()));
        }
        if let Err(error) = fs::rename(&tmp, &self.path) {
            let _ = fs::remove_file(&tmp);
            return Err(format!("{}: {error}", self.path.display()));
        }
        Ok(())
    }

    /// Run `f` holding the manifest lock, in-process and across processes.
    ///
    /// Never blocks on a foreign holder: the format tolerates a lost update,
    /// so the lock only narrows the window (an in-process mutex closes it
    /// completely for this process).
    fn with_file_lock<T>(&self, f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
        static IN_PROCESS: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        let mutex = IN_PROCESS.get_or_init(|| std::sync::Mutex::new(()));
        let _guard = mutex.lock().unwrap_or_else(|e| e.into_inner());

        let dir = self.path.parent().unwrap_or_else(|| Path::new("."));
        let _ = fs::create_dir_all(dir);
        let lock_path = dir.join(MANIFEST_LOCK_FILE);
        let _file_lock = File::options()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .ok()
            .map(AdvisoryLock::acquire);
        f()
    }
}

/// Owner of a best-effort `flock`ed manifest lock file; dropping it releases
/// the kernel lock. The file itself stays (it carries no state).
struct AdvisoryLock {
    _file: File,
}

impl AdvisoryLock {
    #[cfg(unix)]
    fn acquire(file: File) -> Self {
        use std::os::unix::io::AsRawFd;
        const LOCK_EX: i32 = 2;
        const LOCK_NB: i32 = 4;
        extern "C" {
            fn flock(fd: i32, operation: i32) -> i32;
        }
        // SAFETY: `file` owns a valid descriptor for the duration of the call.
        let _ = unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) };
        AdvisoryLock { _file: file }
    }

    #[cfg(not(unix))]
    fn acquire(file: File) -> Self {
        AdvisoryLock { _file: file }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ssb-manifest-{tag}-{}-{}",
            std::process::id(),
            lock::now_secs()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    #[test]
    fn register_is_idempotent_and_derives_the_store_root() {
        let dir = temp_dir("register");
        let manifest = WorkspaceManifest::at(dir.join("storages/ssb-workspaces.json"));
        let ws = dir.join("project");
        fs::create_dir_all(&ws).unwrap();
        assert!(manifest.register(&ws).unwrap());
        assert!(!manifest.register(&ws).unwrap());
        let entries = manifest.entries().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].store, ws.join(".singularity/store/v1"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn writes_are_atomic_and_leave_no_temp_files() {
        let dir = temp_dir("atomic");
        let manifest = WorkspaceManifest::at(dir.join("ssb-workspaces.json"));
        for i in 0..3 {
            let ws = dir.join(format!("ws{i}"));
            fs::create_dir_all(&ws).unwrap();
            manifest.register(&ws).unwrap();
        }
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|name| name.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        let text = fs::read_to_string(manifest.path()).unwrap();
        let parsed: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["format"], json!(1));
        assert_eq!(parsed["workspaces"].as_object().unwrap().len(), 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_corrupt_manifest_is_reported_not_overwritten() {
        let dir = temp_dir("corrupt");
        let path = dir.join("ssb-workspaces.json");
        fs::write(&path, "{not json").unwrap();
        let manifest = WorkspaceManifest::at(&path);
        assert!(manifest.entries().is_err());
        assert!(manifest.register(dir.join("ws")).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "{not json");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_drops_entries_whose_root_disappeared() {
        let dir = temp_dir("prune");
        let manifest = WorkspaceManifest::at(dir.join("ssb-workspaces.json"));
        let kept = dir.join("kept");
        let gone = dir.join("gone");
        manifest.register(&kept).unwrap();
        manifest.register(&gone).unwrap();
        fs::create_dir_all(workspace_store_root(&kept)).unwrap();
        let removed = manifest.prune_missing().unwrap();
        assert_eq!(removed, vec![gone.clone()]);
        let entries = manifest.entries().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, normalize_path(&kept));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn normalize_collapses_dots() {
        assert_eq!(normalize_path("/a/./b/../c"), PathBuf::from("/a/c"));
        assert_eq!(normalize_path("/"), PathBuf::from("/"));
    }
}
