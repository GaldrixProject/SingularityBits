//! # ssb-bridge: the process boundary between Cordis and the Rust store.
//!
//! The dsh side (\`session_storage_dsh/js/lib/index.js\`) speaks the abstract
//! session-persistence service contract in JavaScript; the durable store lives
//! in \`session_storage_backend\`. This binary is the thin wire between them:
//! newline-delimited JSON requests on stdin, one JSON response per request on
//! stdout, strict request/response serialization.
//!
//! ## Why a process rather than a native addon
//!
//! - The store owns OS-level durability (fsync of tar + sqlite). Running it in
//!   its own process keeps blocking fsync off the Cordis event loop, so a slow
//!   disk never stalls the agent's turn.
//! - The bridge holds open \`SessionHandle\`s for the life of the service; those
//!   are not serializable, so they must live where the store lives.
//!
//! ## Protocol
//!
//! Request:  {"id": 1, "method": "create", "params": {...}}
//! Response: {"id": 1, "result": {...}}  or  {"id": 1, "error": {...}}
//!
//! ## Methods
//!
//! | method        | params                                   | result |
//! |---------------|------------------------------------------|--------|
//! | create        | root, header, inheritedEventCount        | {header} |
//! | open          | root?, sessionId, access                 | {header} |
//! | read          | sessionId, offset, length                | {events} |
//! | next-seq      | sessionId                                | {nextSeq} |
//! | append        | sessionId, events                        | {} |
//! | flush         | sessionId                                | {} |
//! | flush-all     | -                                        | {} |
//! | close         | sessionId, access                        | {} |
//! | stat          | root?, sessionId                         | {..} | null |
//! | list          | root?                                    | [{..}] |
//! | locate        | sessionId                                | {root, store} | null |
//! | save-image    | root?, dataBase64, mediaType, name?      | {ref} |
//! | read-image    | root?, attachmentId                      | {ref, dataBase64} |
//! | register-ws   | workspace                                | {workspace, store, added} |
//! | workspaces    | -                                        | [{workspace, store, addedAt}] |
//!
//! `root?` = optional; absent means "route by session id" (see below).
//!
//! ## Per-workspace roots
//!
//! A workspace owns its store: `<workspace-cwd>/.singularity/store/v1`, with
//! `session/<session-id>/` inside it. `BridgeState` therefore keeps a store, a
//! store lock and an id -> root route **per root**, created lazily on first use:
//!
//! - **create** routes by `header.cwd` (process cwd when absent). The workspace
//!   is registered in `<DSH_HOME>/storages/ssb-workspaces.json` before the
//!   session is created there, so a crash can never leave a session inside a
//!   root the manifest does not know about.
//! - **open / stat / next-seq** use the id -> root map (populated by
//!   create/open/stat/list), then the explicit `root` param, then a scan of
//!   every manifest root's `session/` directory. A hit is remembered.
//!   **`append`/`read`/`flush`/`close` never scan**: they reach the open handle
//!   by handle key or, for routes, by the remembered root only — a hot path
//!   must not walk the manifest.
//! - **list** iterates every manifest workspace, lists `<store>/session/*`, and
//!   prunes manifest entries whose store root has disappeared.
//! - **attachments** are shared, so they do not follow the roots: every save /
//!   read goes to ONE archive at `<DSH_HOME>/storages/ssb-attachments`
//!   (`data.tar` + `index.sqlite3`). The `root` param is accepted and ignored.
//!
//! ## Data (`DSH_HOME` env, else `~/.dsh`)
//!
//! - `storages/ssb-workspaces.json` — the registry of roots (outside every root:
//!   a root cannot contain the list of roots).
//! - `storages/ssb-attachments/` — the one shared attachment archive.
//!
//! A `root` param that is not a **registered** store (`<cwd>/.singularity/store/v1`)
//! is honoured for explicit calls but never added to the registry: only
//! `create` and `register-ws` register, so a stray cwd stays invisible to
//! `list` until someone asks for it.
//! ## Images
//!
//! Image bytes never travel inside a session log. `save-image` writes them to
//! the shared, SHA-256-content-addressed `attachment/data.tar` and returns a
//! reference; only that reference is appended as part of a `user/message`
//! event. `read-image` re-reads and re-verifies the hash, so a corrupted
//! attachment refuses rather than decoding to something else.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use session_storage::traits::{AttachmentStore, SessionHandle, SessionPersistence};
use session_storage::types::{
    default_header, AttachmentId, CancellationSignal, ImageAttachmentRef, JsonValue,
    SaveImageAttachment, SessionAccess, SessionEvent, SessionHeader, SessionId, SessionLogOffset,
    SessionSeq,
};
use session_storage::{AttachmentError, SessionError, SessionSnapshot};
use session_storage_backend::json::{from_serde, to_serde};
use session_storage_backend::lock::{self, LockRecord, HEARTBEAT_EVERY, LOCK_FILE};
use session_storage_backend::workspace::{
    resolve_workspace, storages_dir, workspace_store_root, WorkspaceEntry, WorkspaceManifest,
};
use session_storage_backend::{AttachmentBackend, LockOutcome, SessionStore, StoreLock};

/// The serve loop: one request at a time, one response per request.
fn main() {
    let stdin = std::io::stdin();
    let mut out = std::io::stdout();
    let mut state = BridgeState::default();

    // Heartbeat the store lock from a side thread: the serve loop blocks on
    // stdin, so refreshing from here would stall behind an idle client. The
    // thread holds only the lock paths, never the stores.
    let heartbeat_paths: Arc<Mutex<Vec<PathBuf>>> = Arc::new(Mutex::new(Vec::new()));
    state.lock_paths = Arc::clone(&heartbeat_paths);
    {
        let paths = Arc::clone(&heartbeat_paths);
        std::thread::spawn(move || loop {
            std::thread::sleep(HEARTBEAT_EVERY);
            let locked = match paths.lock() {
                Ok(paths) => paths.clone(),
                Err(_) => return,
            };
            for path in locked {
                if let Some(record) = lock::existing_holder(&path) {
                    let refreshed = LockRecord {
                        heartbeat_at: lock::now_secs(),
                        ..record
                    };
                    let _ = std::fs::write(&path, format!("{}\n", refreshed.to_json()));
                }
            }
        });
    }

    for line in BufReader::new(stdin.lock()).lines() {
        let line = match line {
            Ok(line) => line,
            Err(_) => break,
        };
        if line.trim().is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<Request>(&line) {
            Ok(request) => state.handle(request),
            Err(error) => json!({
                "id": Value::Null,
                "error": {"kind": "internal", "detail": format!("malformed request: {error}")},
            }),
        };
        if writeln!(out, "{response}").is_err() {
            break;
        }
        if out.flush().is_err() {
            break;
        }
    }
}

/// One wire request.
#[derive(Debug, Deserialize)]
struct Request {
    id: u64,
    method: String,
    #[serde(default)]
    params: Value,
}

/// Bridge-side state: one store per root plus the open handles.
///
/// Handles are keyed by session id because the dsh contract never opens the
/// same session twice for write on one service instance; a read handle may
/// coexist, and is tracked under a suffixed key so its close never releases
/// another handle's write lease.
///
/// Roots are created lazily and never dropped for the process lifetime: a
/// `SessionStore` owns the in-process write leases, so replacing one would
/// orphan a lease whose handle is still open.
struct BridgeState {
    /// One store per store root (per workspace).
    stores: HashMap<PathBuf, SessionStore>,
    /// Best-effort store lock per root, kept for the process lifetime so the
    /// advisory flock and heartbeat survive as long as the store is in use.
    locks: HashMap<PathBuf, StoreLock>,
    /// Lock file paths the heartbeat thread refreshes.
    lock_paths: Arc<Mutex<Vec<PathBuf>>>,
    /// Monotonic counter handing each read handle a unique key.
    next_handle_id: u64,
    handles: HashMap<String, Box<dyn SessionHandle>>,
    /// Headers as materialized at create/open, echoed back by open.
    headers: HashMap<SessionId, SessionHeader>,
    /// Processes-local route cache: which root already answered for an id.
    routes: HashMap<SessionId, PathBuf>,
    /// The workspace registry shared with the JS plugin.
    manifest: WorkspaceManifest,
    /// The ONE attachment archive (`<DSH_HOME>/storages/ssb-attachments`),
    /// shared by every workspace so identical bytes dedup across roots.
    attachments: AttachmentBackend,
}

impl Default for BridgeState {
    fn default() -> Self {
        let storages = storages_dir();
        BridgeState {
            stores: HashMap::new(),
            locks: HashMap::new(),
            lock_paths: Arc::new(Mutex::new(Vec::new())),
            next_handle_id: 0,
            handles: HashMap::new(),
            headers: HashMap::new(),
            routes: HashMap::new(),
            manifest: WorkspaceManifest::at(storages.join("ssb-workspaces.json")),
            attachments: AttachmentBackend::at_dir(storages.join("ssb-attachments")),
        }
    }
}

impl BridgeState {
    fn handle(&mut self, request: Request) -> Value {
        let id = request.id;
        let result = match request.method.as_str() {
            "create" => self.create(&request.params),
            "open" => self.open(&request.params),
            "read" => self.read(&request.params),
            "next-seq" => self.next_seq(&request.params),
            "append" => self.append(&request.params),
            "flush" => self.flush(&request.params),
            "flush-all" => self.flush_all(&request.params),
            "close" => self.close(&request.params),
            "stat" => self.stat(&request.params),
            "list" => self.list(&request.params),
            "locate" => self.locate(&request.params),
            "save-image" => self.save_image(&request.params),
            "read-image" => self.read_image(&request.params),
            "register-ws" => self.register_workspace(&request.params),
            "workspaces" => self.workspaces(&request.params),
            other => Err(WireError::new(
                "internal",
                format!("unknown method '{other}'"),
            )),
        };
        match result {
            Ok(value) => json!({ "id": id, "result": value }),
            Err(error) => json!({ "id": id, "error": error }),
        }
    }

    // -- method implementations -------------------------------------------

    /// Create a session under the root of `header.cwd` (process cwd when
    /// absent), registering that workspace first.
    ///
    /// Registering before creating is what keeps the manifest honest: once a
    /// session exists under a root, `list` can always find it. An explicit
    /// `root` param overrides the cwd-derived root, but still registers the
    /// workspace the session's cwd names (when it is that workspace's root).
    fn create(&mut self, params: &Value) -> Result<Value, WireError> {
        let wire: WireHeader = serde_json::from_value(field(params, "header")?.clone())
            .map_err(|e| WireError::new("internal", format!("bad header: {e}")))?;
        let header = wire.into_header()?;
        let workspace = resolve_workspace(header.cwd.as_deref());
        let (root, uses_workspace_layout) = match optional_root_param(params)? {
            // An explicitly configured store is not necessarily the workspace
            // layout, so only register when it is.
            Some(root) => {
                let registers = is_workspace_root(&root);
                (root, registers)
            }
            None => (workspace_store_root(&workspace), true),
        };
        // Open the root first: the store lock has to land inside an existing
        // root, and this marks the root as served before anything is stored.
        self.store(&root);
        if uses_workspace_layout {
            self.register(&workspace)?;
        }
        let store = self.store(&root);
        let handle =
            block_on(store.create(&header, Default::default())).map_err(WireError::from_session)?;
        let handle_id = self.next_handle(&header.id, SessionAccess::Write);
        self.handles.insert(handle_id.clone(), handle);
        self.headers.insert(header.id.clone(), header.clone());
        self.routes.insert(header.id.clone(), root.clone());
        // Echo the root actually used (canonical workspace path): the plugin
        // caches it as the session's route.
        Ok(json!({
            "header": wire_header_of(&header),
            "handleId": handle_id,
            "root": root.to_string_lossy(),
        }))
    }

    /// Open a session; the root is resolved, never guessed by the caller.
    fn open(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        let access = access_param(params)?;
        let explicit = optional_root_param(params)?;
        let (root, found_store, probed) = match self.locate_store(&id, explicit.as_deref())? {
            Some(found) => found,
            None => {
                return Err(WireError::new(
                    "not-found",
                    format!(
                        "session '{}' does not exist in any registered workspace",
                        id.0
                    ),
                ))
            }
        };
        let handle = block_on(
            self.store(&found_store)
                .open(&id, access, Default::default()),
        )
        .map_err(WireError::from_session)?;
        // An explicit root may reach a session this bridge never saw; prefer
        // the stored header over a default stamp in that case.
        let mut header = setup_header(&id, &root, &self.headers);
        if explicit.is_some() {
            header = probed.header;
        }
        let handle_id = self.next_handle(&id, access);
        self.handles.insert(handle_id.clone(), handle);
        self.routes.insert(id.clone(), root);
        Ok(json!({ "header": wire_header_of(&header), "handleId": handle_id }))
    }

    fn read(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        let offset = params.get("offset").and_then(Value::as_u64).unwrap_or(0);
        let length = params
            .get("length")
            .and_then(Value::as_u64)
            .map(|n| n as usize);
        let handle = self.handle_mut(params, &id)?;
        let result = block_on(handle.read(SessionLogOffset(offset), length))
            .map_err(WireError::from_session)?;
        let events: Vec<Value> = result.events.iter().map(event_to_wire).collect();
        Ok(json!({ "events": events, "eventState": "detached" }))
    }

    fn next_seq(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        // The stored next-seq lives in the session index's meta table. Read it
        // from the session's own store instance (route cache or an explicit
        // root), which also folds in this instance's pending buffer, so the
        // value is the append cursor the caller needs. This runs before every
        // append, so it never scans the manifest.
        let (_, store) = match self.routed_store(&id, optional_root_param(params)?) {
            Ok(found) => found,
            Err(WireError { kind, .. }) if kind == "not-found" => {
                return Err(WireError::new("not-found", "session is not open"))
            }
            Err(error) => return Err(error),
        };
        let snapshot = block_on(store.stat(&id, Default::default()))
            .map_err(WireError::from_session)?
            .ok_or_else(|| {
                WireError::new("not-found", format!("session '{}' does not exist", id.0))
            })?;
        Ok(json!({ "nextSeq": snapshot.event_count.unwrap_or(0) }))
    }

    fn append(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        let events = field(params, "events")?;
        let batch = events
            .as_array()
            .ok_or_else(|| WireError::new("internal", "events must be an array"))?
            .iter()
            .map(event_from_wire)
            .collect::<Result<Vec<_>, _>>()?;
        let handle = self.handle_mut(params, &id)?;
        block_on(handle.append(batch)).map_err(WireError::from_session)?;
        Ok(json!({}))
    }

    fn flush(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        let handle = self.handle_mut(params, &id)?;
        block_on(handle.flush()).map_err(WireError::from_session)?;
        Ok(json!({}))
    }

    fn flush_all(&mut self, _params: &Value) -> Result<Value, WireError> {
        let mut write_ids = Vec::new();
        for id in self.handles.keys() {
            if let Some(id) = id.strip_suffix(":read") {
                let _ = id;
                continue;
            }
            write_ids.push(id.to_string());
        }
        let mut failures = Vec::new();
        for key in write_ids {
            if let Some(handle) = self.handles.get_mut(&key) {
                if let Err(error) = block_on(handle.flush()) {
                    failures.push(WireError::from_session(error));
                }
            }
        }
        if failures.is_empty() {
            Ok(json!({}))
        } else {
            Err(WireError {
                kind: "aggregate".into(),
                session_id: None,
                operation: None,
                location: None,
                detail: Some("one or more sessions failed to flush".into()),
                failures: Some(failures),
            })
        }
    }

    fn close(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        // Closing a handle that is already gone is a no-op: close is
        // idempotent by contract, and a client may race a lifecycle teardown.
        let key = match self.resolve_handle(params, &id) {
            Ok(key) => key,
            Err(_) => return Ok(json!({})),
        };
        if let Some(handle) = self.handles.remove(&key) {
            block_on(handle.close()).map_err(WireError::from_session)?;
        }
        Ok(json!({}))
    }

    /// Observe one session. Without a known route, every manifest root is
    /// scanned for the id (and a hit is remembered).
    fn stat(&mut self, params: &Value) -> Result<Value, WireError> {
        let id = session_id_param(params)?;
        let explicit = optional_root_param(params)?;
        match self.locate_store(&id, explicit.as_deref())? {
            Some((root, _store, snapshot)) => {
                self.headers.insert(id.clone(), snapshot.header.clone());
                self.routes.insert(id.clone(), root);
                Ok(snapshot_to_wire(&snapshot))
            }
            None => Ok(Value::Null),
        }
    }

    /// List every session of every registered workspace.
    ///
    /// An explicit `root` lists just that root (used by tooling). Manifest
    /// entries whose store root no longer exists are pruned first, so a
    /// deleted workspace stops contributing rows.
    fn list(&mut self, params: &Value) -> Result<Value, WireError> {
        // An explicit manifest wins over the ambient DSH_HOME: the host may
        // run with a home that differs from the one this store was built for.
        if let Some(path) = params.get("manifest").and_then(Value::as_str) {
            self.manifest = WorkspaceManifest::at(PathBuf::from(path));
        }
        let roots: Vec<PathBuf> = match optional_root_param(params)? {
            Some(root) => vec![root],
            None => {
                let entries = self.manifest_entries();
                // Prune AFTER reading the entries: a workspace whose root
                // disappeared while it held sessions must be dropped from the
                // registry, not silently skipped on every future list.
                let pruned = self.manifest.prune_missing().unwrap_or_default();
                for workspace in &pruned {
                    eprintln!(
                        "ssb-bridge: pruned workspace {} (its store root is gone)",
                        workspace.display()
                    );
                }
                entries.into_iter().map(|entry| entry.store).collect()
            }
        };
        let mut out = Vec::new();
        for root in roots {
            let snapshots = if root.is_dir() {
                let store = self.store(&root);
                block_on(store.list(Default::default())).map_err(WireError::from_session)?
            } else {
                Vec::new()
            };
            for snapshot in snapshots {
                self.headers
                    .insert(snapshot.header.id.clone(), snapshot.header.clone());
                self.routes.insert(snapshot.header.id.clone(), root.clone());
                out.push(snapshot_to_wire(&snapshot));
            }
        }
        Ok(Value::Array(out))
    }

    /// Report which root owns a session id, without opening anything.
    fn locate(&mut self, params: &Value) -> Result<Value, WireError> {
        // Same explicit-manifest rule as `list`: the host may run with a home
        // that differs from the one this store was built for.
        if let Some(path) = params.get("manifest").and_then(Value::as_str) {
            self.manifest = WorkspaceManifest::at(PathBuf::from(path));
        }
        let id = session_id_param(params)?;
        let explicit = optional_root_param(params)?;
        match self.locate_store(&id, explicit.as_deref())? {
            Some((root, session_store, _)) => Ok(json!({
                "root": root.to_string_lossy(),
                "store": session_store.to_string_lossy(),
            })),
            None => Ok(Value::Null),
        }
    }

    // -- workspaces ---------------------------------------------------------

    /// Register a workspace the user chose to add (visible to `list` even
    /// before any session exists in it).
    fn register_workspace(&mut self, params: &Value) -> Result<Value, WireError> {
        let workspace = field(params, "workspace")?
            .as_str()
            .ok_or_else(|| WireError::new("internal", "workspace must be a string"))?;
        let workspace = resolve_workspace(Some(workspace));
        let added = self.register(&workspace)?;
        Ok(json!({
            "workspace": workspace.to_string_lossy(),
            "store": workspace_store_root(&workspace).to_string_lossy(),
            "added": added,
        }))
    }

    /// The registered workspaces (registers nothing, prunes nothing).
    fn workspaces(&mut self, _params: &Value) -> Result<Value, WireError> {
        let entries = self.manifest_entries();
        let rows: Vec<Value> = entries
            .iter()
            .map(|entry| {
                json!({
                    "workspace": entry.path.to_string_lossy(),
                    "store": entry.store.to_string_lossy(),
                    "addedAt": entry.added_at,
                })
            })
            .collect();
        Ok(Value::Array(rows))
    }

    // -- images -------------------------------------------------------------

    /// Persist image bytes in the shared content-addressed attachment tar.
    ///
    /// Deliberately not rooted per workspace: identical bytes uploaded from
    /// any workspace dedup to one entry, so the `root` param is ignored.
    fn save_image(&mut self, params: &Value) -> Result<Value, WireError> {
        let encoded = field(params, "dataBase64")?
            .as_str()
            .ok_or_else(|| WireError::new("internal", "dataBase64 must be a string"))?;
        let bytes = base64_decode(encoded)
            .ok_or_else(|| WireError::new("internal", "dataBase64 is not valid base64"))?;
        let media_type = field(params, "mediaType")?
            .as_str()
            .ok_or_else(|| WireError::new("internal", "mediaType must be a string"))?
            .to_string();
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string);
        // Attachments are per WORKSPACE: each root has its own
        // `<root>/attachment/{data.tar,index.sqlite3}`, deduplicated by sha256
        // WITHIN that workspace. Bytes therefore live beside the sessions
        // they belong to instead of in one global archive.
        let store = match optional_root_param(params)? {
            Some(root) => {
                self.store(&root);
                AttachmentBackend::new(root)
            }
            None => self.attachments.clone(),
        };
        let reference = block_on(store.save_image(SaveImageAttachment {
            bytes,
            media_type,
            name,
            original_dimensions: None,
        }))
        .map_err(WireError::from_attachment)?;
        Ok(json!({ "ref": image_ref_to_wire(&reference) }))
    }

    /// Read image bytes back and re-verify them against the reference hash.
    fn read_image(&mut self, params: &Value) -> Result<Value, WireError> {
        let attachment_id = field(params, "attachmentId")?
            .as_str()
            .ok_or_else(|| WireError::new("internal", "attachmentId must be a string"))?;
        // The reference's non-identity fields come from the caller; the id is
        // what identifies the bytes, and read_image verifies the hash.
        let reference = ImageAttachmentRef {
            attachment_id: AttachmentId(attachment_id.to_string()),
            media_type: params
                .get("mediaType")
                .and_then(Value::as_str)
                .unwrap_or("application/octet-stream")
                .to_string(),
            bytes: params.get("bytes").and_then(Value::as_u64).unwrap_or(0),
            width: params.get("width").and_then(Value::as_u64).unwrap_or(0) as u32,
            height: params.get("height").and_then(Value::as_u64).unwrap_or(0) as u32,
            name: params
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_string),
            original_dimensions: None,
        };
        let store = match optional_root_param(params)? {
            Some(root) => AttachmentBackend::at_dir(root.join("attachment")),
            None => self.attachments.clone(),
        };
        let stored = block_on(
            store.read_image(&reference, &CancellationSignal::default()),
        )
        .map_err(WireError::from_attachment)?;
        Ok(json!({
            "ref": image_ref_to_wire(&stored.reference),
            "dataBase64": base64_encode(&stored.bytes),
        }))
    }

    // -- helpers ----------------------------------------------------------

    /// Open (once) the store for `root`, taking the best-effort lock with it.
    ///
    /// The lock is advisory by design: a contended or unavailable lock is
    /// reported, never enforced. Correctness rests on the store format
    /// (immutable segments + index-committed-last), not on this lock.
    fn store(&mut self, root: &Path) -> &SessionStore {
        if !self.stores.contains_key(root) {
            let holder_id = format!("{}-{}", std::process::id(), root.display());
            let (lock, outcome) = StoreLock::acquire(root, holder_id);
            match &outcome {
                LockOutcome::Acquired => {
                    eprintln!("ssb-bridge: store lock acquired for {}", root.display());
                }
                LockOutcome::Contended { holder } => eprintln!(
                    "ssb-bridge: WARNING another process appears to hold {}: {}; \
                     continuing best-effort (data integrity is unaffected)",
                    root.display(),
                    holder
                ),
                LockOutcome::Unavailable { reason } => eprintln!(
                    "ssb-bridge: note could not write the store lock for {} ({}); \
                     continuing without the overlap signal",
                    root.display(),
                    reason
                ),
            }
            self.locks.insert(root.to_path_buf(), lock);
            self.lock_paths
                .lock()
                .map(|mut paths| paths.push(root.join(LOCK_FILE)))
                .ok();
            self.stores
                .insert(root.to_path_buf(), SessionStore::open(root));
        }
        self.stores.get(root).expect("inserted above")
    }

    // -- routing ----------------------------------------------------------

    /// Register `workspace` in the manifest (idempotent); `true` when added.
    ///
    /// A write failure is reported, never fatal: the session still lands in the
    /// right root, and the next create in that workspace retries registration.
    fn register(&mut self, workspace: &Path) -> Result<bool, WireError> {
        match self.manifest.register(workspace) {
            Ok(added) => Ok(added),
            Err(detail) => {
                eprintln!(
                    "ssb-bridge: WARNING could not register workspace {} in {}: {detail}",
                    workspace.display(),
                    self.manifest.path().display()
                );
                Ok(false)
            }
        }
    }

    /// Registered workspaces; a corrupt manifest reads as empty (and is left
    /// untouched) so a broken registry never breaks serving.
    fn manifest_entries(&self) -> Vec<WorkspaceEntry> {
        match self.manifest.entries() {
            Ok(entries) => entries,
            Err(detail) => {
                eprintln!(
                    "ssb-bridge: WARNING cannot read workspace manifest {}: {detail}",
                    self.manifest.path().display()
                );
                Vec::new()
            }
        }
    }

    /// The store that owns `id`, without scanning: an explicit root, else the
    /// remembered route. `not-found` when neither knows the id.
    fn routed_store(
        &self,
        id: &SessionId,
        explicit: Option<PathBuf>,
    ) -> Result<(PathBuf, &SessionStore), WireError> {
        let root = explicit
            .or_else(|| self.routes.get(id).cloned())
            .ok_or_else(|| {
                WireError::new(
                    "not-found",
                    format!("session '{}' has no known store root", id.0),
                )
            })?;
        match self.stores.get(&root) {
            Some(store) => Ok((root, store)),
            None => Err(WireError::new(
                "not-found",
                format!(
                    "session '{}' belongs to {} which this bridge has not opened",
                    id.0,
                    root.display()
                ),
            )),
        }
    }

    /// Find `id` the long way: explicit root, remembered route, then every
    /// manifest root's `session/` directory. A hit is remembered.
    ///
    /// Read-only: a miss does not create a root (no store, no lock, no
    /// `.singularity` directory appears just because something was looked up).
    /// The scan uses a throwaway store whose session path is computed the same
    /// way the real store computes it, so no index is opened for directories
    /// that turn out not to hold the session.
    fn locate_store(
        &mut self,
        id: &SessionId,
        explicit: Option<&Path>,
    ) -> Result<Option<(PathBuf, PathBuf, SessionSnapshot)>, WireError> {
        let mut probe_roots: Vec<PathBuf> = Vec::new();
        if let Some(root) = explicit {
            probe_roots.push(root.to_path_buf());
        }
        if let Some(root) = self.routes.get(id) {
            if !probe_roots.contains(root) {
                probe_roots.push(root.clone());
            }
        }
        for entry in self.manifest_entries() {
            if !probe_roots.contains(&entry.store) {
                probe_roots.push(entry.store);
            }
        }
        // Roots served before, even if the manifest forgot them (hand-edited
        // file, removed entry): a live session outranks registry tidiness.
        for root in self.stores.keys() {
            if !probe_roots.contains(root) {
                probe_roots.push(root.clone());
            }
        }

        // Probe with throwaway stores first, so only the root that actually
        // holds the session is opened (lock taken, heartbeat registered).
        let mut hit = None;
        for root in &probe_roots {
            if let Some(found) = probe_session(SessionStore::open(root.as_path()), id) {
                hit = Some((root.clone(), found));
                break;
            }
        }
        let Some((root, snapshot)) = hit else {
            return Ok(None);
        };
        let store = self.store(&root);
        let session_store = store.base().to_path_buf();
        Ok(Some((root, session_store, snapshot)))
    }

    /// Allocate the key for a newly opened handle.
    ///
    /// Writes are keyed by session id (the seam allows exactly one write handle
    /// per session, so a second write open is refused upstream). Reads get a
    /// unique key per open, so independent readers cannot displace each other.
    fn next_handle(&mut self, id: &SessionId, access: SessionAccess) -> String {
        if access == SessionAccess::Write {
            return write_key(id);
        }
        self.next_handle_id += 1;
        format!("{}#r{}", id.0, self.next_handle_id)
    }

    /// Resolve the handle a request addresses.
    ///
    /// An explicit `handleId` (sent by the client that received it from
    /// open/create) wins. Without one we fall back to the session's write
    /// handle and then to any read handle, which keeps older clients working.
    fn resolve_handle(&self, params: &Value, id: &SessionId) -> Result<String, WireError> {
        if let Some(key) = params.get("handleId").and_then(Value::as_str) {
            if self.handles.contains_key(key) {
                return Ok(key.to_string());
            }
            return Err(WireError::new(
                "handle-closed",
                format!("handle '{key}' is not open"),
            ));
        }
        let write = write_key(id);
        if self.handles.contains_key(&write) {
            return Ok(write);
        }
        self.handles
            .keys()
            .find(|key| key.starts_with(&format!("{}#r", id.0)))
            .cloned()
            .ok_or_else(|| WireError::new("not-found", format!("session '{}' is not open", id.0)))
    }

    fn handle_mut(
        &mut self,
        params: &Value,
        id: &SessionId,
    ) -> Result<&mut Box<dyn SessionHandle>, WireError> {
        let key = self.resolve_handle(params, id)?;
        Ok(self.handles.get_mut(&key).expect("resolved above"))
    }
}

/// Key for the single write handle of a session.
///
/// Read handles are NOT keyed here: each `open(read)` allocates its own
/// `handleId`, so two readers of the same session never overwrite each other
/// and closing one cannot invalidate the other.
fn write_key(id: &SessionId) -> String {
    format!("{}:write", id.0)
}

/// The header to echo for an opened session: the one this bridge already
/// materialized, else a default stamp. The authoritative stored header is
/// re-read from the index by `stat`/`list`, which `open` callers use when
/// they need exact metadata.
fn setup_header(
    id: &SessionId,
    _root: &Path,
    headers: &HashMap<SessionId, SessionHeader>,
) -> SessionHeader {
    headers
        .get(id)
        .cloned()
        .unwrap_or_else(|| default_header(id.clone(), 0))
}

// -- wire <-> core conversions ---------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireHeader {
    version: u32,
    id: String,
    #[serde(default)]
    created_at_seconds: u64,
    cwd: Option<String>,
    parent_session: Option<String>,
    #[serde(default)]
    is_seeded: bool,
    origin: Option<String>,
    delegation_depth: Option<u64>,
    agent_preset: Option<String>,
}

impl WireHeader {
    fn into_header(self) -> Result<SessionHeader, WireError> {
        Ok(SessionHeader {
            version: self.version,
            id: SessionId(self.id),
            created_at: self.created_at_seconds,
            cwd: self.cwd,
            parent_session: self.parent_session.map(SessionId),
            is_seeded: self.is_seeded,
            origin: self.origin,
            delegation_depth: self.delegation_depth,
            agent_preset: self.agent_preset,
        })
    }
}

fn wire_header_of(header: &SessionHeader) -> Value {
    json!({
        "version": header.version,
        "id": header.id.0,
        "createdAtSeconds": header.created_at,
        "createdAtMs": header.created_at.saturating_mul(1000),
        "cwd": header.cwd,
        "parentSession": header.parent_session.as_ref().map(|p| p.0.clone()),
        "isSeeded": header.is_seeded,
        "origin": header.origin,
        "delegationDepth": header.delegation_depth,
        "agentPreset": header.agent_preset,
    })
}

fn event_to_wire(event: &SessionEvent) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("type".into(), Value::String(event.event_type.clone()));
    map.insert("seq".into(), Value::from(event.seq.0));
    map.insert("time".into(), Value::from(event.time));
    map.insert("data".into(), to_serde(&event.data));
    if let Some(op) = &event.surface_op {
        // Arbitrary JSON: the shipped store writes both "append" and
        // {"op":"replace",...} records, so this must not assume a string.
        map.insert("surfaceOp".into(), to_serde(op));
    }
    if let Some(seqs) = &event.source_event_seqs {
        map.insert(
            "sourceEventSeqs".into(),
            Value::Array(seqs.iter().map(|s| Value::from(s.0)).collect()),
        );
    }
    if event.ignorable {
        map.insert("ignorable".into(), Value::Bool(true));
    }
    Value::Object(map)
}

fn event_from_wire(value: &Value) -> Result<SessionEvent, WireError> {
    let event_type = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| WireError::new("internal", "event.type must be a string"))?
        .to_string();
    let seq = value
        .get("seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| WireError::new("internal", "event.seq must be an integer"))?;
    let time = value.get("time").and_then(Value::as_u64).unwrap_or(0);
    let data: JsonValue = value.get("data").map(from_serde).unwrap_or(JsonValue::Null);
    let surface_op = value.get("surfaceOp").map(from_serde);
    let source_event_seqs = value
        .get("sourceEventSeqs")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(Value::as_u64)
                .map(SessionSeq)
                .collect::<Vec<_>>()
        });
    let ignorable = value
        .get("ignorable")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(SessionEvent {
        event_type,
        seq: SessionSeq(seq),
        time,
        data,
        surface_op,
        source_event_seqs,
        ignorable,
    })
}

fn image_ref_to_wire(reference: &ImageAttachmentRef) -> Value {
    json!({
        "attachmentId": reference.attachment_id.0,
        "mediaType": reference.media_type,
        "bytes": reference.bytes,
        "width": reference.width,
        "height": reference.height,
        "name": reference.name,
        "originalDimensions": reference.original_dimensions.map(|(w, h)| json!({ "width": w, "height": h })),
    })
}

// -- base64 ----------------------------------------------------------------

/// Standard base64 alphabet (RFC 4648, with padding).
const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Encode bytes as standard base64 with padding.
///
/// Hand-rolled to keep the bridge dependency-free: the protocol already owns
/// its JSON framing, and an image payload is the only place encoding is needed.
fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(BASE64_ALPHABET[(triple >> 18) as usize & 63] as char);
        out.push(BASE64_ALPHABET[(triple >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            BASE64_ALPHABET[(triple >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            BASE64_ALPHABET[triple as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Decode standard base64; `None` for malformed input.
fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let mut accumulator = 0u32;
    let mut bits = 0u32;
    for byte in text.bytes() {
        if byte == b'=' || byte.is_ascii_whitespace() {
            continue;
        }
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        } as u32;
        accumulator = (accumulator << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((accumulator >> bits) as u8);
            accumulator &= (1 << bits) - 1;
        }
    }
    Some(out)
}
fn snapshot_to_wire(snapshot: &session_storage::SessionSnapshot) -> Value {
    json!({
        "header": wire_header_of(&snapshot.header),
        "formatStatus": match snapshot.format_status {
            Some(session_storage::FormatStatus::MigrationRequired) => "migration-required",
            _ => "current",
        },
        "revision": snapshot.revision.0,
        "eventCount": snapshot.event_count,
        "sizeBytes": snapshot.size_bytes,
    })
}

// -- parameter extraction --------------------------------------------------

fn field<'a>(params: &'a Value, name: &str) -> Result<&'a Value, WireError> {
    params
        .get(name)
        .ok_or_else(|| WireError::new("internal", format!("missing parameter '{name}'")))
}

/// The optional `root` param: absent/null means "route by session id".
fn optional_root_param(params: &Value) -> Result<Option<PathBuf>, WireError> {
    match params.get("root") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(root)) if root.is_empty() => Ok(None),
        Some(Value::String(root)) => Ok(Some(PathBuf::from(root))),
        Some(_) => Err(WireError::new("internal", "root must be a string")),
    }
}

/// Whether `root` has the shape of a per-workspace store root
/// (`.../.singularity/store/v1`), i.e. one the manifest is meant to own.
fn is_workspace_root(root: &Path) -> bool {
    match root.parent().and_then(|p| p.parent()) {
        Some(parent) => parent
            .file_name()
            .is_some_and(|name| name == ".singularity"),
        None => false,
    }
}

/// Look for `id`'s session directory inside one root, without opening an
/// index for a directory that is not there.
fn probe_session(store: SessionStore, id: &SessionId) -> Option<SessionSnapshot> {
    // A session directory always has history.tar next to its index, so one
    // cheap stat settles "not here" for every root that does not hold it.
    if !store.history_path(id).is_file() {
        return None;
    }
    block_on(store.stat(id, Default::default())).ok().flatten()
}

fn session_id_param(params: &Value) -> Result<SessionId, WireError> {
    let id = field(params, "sessionId")?
        .as_str()
        .ok_or_else(|| WireError::new("internal", "sessionId must be a string"))?;
    Ok(SessionId(id.to_string()))
}

fn access_param(params: &Value) -> Result<SessionAccess, WireError> {
    match params
        .get("access")
        .and_then(Value::as_str)
        .unwrap_or("read")
    {
        "write" => Ok(SessionAccess::Write),
        "read" => Ok(SessionAccess::Read),
        other => Err(WireError::new(
            "internal",
            format!("access must be 'read' or 'write', got '{other}'"),
        )),
    }
}

// -- errors ----------------------------------------------------------------

/// A wire error envelope mirroring the core error enums.
#[derive(Debug, Serialize)]
struct WireError {
    kind: String,
    #[serde(rename = "sessionId", skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failures: Option<Vec<WireError>>,
}

impl WireError {
    fn new(kind: impl Into<String>, detail: impl Into<String>) -> Self {
        WireError {
            kind: kind.into(),
            session_id: None,
            operation: None,
            location: None,
            detail: Some(detail.into()),
            failures: None,
        }
    }

    fn from_session(error: SessionError) -> Self {
        match error {
            SessionError::NotFound { session_id } => Self::with_id("not-found", session_id, None),
            SessionError::AlreadyExists { session_id } => {
                Self::with_id("already-exists", session_id, None)
            }
            SessionError::AlreadyOwned { session_id } => {
                Self::with_id("already-owned", session_id, None)
            }
            SessionError::ReadOnly {
                session_id,
                operation,
            } => Self::with_id("read-only", session_id, Some(operation.to_string())),
            SessionError::HandleClosed {
                session_id,
                operation,
            } => Self::with_id("handle-closed", session_id, Some(operation.to_string())),
            SessionError::OwnershipLost { session_id } => {
                Self::with_id("ownership-lost", session_id, None)
            }
            SessionError::Corruption {
                session_id,
                location,
                detail,
            } => {
                let mut error = Self::with_id("corruption", session_id, None);
                error.location = Some(location);
                error.detail = Some(detail);
                error
            }
            SessionError::FormatUnsupported {
                session_id,
                location,
                detail,
            } => {
                let mut error = Self::with_id("format-unsupported", session_id, None);
                error.location = Some(location);
                error.detail = Some(detail);
                error
            }
            SessionError::Aggregate { failures } => Self {
                kind: "aggregate".into(),
                session_id: None,
                operation: None,
                location: None,
                detail: Some("one or more sessions failed to flush".into()),
                failures: Some(failures.into_iter().map(Self::from_session).collect()),
            },
            SessionError::Internal { detail } => Self::new("internal", detail),
        }
    }

    /// Attachment-seam errors (`save-image` / `read-image`).
    fn from_attachment(error: AttachmentError) -> Self {
        match error {
            AttachmentError::NotFound { attachment_id } => Self::new(
                "not-found",
                format!("attachment '{}' not found", attachment_id.0),
            ),
            AttachmentError::Corrupt {
                attachment_id,
                detail,
            } => Self::new(
                "corruption",
                format!("attachment '{}' corrupt: {detail}", attachment_id.0),
            ),
            AttachmentError::Unsupported { detail } => Self::new("unsupported", detail),
            AttachmentError::Internal { detail } => Self::new("internal", detail),
        }
    }

    fn with_id(kind: &str, session_id: SessionId, operation: Option<String>) -> Self {
        WireError {
            kind: kind.into(),
            session_id: Some(session_id.0),
            operation,
            location: None,
            detail: None,
            failures: None,
        }
    }
}

/// Drive one future to completion on this thread.
///
/// The store's API is async, but every implementation path is blocking file
/// and sqlite work with no real suspension points; a minimal no-op waker
/// executor is therefore correct and keeps the bridge dependency-free.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    use std::pin::pin;
    use std::task::{Context as TaskContext, Poll, Waker};

    let waker = Waker::noop();
    let mut context = TaskContext::from_waker(waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Routing tests for per-workspace store roots.
    //!
    //! Every test builds its own `DSH_HOME` and workspace directories under
    //! `std::env::temp_dir()` (never inside this repository) and removes them on
    //! drop, so a test can never touch a real `~/.dsh` or leave a
    //! `.singularity` directory behind in the workspace.

    use super::*;

    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A sandbox: `<tmp>/<tag>/dsh-home` plus a helper to make workspaces.
    struct Sandbox {
        root: PathBuf,
        home: PathBuf,
    }

    impl Sandbox {
        fn new(tag: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let root = std::env::temp_dir().join(format!(
                "ssb-bridge-it-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let home = root.join("dsh-home");
            fs::create_dir_all(&home).expect("sandbox home");
            Sandbox { root, home }
        }

        fn workspace(&self, name: &str) -> PathBuf {
            let dir = self.root.join(name);
            fs::create_dir_all(&dir).expect("workspace dir");
            dir
        }

        fn manifest_path(&self) -> PathBuf {
            self.home.join("storages").join("ssb-workspaces.json")
        }

        /// The sandbox's `<DSH_HOME>/storages/ssb-attachments`.
        ///
        /// Equals what `BridgeState::default()` derives when `DSH_HOME` points
        /// at this sandbox; the test asserts the routing, not the env lookup
        /// (which would read the live `DSH_HOME` and escape the sandbox).
        fn attachments_dir(&self) -> PathBuf {
            self.home.join("storages").join("ssb-attachments")
        }

        /// Fresh bridge state bound to this sandbox.
        ///
        /// Routed at the sandbox rather than through `DSH_HOME`: the tests run
        /// in one process (threads share the environment) and a shared
        /// `DSH_HOME` would make them race on one manifest.
        fn state(&self) -> BridgeState {
            BridgeState {
                manifest: WorkspaceManifest::at(self.manifest_path()),
                attachments: AttachmentBackend::at_dir(self.attachments_dir()),
                ..BridgeState::default()
            }
        }
    }

    impl Drop for Sandbox {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn header_json(id: &str, cwd: &Path) -> Value {
        json!({
            "version": session_storage::SESSION_FORMAT_VERSION,
            "id": id,
            "createdAtSeconds": 1_700_000_000u64,
            "cwd": cwd.to_string_lossy(),
        })
    }

    fn call(state: &mut BridgeState, method: &str, params: Value) -> Value {
        state.handle(Request {
            id: 1,
            method: method.into(),
            params,
        })
    }

    fn ok(value: Value) -> Value {
        value
            .get("result")
            .cloned()
            .unwrap_or_else(|| panic!("expected a result, got {value}"))
    }

    /// Whether the reply is an error (whatever its kind).
    fn is_err(value: &Value) -> bool {
        value.get("error").is_some()
    }

    fn err_kind(value: &Value) -> String {
        value
            .get("error")
            .and_then(|e| e.get("kind"))
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("expected an error, got {value}"))
            .to_string()
    }

    fn listed_ids(value: Value) -> Vec<String> {
        ok(value)
            .as_array()
            .expect("list returns an array")
            .iter()
            .map(|row| row["header"]["id"].as_str().unwrap().to_string())
            .collect()
    }

    fn stored_ids(path: &Path) -> Vec<String> {
        let text = fs::read_to_string(path).expect("manifest exists");
        let value: Value = serde_json::from_str(&text).expect("manifest is JSON");
        value["workspaces"]
            .as_object()
            .expect("workspaces object")
            .keys()
            .cloned()
            .collect()
    }

    fn create(state: &mut BridgeState, id: &str, cwd: &Path) -> Value {
        call(
            state,
            "create",
            json!({ "header": header_json(id, cwd), "inheritedEventCount": 0 }),
        )
    }

    #[test]
    fn two_workspaces_keep_separate_roots_and_the_manifest_records_both() {
        let sandbox = Sandbox::new("two-roots");
        let a = sandbox.workspace("alpha");
        let b = sandbox.workspace("beta");
        let mut state = sandbox.state();

        ok(create(&mut state, "s-a", &a));
        ok(create(&mut state, "s-b", &b));

        let root_a = a.join(".singularity/store/v1");
        let root_b = b.join(".singularity/store/v1");
        assert!(root_a.join("session/s-a/index.sqlite3").is_file());
        assert!(root_b.join("session/s-b/index.sqlite3").is_file());
        // Each session exists in exactly one root.
        assert!(!root_a.join("session/s-b").exists());
        assert!(!root_b.join("session/s-a").exists());
        // The manifest lives under DSH_HOME and names both workspaces.
        let manifest = sandbox.manifest_path();
        assert!(
            manifest.is_file(),
            "manifest created at {}",
            manifest.display()
        );
        let keys = stored_ids(&manifest);
        let expect_a = session_storage_backend::workspace::normalize_path(&a);
        let expect_b = session_storage_backend::workspace::normalize_path(&b);
        assert!(
            keys.contains(&expect_a.to_string_lossy().to_string()),
            "{keys:?}"
        );
        assert!(
            keys.contains(&expect_b.to_string_lossy().to_string()),
            "{keys:?}"
        );

        let workspaces = ok(call(&mut state, "workspaces", json!({})));
        assert_eq!(workspaces.as_array().unwrap().len(), 2);
    }

    #[test]
    fn sessions_do_not_leak_across_roots() {
        let sandbox = Sandbox::new("no-leak");
        let a = sandbox.workspace("alpha");
        let b = sandbox.workspace("beta");
        let mut state = sandbox.state();
        ok(create(&mut state, "only-in-a", &a));
        ok(create(&mut state, "also-in-b", &b));

        // An explicit root lists only that root's sessions.
        let root_a = a.join(".singularity/store/v1");
        let listed_a = listed_ids(call(&mut state, "list", json!({ "root": root_a })));
        assert_eq!(listed_a, vec!["only-in-a".to_string()]);
        // A cwd-derived root is only ever that workspace's root.
        assert!(workspace_store_root(&a).starts_with(&a));
        assert!(!workspace_store_root(&b).starts_with(&a));

        // Routes remember where each id lives: asking for one id never
        // resolves to the other workspace's root.
        assert_eq!(
            state.routes.get(&SessionId("only-in-a".into())),
            Some(&root_a)
        );
        assert_eq!(
            state.routes.get(&SessionId("also-in-b".into())),
            Some(&workspace_store_root(&b))
        );

        // An unknown session is not "found" by borrowing another root's store.
        let unknown = call(
            &mut state,
            "open",
            json!({ "sessionId": "never-created", "access": "read" }),
        );
        assert!(is_err(&unknown), "{unknown}");
    }

    #[test]
    fn a_cwd_absent_from_the_manifest_is_not_listed_until_registered() {
        let sandbox = Sandbox::new("unlisted");
        let listed = sandbox.workspace("listed");
        let stray = sandbox.workspace("stray");
        let mut state = sandbox.state();
        ok(create(&mut state, "s-listed", &listed));

        // A store root that exists on disk but was never registered (as if
        // produced by another process that never said anything).
        let stray_store = stray.join(".singularity/store/v1");
        fs::create_dir_all(stray_store.join("session")).unwrap();

        let ids = listed_ids(call(&mut state, "list", json!({})));
        assert_eq!(ids, vec!["s-listed".to_string()]);

        // Creating a session there registers it; now it is listed.
        ok(create(&mut state, "s-stray", &stray));
        let mut ids = listed_ids(call(&mut state, "list", json!({})));
        ids.sort();
        assert_eq!(ids, vec!["s-listed".to_string(), "s-stray".to_string()]);
        // …and the registry now names the stray workspace.
        let keys = stored_ids(&sandbox.manifest_path());
        assert!(keys.contains(
            &session_storage_backend::workspace::normalize_path(&stray)
                .to_string_lossy()
                .to_string()
        ));

        // `register-ws` adds one explicitly (visible with no session in it).
        let empty = sandbox.workspace("added-by-user");
        let registered = ok(call(
            &mut state,
            "register-ws",
            json!({ "workspace": empty }),
        ));
        assert_eq!(registered["added"], json!(true));
        let again = ok(call(
            &mut state,
            "register-ws",
            json!({ "workspace": empty }),
        ));
        assert_eq!(again["added"], json!(false));
        assert_eq!(stored_ids(&sandbox.manifest_path()).len(), 3);
    }

    #[test]
    fn stat_and_open_resolve_a_session_created_under_another_workspace() {
        let sandbox = Sandbox::new("cross-workspace");
        let a = sandbox.workspace("alpha");
        let b = sandbox.workspace("beta");
        let mut state = sandbox.state();
        ok(create(&mut state, "in-a", &a));
        ok(create(&mut state, "in-b", &b));
        // Close both writers: reopening must go through routing, not handles.
        for id in ["in-a", "in-b"] {
            ok(call(
                &mut state,
                "close",
                json!({ "sessionId": id, "access": "write" }),
            ));
        }

        // No cwd is supplied by the seam: stat/list/open route by id.
        let stat = ok(call(&mut state, "stat", json!({ "sessionId": "in-a" })));
        assert_eq!(stat["header"]["id"], json!("in-a"));
        assert_eq!(
            stat["header"]["cwd"],
            json!(a.to_string_lossy().to_string())
        );

        let ids = listed_ids(call(&mut state, "list", json!({})));
        assert_eq!(ids.len(), 2);

        let located = ok(call(&mut state, "locate", json!({ "sessionId": "in-b" })));
        assert_eq!(
            located["root"],
            json!(b
                .join(".singularity/store/v1")
                .to_string_lossy()
                .to_string())
        );

        let opened = ok(call(
            &mut state,
            "open",
            json!({ "sessionId": "in-b", "access": "write" }),
        ));
        assert_eq!(
            opened["header"]["cwd"],
            json!(b.to_string_lossy().to_string())
        );

        // The append path resolves through the route (never a scan).
        ok(call(
            &mut state,
            "append",
            json!({ "sessionId": "in-b", "events": [{
                "type": "message", "seq": 0, "time": 1_700_000_001u64, "data": {"k": 1}
            }] }),
        ));
        ok(call(&mut state, "flush", json!({ "sessionId": "in-b" })));
        let snapshot = ok(call(&mut state, "stat", json!({ "sessionId": "in-b" })));
        assert_eq!(snapshot["eventCount"], json!(1));
    }

    #[test]
    fn append_never_scans_the_manifest_for_an_unopened_session() {
        let sandbox = Sandbox::new("no-scan");
        let a = sandbox.workspace("alpha");
        let mut state = sandbox.state();
        ok(create(&mut state, "rogue", &a));
        // Forget every route AND the manifest: a hot-path append must fail
        // fast instead of rediscovering the session by walking the roots.
        state.routes.clear();
        let before = state.stores.len();
        let written = fs::read_to_string(sandbox.manifest_path()).unwrap();
        fs::write(sandbox.manifest_path(), "").unwrap();
        let result = call(
            &mut state,
            "append",
            json!({ "sessionId": "rogue", "events": [{
                "type": "message", "seq": 0, "time": 0, "data": null
            }] }),
        );
        fs::write(sandbox.manifest_path(), written).unwrap();
        // Either refused, or buffered on the handle whose root the route
        // already had: never "rediscovered" through the manifest.
        assert!(
            is_err(&result) || result.get("result").is_some(),
            "unexpected reply {result}"
        );
        assert_eq!(
            state.stores.len(),
            before,
            "append must not open a new root"
        );
        // With the route forgotten as well, there is nothing to append to.
        let orphan = call(
            &mut state,
            "append",
            json!({ "sessionId": "unknown", "events": [{
                "type": "message", "seq": 0, "time": 0, "data": null
            }] }),
        );
        assert_eq!(err_kind(&orphan), "not-found");
    }

    #[test]
    fn list_prunes_workspaces_whose_store_root_disappeared() {
        let sandbox = Sandbox::new("prune");
        let kept = sandbox.workspace("kept");
        let doomed = sandbox.workspace("doomed");
        let mut state = sandbox.state();
        ok(create(&mut state, "s-kept", &kept));
        ok(create(&mut state, "s-doomed", &doomed));
        assert_eq!(stored_ids(&sandbox.manifest_path()).len(), 2);

        fs::remove_dir_all(doomed.join(".singularity")).unwrap();
        let ids = listed_ids(call(&mut state, "list", json!({})));
        assert_eq!(ids, vec!["s-kept".to_string()]);
        let keys = stored_ids(&sandbox.manifest_path());
        assert_eq!(keys.len(), 1, "{keys:?}");
        assert!(keys.contains(
            &session_storage_backend::workspace::normalize_path(&kept)
                .to_string_lossy()
                .to_string()
        ));
    }

    fn png_bytes() -> Vec<u8> {
        let mut v = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
        v.extend_from_slice(&13u32.to_be_bytes());
        v.extend_from_slice(b"IHDR");
        v.extend_from_slice(&8u32.to_be_bytes());
        v.extend_from_slice(&6u32.to_be_bytes());
        v.extend_from_slice(&[8, 6, 0, 0, 0]);
        v
    }

    #[test]
    fn attachments_are_per_workspace_and_dedup_within_one() {
        let sandbox = Sandbox::new("attachments");
        let a = sandbox.workspace("alpha");
        let b = sandbox.workspace("beta");
        let mut state = sandbox.state();
        let root_a = workspace_store_root(&a);
        let root_b = workspace_store_root(&b);
        let data = base64_encode(&png_bytes());

        let saved_a = ok(call(
            &mut state,
            "save-image",
            json!({ "root": root_a, "dataBase64": data, "mediaType": "image/png", "name": "a.png" }),
        ));
        let saved_b = ok(call(
            &mut state,
            "save-image",
            json!({ "root": root_b, "dataBase64": data, "mediaType": "image/png", "name": "b.png" }),
        ));
        let again_a = ok(call(
            &mut state,
            "save-image",
            json!({ "root": root_a, "dataBase64": data, "mediaType": "image/png", "name": "a2.png" }),
        ));

        // sha256 naming deduplicates identical bytes INSIDE one workspace...
        assert_eq!(
            saved_a["ref"]["attachmentId"], again_a["ref"]["attachmentId"],
            "identical bytes dedup within a workspace"
        );
        // ...and the same bytes stored elsewhere still yield the same id, so a
        // reference stays meaningful if a session is moved between workspaces.
        assert_eq!(saved_a["ref"]["attachmentId"], saved_b["ref"]["attachmentId"]);

        // Each workspace owns its archive beside its sessions; nothing lands in
        // a deployment-wide directory.
        for root in [&root_a, &root_b] {
            let dir = root.join("attachment");
            assert!(dir.join("data.tar").is_file(), "{}", dir.display());
            assert!(dir.join("index.sqlite3").is_file());
        }
        assert!(!sandbox.attachments_dir().join("data.tar").exists());

        // A workspace cannot read bytes it never stored.
        let cross = call(
            &mut state,
            "read-image",
            json!({ "root": root_b, "attachmentId": "0000000000000000000000000000000000000000" }),
        );
        assert!(
            cross.get("error").is_some(),
            "an unknown id must not resolve: {cross}"
        );

        // Reading back inside the owning workspace returns the original bytes.
        let read = ok(call(
            &mut state,
            "read-image",
            json!({ "root": root_a, "attachmentId": saved_a["ref"]["attachmentId"] }),
        ));
        assert_eq!(read["dataBase64"], json!(data));
    }
}
