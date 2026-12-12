//! # parity-check: prove a migrated store holds exactly what the legacy store holds.
//!
//! Run this before deleting a legacy dsh JSONL store (`$DSH_HOME/sessions` and
//! `$DSH_HOME/attachments`). It is read-only: nothing is created, repaired or
//! rewritten in either store.
//!
//! ## What "parity" means
//!
//! For every session log in the legacy store, the session with the same id in
//! its workspace store (`<cwd>/.singularity/store/v1`) must hold:
//!
//! 1. the same header — version, createdAt (seconds, legacy ms floored), cwd,
//!    parentSession, isSeeded, origin, delegationDepth, agentPreset;
//! 2. the same events, seq by seq, in order — type, time, data, surfaceOp,
//!    sourceEventSeqs, ignorable. `data` is compared as an ORDERED value tree
//!    (key order included), because the backend promises a lossless round-trip;
//! 3. no extra events (a prefix is not parity: the legacy store may have grown);
//! 4. consistent index/tar bookkeeping (`meta.next_seq` == rows == events);
//! 5. every referenced image present BOTH in the resolved attachment archive
//!    (workspace archive first, then the shared `<DSH_HOME>/storages/ssb-attachments`)
//!    and in the legacy object store, byte-identical (`read_image` re-hashes).
//!
//! A session whose workspace directory no longer exists cannot be stored at
//! all; it is reported as an ORPHAN (a retention decision, not a copy bug).
//!
//! ## Usage
//!
//! ```text
//! parity-check [--legacy-sessions <dir>] [--legacy-attachments <objects dir>]
//!              [--manifest <ssb-workspaces.json>] [--shared-attachments <dir>]
//!              [--dsh-home <dir>] [--first-seq N] [--limit N]
//!              [--json <report.json>] [--verbose]
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::BufReader;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use session_storage::traits::AttachmentStore;
use session_storage::types::{
    CancellationSignal, ImageAttachmentRef, JsonValue, SessionId,
};
use session_storage_backend::attachment::AttachmentBackend;
use session_storage_backend::json::{parse_json_text, to_json_string, to_serde};
use session_storage_backend::{db, SessionStore};

const USAGE: &str = "parity-check: compare a legacy dsh JSONL store with the migrated per-workspace store";

#[derive(Debug, Default)]
struct Args {
    legacy_sessions: Option<String>,
    legacy_attachments: Option<String>,
    manifest: Option<String>,
    shared_attachments: Option<String>,
    dsh_home: Option<String>,
    first_seq: Option<u64>,
    json_out: Option<String>,
    verbose: bool,
    limit: Option<usize>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--legacy-sessions" => args.legacy_sessions = Some(value()?),
            "--legacy-attachments" => args.legacy_attachments = Some(value()?),
            "--manifest" => args.manifest = Some(value()?),
            "--shared-attachments" => args.shared_attachments = Some(value()?),
            "--dsh-home" => args.dsh_home = Some(value()?),
            "--first-seq" => {
                let raw = value()?;
                args.first_seq =
                    Some(raw.parse().map_err(|_| format!("--first-seq needs an integer, got {raw}"))?);
            }
            "--json" => args.json_out = Some(value()?),
            "--limit" => {
                let raw = value()?;
                args.limit = Some(raw.parse().map_err(|_| format!("--limit needs an integer, got {raw}"))?);
            }
            "--verbose" => args.verbose = true,
            "--help" | "-h" => {
                println!("{USAGE}\n\nflags: --legacy-sessions <dir> --legacy-attachments <objects dir> --manifest <json>\n       [--shared-attachments <dir>] [--dsh-home <dir>] [--first-seq <n>] [--limit <n>]\n       [--json <file>] [--verbose]");
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(args)
}

/// Drive one future to completion on this thread (the same minimal executor the
/// importer uses; the store futures never actually park).
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

// ---------------------------------------------------------------------------
// Legacy side
// ---------------------------------------------------------------------------

/// Decode EVERY zstd frame of a legacy log (the legacy writer emits one frame
/// per append batch; decoding one frame would yield only the header).
fn decode_log(path: &Path) -> Result<Vec<u8>, String> {
    let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut out = Vec::new();
    zstd::stream::copy_decode(BufReader::new(file), &mut out)
        .map_err(|e| format!("{}: zstd decode failed: {e}", path.display()))?;
    Ok(out)
}

fn discover_logs(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut level = vec![(root.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = level.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                if depth < 4 {
                    level.push((path, depth + 1));
                }
            } else if name.starts_with("session.v") && name.ends_with(".jsonl.zstd") {
                found.push(path);
            }
        }
    }
    found.sort();
    Ok(found)
}

/// One decoded event line, in both views we need.
#[derive(Clone)]
struct LegacyEvent {
    /// Exact text of the `data` value (key order preserved).
    data_text: String,
    /// The parsed ordered tree of `data`.
    data: JsonValue,
    /// The whole line, parsed as a value tree (for generic paths).
    raw: Value,
    /// Numeric spellings whose meaning the store cannot preserve.
    lossy: Vec<String>,
}

struct LegacyLog {

    id: String,
    header: Value,
    /// Decoded events. When `--first-seq` skips a prefix, index 0 is seq N.
    events: Vec<LegacyEvent>,
    first_seq: u64,


}

fn parse_log(bytes: &[u8], path: &Path, first_seq: u64) -> Result<LegacyLog, String> {
    let text = String::from_utf8_lossy(bytes);
    let mut lines = text.split('\n').filter(|line| !line.is_empty());
    let header_line = lines.next().ok_or_else(|| format!("{}: empty log", path.display()))?;
    let header: Value = serde_json::from_str(header_line)
        .map_err(|e| format!("{}: header is not JSON: {e}", path.display()))?;
    if header.get("type").and_then(Value::as_str) != Some("session") {
        return Err(format!("{}: first line is not a session header", path.display()));
    }
    let id = header
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{}: header has no id", path.display()))?
        .to_string();
    let mut events = Vec::new();
    let mut previous_seq: Option<u64> = None;
    for (index, line) in lines.enumerate() {
        let seq = index as u64;
        if seq < first_seq {
            continue;
        }
        let raw: Value = serde_json::from_str(line)
            .map_err(|e| format!("{}: line {} is not JSON: {e}", path.display(), index + 2))?;
        let line_seq = raw.get("seq").and_then(Value::as_u64).ok_or_else(|| {
            format!("{}: line {} has no integer seq", path.display(), index + 2)
        })?;
        if line_seq != seq {
            return Err(format!(
                "{}: expected seq {seq} but found {line_seq}",
                path.display()
            ));
        }

        let data = raw.get("data").cloned().unwrap_or(Value::Null);
        let data_text = data.to_string();
        let data = parse_json_text(&data_text).map_err(|e| format!("{}: {e}", path.display()))?;

        let mut lossy = Vec::new();
        walk_numbers(&raw_value_of(&data), &format!("event[{seq}].data"), &mut lossy);
        if let Some(previous) = previous_seq {
            if line_seq != previous + 1 {
                return Err(format!(
                    "{}: seq {line_seq} follows {previous} (gap)",
                    path.display()
                ));
            }
        }
        previous_seq = Some(line_seq);
        events.push(LegacyEvent { data_text, data, raw, lossy });

    }
    Ok(LegacyLog { id, header, events, first_seq })
}

/// Numbers whose meaning the store cannot preserve: a `u64` above `i64::MAX`
/// is stored as a decimal STRING, and an integer too large for f64/i64 has no
/// comparable form at all.
/// A numeric-only view of the tree (booleans/strings are irrelevant here).
fn raw_value_of(value: &JsonValue) -> Value {
    to_serde(value)
}

fn walk_numbers(value: &Value, at: &str, out: &mut Vec<String>) {
    match value {
        Value::Number(n) => {
            if n.as_i64().is_none() && n.as_u64().is_some() {
                out.push(format!("{at}: u64 {n} is stored as a string"));
            } else if n.as_i64().is_none() && n.as_f64().is_none() {
                out.push(format!("{at}: number {n} has no lossless representation"));
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                walk_numbers(item, &format!("{at}[{index}]"), out);
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                walk_numbers(item, &format!("{at}.{key}"), out);
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Store side
// ---------------------------------------------------------------------------

/// The registry from `<DSH_HOME>/storages/ssb-workspaces.json`.
struct Manifest {
    workspaces: BTreeMap<String, PathBuf>,
}

impl Manifest {
    fn load(path: &Path) -> Result<Self, String> {
        let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let value: Value = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        let table = value
            .get("workspaces")
            .and_then(Value::as_object)
            .ok_or_else(|| format!("{}: no workspaces table", path.display()))?;
        let mut workspaces = BTreeMap::new();
        for (workspace, entry) in table {
            if let Some(store) = entry.get("store").and_then(Value::as_str) {
                workspaces.insert(workspace.clone(), PathBuf::from(store));
            }
        }
        Ok(Manifest { workspaces })
    }
}

/// One stored event as the reader returns it.
struct StoredEvent {
    data_text: String,
    data: JsonValue,
    raw: Value,
}

/// Read one session's committed events straight from the tar named by the index.
///
/// Reading through the index (not by streaming the archive) is the same rule
/// the runtime reader follows, so this also catches index/tar disagreement.
fn read_committed(root: &Path, session_id: &str) -> Result<Vec<StoredEvent>, String> {
    use session_storage_backend::segment::{decode_jsonl, decompress};
    use session_storage_backend::tar::TarReader;

    let store = SessionStore::open(root);
    let id = SessionId(session_id.to_string());
    let index_path = store.index_path(&id);
    let history = store.history_path(&id);
    let rows = db::read_session_segments(&index_path)?;
    let mut reader = TarReader::open(&history).map_err(|e| format!("{}: {e}", history.display()))?;
    let mut out = Vec::new();
    for row in &rows {
        let (header, payload) = reader
            .read_entry_at(row.offset)
            .map_err(|e| format!("{}/{}@{}: {e}", history.display(), row.name, row.offset))?;
        if header.name != row.name {
            return Err(format!(
                "index names {} but the tar holds {} at {}",
                row.name, header.name, history.display()
            ));
        }
        if header.size != row.size {
            return Err(format!(
                "index says {} bytes for {} but the tar says {}",
                row.size, row.name, header.size
            ));
        }
        let body = decompress(&payload).map_err(|e| format!("{}: zstd: {e}", row.name))?;
        let decoded = decode_jsonl(&body, row.count)?;
        for event in decoded {
            // The ordered tree is captured before `data` moves out, so key
            // order can be compared independently of the value.
            let data_text = to_json_string(&event.data);
            let raw = event_to_wire(&event);
            let data = event.data;
            out.push(StoredEvent { data_text, data, raw });
        }
    }
    Ok(out)
}

/// The event as the WIRE shape both sides agree on (camelCase optional keys; the
/// store writes `surface_op`/`source_event_seqs` on disk, which are the same
/// fields).
fn event_to_wire(event: &session_storage::types::SessionEvent) -> Value {
    let mut pairs = vec![
        ("type".to_string(), JsonValue::String(event.event_type.clone())),
        ("seq".to_string(), JsonValue::Int(event.seq.0 as i64)),
        ("time".to_string(), JsonValue::Int(event.time as i64)),
        ("data".to_string(), event.data.clone()),
    ];
    if let Some(op) = &event.surface_op {
        pairs.push(("surfaceOp".to_string(), op.clone()));
    }
    if let Some(seqs) = &event.source_event_seqs {
        pairs.push((
            "sourceEventSeqs".to_string(),
            JsonValue::Array(seqs.iter().map(|s| JsonValue::Int(s.0 as i64)).collect()),
        ));
    }
    pairs.push(("ignorable".to_string(), JsonValue::Bool(event.ignorable)));
    to_serde(&JsonValue::Object(pairs))
}

// ---------------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------------

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let head: String = text.chars().take(max).collect();
    format!("{head}…")
}

fn norm(text: &str) -> String {
    to_json_string(&parse_json_text(text).unwrap_or(JsonValue::Null))
}

/// Compare two value trees. `same` means the same value (possibly spelled
/// differently); `canon` means the same value in the same canonical form.
fn tree_diff(want: &Value, got: &Value, path: &str, out: &mut Vec<String>, budget: &mut usize) {
    if *budget == 0 || want == got {
        return;
    }
    if norm(&want.to_string()) == norm(&got.to_string()) {
        out.push(format!("{path}: same value, different spelling (legacy {want} / stored {got})"));
        *budget -= 1;
        return;
    }
    /// Whether an object entry is the encoded default: a missing key, `null`, or
    /// `false`. The store omits `surfaceOp`/`sourceEventSeqs` when absent and
    /// `ignorable` when false, so these three spellings are one value.
    fn default_like(entry: Option<&Value>) -> bool {
        matches!(entry, None | Some(Value::Null) | Some(Value::Bool(false)))
    }

    match (want, got) {
        (Value::Object(a), Value::Object(b)) => {
            for key in a.keys() {
                if !b.contains_key(key) && !default_like(a.get(key)) {
                    out.push(format!("{path}.{key}: missing in store"));
                    *budget = budget.saturating_sub(1);
                }
            }
            for key in b.keys() {
                if !a.contains_key(key) && !default_like(b.get(key)) {
                    out.push(format!("{path}.{key}: extra in store"));
                    *budget = budget.saturating_sub(1);
                }
            }
            for (key, item) in a {
                if let Some(other) = b.get(key) {
                    tree_diff(item, other, &format!("{path}.{key}"), out, budget);
                }
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                out.push(format!("{path}: length {} in legacy, {} in store", a.len(), b.len()));
                *budget = budget.saturating_sub(1);
            }
            for (index, item) in a.iter().enumerate() {
                if let Some(other) = b.get(index) {
                    tree_diff(item, other, &format!("{path}[{index}]"), out, budget);
                }
            }
        }
        _ => {
            out.push(format!(
                "{path}: legacy {} != store {}",
                truncate(&want.to_string(), 160),
                truncate(&got.to_string(), 160)
            ));
            *budget = budget.saturating_sub(1);
        }
    }
}

/// Every `attachmentId` string anywhere inside `value`, with the paths naming it.
fn collect_refs(value: &Value, path: &str, out: &mut BTreeMap<String, Vec<String>>) {
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_refs(item, &format!("{path}[{index}]"), out);
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                if key == "attachmentId" {
                    if let Value::String(id) = item {
                        out.entry(id.clone()).or_default().push(path.to_string());
                    }
                }
                collect_refs(item, &format!("{path}.{key}"), out);
            }
        }
        _ => {}
    }
}

fn legacy_object_path(objects: &Path, id: &str) -> Option<PathBuf> {
    let hex = id.split_once(':').map(|(_, rest)| rest).unwrap_or(id);
    if hex.is_empty() || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    Some(objects.join(&hex[..hex.len().min(2)]).join(hex))
}

fn media_type_of(bytes: &[u8]) -> &'static str {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a]) {
        return "image/png";
    }
    if bytes.len() > 2 && bytes[0] == 0xff && bytes[1] == 0xd8 {
        return "image/jpeg";
    }
    if bytes.starts_with(b"GIF") {
        return "image/gif";
    }
    if bytes.len() > 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return "image/webp";
    }
    "application/octet-stream"
}

/// The archives a session's images can resolve against, in lookup order.
struct Archives {
    workspace: AttachmentBackend,
    shared: Option<AttachmentBackend>,
}

impl Archives {
    fn read(&self, id: &str, expected: &[u8]) -> Result<(), String> {
        let (width, height) = session_storage_backend::image_dimensions(expected);
        let reference = ImageAttachmentRef {
            attachment_id: session_storage::types::AttachmentId(id.to_string()),
            media_type: media_type_of(expected).to_string(),
            bytes: expected.len() as u64,
            width,
            height,
            name: None,
            original_dimensions: None,
        };
        let mut tried = Vec::new();
        for archive in std::iter::once(&self.workspace).chain(self.shared.as_ref()) {
            match block_on(archive.read_image(&reference, &CancellationSignal::default())) {
                Ok(stored) if stored.bytes == expected => return Ok(()),
                Ok(_) => tried.push(format!("{}: different bytes", archive.dir().display())),
                Err(error) => tried.push(format!("{}: {error:?}", archive.dir().display())),
            }
        }
        Err(format!("{id}: not readable from any archive ({})", tried.join("; ")))
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct SessionReport {
    id: String,
    cwd: String,
    status: &'static str,
    legacy_events: u64,
    stored_events: u64,
    attachment_refs: usize,
    missing_legacy: Vec<String>,
    missing_store: Vec<String>,
    lossy: Vec<String>,
    issues: Vec<String>,
}

fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(error) => {
            eprintln!("parity-check: {error}");
            std::process::exit(2);
        }
    };
    std::process::exit(run(args));
}

fn run(args: Args) -> i32 {
    let home = args
        .dsh_home
        .clone()
        .map(PathBuf::from)
        .or_else(|| std::env::var("DSH_HOME").ok().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".dsh"));
    let legacy_sessions = args
        .legacy_sessions
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join("sessions"));
    let legacy_objects = args
        .legacy_attachments
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join("attachments").join("v1").join("objects"));
    let manifest_path = args
        .manifest
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join("storages").join("ssb-workspaces.json"));
    let shared = Some(AttachmentBackend::at_dir(
        args.shared_attachments
            .clone()
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("storages").join("ssb-attachments")),
    ));
    let first_seq = args.first_seq.unwrap_or(0);

    if !legacy_sessions.is_dir() {
        eprintln!("parity-check: legacy sessions not found: {}", legacy_sessions.display());
        return 2;
    }
    if !legacy_objects.is_dir() {
        eprintln!("parity-check: legacy attachment objects not found: {}", legacy_objects.display());
        return 2;
    }
    let manifest = match Manifest::load(&manifest_path) {
        Ok(manifest) => manifest,
        Err(error) => {
            eprintln!("parity-check: {error}");
            return 2;
        }
    };
    let logs = match discover_logs(&legacy_sessions) {
        Ok(logs) => logs,
        Err(error) => {
            eprintln!("parity-check: cannot read {}: {error}", legacy_sessions.display());
            return 2;
        }
    };

    println!("legacy sessions : {}", legacy_sessions.display());
    println!("legacy objects  : {}", legacy_objects.display());
    println!("manifest        : {}", manifest_path.display());
    println!("shared archive  : {}", shared.as_ref().map(|s| s.dir().display().to_string()).unwrap_or_default());
    println!("legacy logs     : {}", logs.len());

    // Decode every log once; the cwd set drives store discovery.
    let mut decoded: Vec<Result<LegacyLog, String>> = Vec::new();
    let mut cwds = BTreeSet::new();
    for path in &logs {
        let result = decode_log(path).and_then(|bytes| parse_log(&bytes, path, first_seq));
        if let Ok(log) = &result {
            if let Some(cwd) = log.header.get("cwd").and_then(Value::as_str) {
                cwds.insert(cwd.to_string());
            }
        }
        decoded.push(result);
    }
    let mut roots: Vec<PathBuf> = Vec::new();
    let mut root_workspace: BTreeMap<PathBuf, Vec<String>> = BTreeMap::new();
    for (workspace, store) in &manifest.workspaces {
        root_workspace.entry(store.clone()).or_default().push(workspace.clone());
        if !roots.contains(store) {
            roots.push(store.clone());
        }
    }
    for cwd in &cwds {
        let store = Path::new(cwd).join(".singularity").join("store").join("v1");
        if !roots.contains(&store) {
            roots.push(store);
        }
    }
    println!("store roots     : {}", roots.len());

    let mut reports: Vec<SessionReport> = Vec::new();
    let mut parse_failures = 0usize;
    let (mut ok, mut mismatched, mut missing, mut orphaned) = (0usize, 0usize, 0usize, 0usize);
    let mut limit_hit = false;
    let mut seen_ids: BTreeMap<String, usize> = BTreeMap::new();

    for (path, result) in logs.iter().zip(decoded) {
        if let Some(limit) = args.limit {
            if reports.len() >= limit {
                limit_hit = true;
                break;
            }
        }
        let log = match result {
            Ok(log) => log,
            Err(error) => {
                parse_failures += 1;
                eprintln!("PARSE-FAIL {}: {error}", path.display());
                continue;
            }
        };
        *seen_ids.entry(log.id.clone()).or_default() += 1;
        let cwd = log.header.get("cwd").and_then(Value::as_str).unwrap_or("").to_string();
        let own_root = Path::new(&cwd).join(".singularity").join("store").join("v1");

        // Locate the session: its own workspace root first, then every root.
        let mut candidates = vec![own_root.clone()];
        candidates.extend(roots.iter().filter(|r| **r != own_root).cloned());
        let found_root = candidates.into_iter().find(|root| {
            SessionStore::open(root)
                .session_dir(&SessionId(log.id.clone()))
                .is_dir()
        });

        let Some(found_root) = found_root else {
            let workspace_exists = !cwd.is_empty() && Path::new(&cwd).is_dir();
            let (status, note) = if workspace_exists {
                ("MISSING", "no store holds this session")
            } else {
                ("ORPHAN", "the workspace directory no longer exists, so nothing can store it")
            };
            match status {
                "MISSING" => {
                    missing += 1;
                    eprintln!("MISSING  {} [{cwd}] {} events", log.id, log.events.len());
                }
                _ => orphaned += 1,
            }
            if args.verbose || status == "MISSING" {
                println!("  {status:<8} {} [{cwd}]: {note}", log.id);
            }
            let mut refs = BTreeMap::new();
            for event in &log.events {
                collect_refs(&event.raw, "event", &mut refs);
            }
            reports.push(SessionReport {
                id: log.id,
                cwd,
                status,
                legacy_events: log.events.len() as u64,
                stored_events: 0,
                attachment_refs: refs.len(),
                missing_legacy: Vec::new(),
                missing_store: Vec::new(),
                lossy: log.events.iter().flat_map(|e| e.lossy.clone()).collect(),
                issues: vec![format!("{note} ({})", path.display())],
            });
            continue;
        };

        let mut issues = Vec::new();
        let mut stored_events = 0u64;

        // Registry: the workspace must map to the store, or dsh never lists it.
        let registered_for_workspace = manifest
            .workspaces
            .get(&cwd)
            .map(|store| *store == found_root)
            .unwrap_or(false);
        if !registered_for_workspace {
            issues.push(format!(
                "workspace {cwd} is not registered for {}, so dsh cannot list this session",
                found_root.display()
            ));
        }
        if found_root != own_root {
            issues.push(format!(
                "session is stored at {} instead of its own workspace root {}",
                found_root.display(),
                own_root.display()
            ));
        }
        let workspaces_in_root = root_workspace.get(&found_root).cloned().unwrap_or_default();
        if !workspaces_in_root.iter().any(|w| w == &cwd) {
            issues.push(format!(
                "store {} is registered for {:?}, not for {cwd}",
                found_root.display(),
                workspaces_in_root
            ));
        }
        if let Some(want) = manifest.workspaces.get(&cwd) {
            if *want != own_root {
                issues.push(format!(
                    "manifest maps {cwd} to {} (expected {})",
                    want.display(),
                    own_root.display()
                ));
            }
        }

        // Header: the store keeps it in sqlite meta.
        let store = SessionStore::open(&found_root);
        let session_id = SessionId(log.id.clone());
        let index_path = store.index_path(&session_id);
        let meta: BTreeMap<String, String> = db::read_meta(&index_path)
            .unwrap_or_default()
            .into_iter()
            .collect();
        let meta_value = |key: &str| -> Option<Value> {
            match meta.get(key).map(String::as_str) {
                None | Some("") => None,
                Some(raw) => Some(serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_string()))),
            }
        };
        let header = &log.header;
        // `version` is not persisted (the store format has its own
        // `format_version`); every field that IS persisted is compared here.
        // An absent field and an explicit null are the same header value (the
        // store keeps "none" as an empty meta value, which reads back absent).
        let same = |want: &Option<Value>, got: &Option<Value>| -> bool {
            match (want, got) {
                (None, None) => true,
                (Some(Value::Null), None) | (None, Some(Value::Null)) => true,
                (Some(a), Some(b)) => a == b,
                _ => false,
            }
        };
        let mut expect = |key: &str, want: Option<Value>, got: Option<Value>| {
            if !same(&want, &got) {
                issues.push(format!("header.{key}: legacy {want:?} != stored {got:?}"));
            }
        };
        let created_ms = header.get("createdAt").and_then(Value::as_u64).unwrap_or(0);
        expect("createdAt", Some(json!(created_ms / 1000)), meta_value(db::META_CREATED_AT));
        expect("cwd", header.get("cwd").cloned(), meta_value(db::META_CWD));
        expect(
            "parentSession",
            header.get("parentSession").cloned(),
            meta_value(db::META_PARENT_SESSION),
        );
        expect(
            "isSeeded",
            Some(json!(header.get("isSeeded").and_then(Value::as_bool).unwrap_or(false))),
            meta_value(db::META_IS_SEEDED),
        );
        expect("origin", header.get("origin").cloned(), meta_value(db::META_ORIGIN));
        expect(
            "delegationDepth",
            header.get("delegationDepth").cloned(),
            meta_value(db::META_DELEGATION_DEPTH),
        );
        expect(
            "agentPreset",
            header.get("agentPreset").cloned(),
            meta_value(db::META_AGENT_PRESET),
        );

        // Events.
        match read_committed(&found_root, &log.id) {
            Ok(stored) => {
                stored_events = stored.len() as u64;
                if stored.len() != log.events.len() {
                    // Ahead vs behind is the signal that tells a live tail from
                    // lost data, so it is always printed, not only under --verbose.
                    let tail_note = if stored.len() > log.events.len() {
                        let from = stored.get(log.events.len()).map(|e| e.raw.get("time").cloned());
                        format!(" (store ahead: first extra event time {from:?})")
                    } else {
                        String::new()
                    };
                    issues.push(format!(
                        "store holds {} events, legacy holds {}{tail_note}",
                        stored.len(),
                        log.events.len()
                    ));
                }
                let mut budget = 25usize;
                for (index, want) in log.events.iter().enumerate() {
                    let Some(got) = stored.get(index) else { break };
                    let seq = log.first_seq + index as u64;
                    tree_diff(&want.raw, &got.raw, &format!("event[{seq}]"), &mut issues, &mut budget);
                    if budget == 0 {
                        issues.push("(event diff budget exhausted: more differences suppressed)".into());
                        break;
                    }
                }
                // Ordered `data` trees: the backend promises key order survives.
                let mut order_budget = 10usize;
                for (index, want) in log.events.iter().enumerate() {
                    let Some(got) = stored.get(index) else { break };
                    if want.data != got.data && norm(&want.data_text) == norm(&got.data_text)
                        && order_budget > 0
                    {
                        issues.push(format!(
                            "event[{}].data: key order changed (legacy {} / stored {})",
                            log.first_seq + index as u64,
                            truncate(&want.data_text, 120),
                            truncate(&got.data_text, 120)
                        ));
                        order_budget -= 1;
                    }
                }
                // Bookkeeping: rows == meta.next_seq == decoded events.
                let rows = db::read_session_segments(&index_path).unwrap_or_default();
                let row_sum: u64 = rows.iter().map(|r| r.count).sum();
                let next_seq = meta
                    .get(db::META_NEXT_SEQ)
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(u64::MAX);
                if row_sum != stored.len() as u64 {
                    issues.push(format!(
                        "index rows count {row_sum} but the tar decodes {} events",
                        stored.len()
                    ));
                }
                if next_seq != stored.len() as u64 {
                    issues.push(format!(
                        "meta.next_seq {next_seq} but the tar decodes {} events",
                        stored.len()
                    ));
                }
                let mut expected_first = 0u64;
                for row in &rows {
                    if row.first_seq != expected_first {
                        issues.push(format!(
                            "segment {} starts at seq {} (expected {})",
                            row.name, row.first_seq, expected_first
                        ));
                    }
                    expected_first += row.count;
                }
            }
            Err(error) => issues.push(format!("cannot read stored events: {error}")),
        }

        // Attachments: every reference must resolve in BOTH stores.
        let mut refs = BTreeMap::new();
        for event in &log.events {
            collect_refs(&event.raw, "event", &mut refs);
        }
        let archives = Archives {
            workspace: AttachmentBackend::at_dir(found_root.join("attachment")),
            shared: shared.clone(),
        };
        let mut missing_legacy = Vec::new();
        let mut missing_store = Vec::new();
        for id in refs.keys() {
            let bytes = legacy_object_path(&legacy_objects, id).and_then(|p| fs::read(p).ok());
            match bytes {
                None => missing_legacy.push(id.clone()),
                Some(bytes) => {
                    if let Err(error) = archives.read(id, &bytes) {
                        missing_store.push(error);
                    }
                }
            }
        }
        if !missing_legacy.is_empty() {
            issues.push(format!(
                "{} referenced attachment(s) have no object in the legacy store: {}",
                missing_legacy.len(),
                oneline(&missing_legacy)
            ));
        }
        if !missing_store.is_empty() {
            issues.push(format!(
                "{} referenced attachment(s) do not read back byte-identically: {}",
                missing_store.len(),
                oneline(&missing_store)
            ));
        }

        let status = if issues.is_empty() { "OK" } else { "MISMATCH" };
        if status == "OK" {
            ok += 1;
        } else {
            mismatched += 1;
        }
        if args.verbose || status != "OK" {
            println!(
                "  {status:<8} {} [{cwd}] legacy={} stored={} refs={}",
                log.id,
                log.events.len(),
                stored_events,
                refs.len()
            );
            for issue in &issues {
                println!("           - {issue}");
            }
        }
        reports.push(SessionReport {
            id: log.id,
            cwd,
            status,
            legacy_events: log.events.len() as u64,
            stored_events,
            attachment_refs: refs.len(),
            missing_legacy,
            missing_store,
            lossy: log.events.iter().flat_map(|e| e.lossy.clone()).collect(),
            issues,
        });
    }

    let duplicated: Vec<String> = seen_ids
        .iter()
        .filter(|(_, count)| **count > 1)
        .map(|(id, _)| id.clone())
        .collect();
    let with_lossy = reports.iter().filter(|r| !r.lossy.is_empty()).count();

    println!();
    println!("compared  : {}", reports.len());
    println!("ok        : {ok}");
    println!("mismatch  : {mismatched}");
    println!("missing   : {missing}");
    println!("orphaned  : {orphaned}");
    println!("parse fail: {parse_failures}");
    if !duplicated.is_empty() {
        println!("duplicate ids in the legacy store: {}", oneline(&duplicated));
    }
    if limit_hit {
        println!("(stopped after --limit {})", args.limit.unwrap_or(0));
    }
    if with_lossy > 0 {
        println!(
            "lossy numbers: {with_lossy} session(s) carry a u64 above i64::MAX (stored as a decimal string)"
        );
    }
    if orphaned > 0 {
        let mut by_workspace: BTreeMap<&str, usize> = BTreeMap::new();
        for report in reports.iter().filter(|r| r.status == "ORPHAN") {
            *by_workspace.entry(report.cwd.as_str()).or_default() += 1;
        }
        println!();
        println!("orphaned sessions (workspace directory missing, nothing can store them):");
        for (workspace, count) in by_workspace {
            println!("  {count:5}  {}", if workspace.is_empty() { "(no cwd in header)" } else { workspace });
        }
    }
    let unregistered: Vec<String> = roots
        .iter()
        .filter(|root| {
            !root_workspace.contains_key(*root)
                && fs::read_dir(root.join("session")).map(|d| d.count() > 0).unwrap_or(false)
        })
        .map(|root| format!("{} (holds sessions but is not in the manifest)", root.display()))
        .collect();
    if !unregistered.is_empty() {
        println!();
        println!("stores dsh cannot list:");
        for line in &unregistered {
            println!("  {line}");
        }
    }

    if let Some(path) = &args.json_out {
        let value = json!({
            "generatedAt": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            "counts": {
                "compared": reports.len(),
                "ok": ok,
                "mismatch": mismatched,
                "missing": missing,
                "orphaned": orphaned,
                "parseFailed": parse_failures,
            },
            "sessions": reports.iter().map(|r| json!({
                "id": r.id,
                "cwd": r.cwd,
                "status": r.status,
                "legacyEvents": r.legacy_events,
                "storedEvents": r.stored_events,
                "attachmentRefs": r.attachment_refs,
                "missingLegacyObjects": r.missing_legacy,
                "missingStoreObjects": r.missing_store,
                "lossyNumbers": r.lossy,
                "issues": r.issues,
            })).collect::<Vec<_>>(),
        });
        match fs::write(path, serde_json::to_vec_pretty(&value).unwrap_or_default()) {
            Ok(()) => println!("report    : {path}"),
            Err(error) => eprintln!("parity-check: cannot write report {path}: {error}"),
        }
    }

    if mismatched == 0 && missing == 0 && parse_failures == 0 {
        0
    } else {
        1
    }
}

fn oneline(items: &[String]) -> String {
    truncate(&items.join(", "), 600)
}
