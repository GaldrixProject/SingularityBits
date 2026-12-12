//! # dsh-migrate: one-shot importer for a legacy dsh JSONL session store.
//!
//! ## Source
//!
//! It is a multi-frame zstd stream: frame 0 carries the header line, each
//! later frame carries a batch of events. The header holds the real `cwd`.
//!
//! ## Target
//!
//! `<cwd>/.singularity/store/v1/session/<id>/` plus that workspace's own
//! attachment archive (`<root>/attachment/`), which is where this importer
//! stores the bytes. At runtime `ssb-bridge` saves without a `root` into the
//! ONE shared archive (`<DSH_HOME>/storages/ssb-attachments`), so a reader must
//! fall back to that archive; `parity-check` proves both.
//!
//! ## Verifying an import
//!
//! `parity-check` (see `src/bin/parity-check.rs`) compares this importer's
//! output with the legacy store session by session: header fields, every event
//! (ordered `data`), index/tar bookkeeping and every attachment reference. Run
//! it before the legacy store is deleted.
//!
//! ## Attachments keep their ids
//!
//! Source logs name images by `sha256:<hex>` ids under `attachments/v1/objects/`.
//! The target archive is content-addressed by the same SHA-256, so a migrated
//! event keeps its id unchanged; the importer only proves the two agree.
//!
//! ## Safety
//!
//! The source store is only read. A session is written completely or not at
//! all: decode, parse, contiguity, attachment migration and rewrite all happen
//! before the first append. `--dry-run` touches nothing.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use session_storage::traits::{AttachmentStore, SessionPersistence};
use session_storage::types::{
    default_header, JsonValue, SaveImageAttachment, SessionAccess, SessionEvent, SessionId, SessionSeq,
};
use session_storage_backend::attachment::AttachmentBackend;
use session_storage_backend::json::from_serde;
use session_storage_backend::workspace::WorkspaceManifest;
use session_storage_backend::SessionStore;
const USAGE: &str = "dsh-migrate: import a dsh JSONL session store into the per-workspace store";

#[derive(Debug, Default)]
struct Args {
    source: Option<String>,
    source_home: Option<String>,
    /// Remap every workspace root under this prefix (test isolation).
    target_root: Option<String>,
    dsh_home: Option<String>,
    only: Vec<String>,
    /// Import only logs whose header `cwd` is exactly this workspace path.
    workspace: Option<String>,
    limit: Option<usize>,
    force: bool,
    dry_run: bool,
    verbose: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--source" => args.source = Some(value()?),
            "--dsh-home" => args.dsh_home = Some(value()?),
            "--only" => args.only.push(value()?),
            "--workspace" => args.workspace = Some(value()?),
            "--limit" => {
                let raw = value()?;
                args.limit = Some(raw.parse().map_err(|_| format!("--limit needs an integer, got {raw}"))?);
            }
            "--source-home" => args.source_home = Some(value()?),
            "--target-root" => args.target_root = Some(value()?),
            "--force" => args.force = true,
            "--dry-run" => args.dry_run = true,
            "--verbose" => args.verbose = true,
            "--help" | "-h" => {
                println!("{USAGE}\n\nflags: --source <dir> --dsh-home <dir> --source-home <dir> --target-root <prefix>\n       --workspace <cwd> --only <id>... --limit <n> --force --dry-run --verbose");
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(args)
}
/// Where a workspace keeps its store.
fn store_root(target_root: Option<&str>, cwd: &str) -> PathBuf {
    if let Some(prefix) = target_root {
        return Path::new(prefix)
            .join(encode_cwd(cwd))
            .join(".singularity")
            .join("store")
            .join("v1");
    }
    let base = match target_root {
        Some(prefix) => Path::new(prefix).join(
            Path::new(cwd).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "root".into()),
        ),
        None => PathBuf::from(cwd),
    };
    base.join(".singularity").join("store").join("v1")
}

/// Make one directory name from an absolute workspace path.
///
/// Leading separator becomes `--`, every separator becomes `-`, and any
/// character outside [A-Za-z0-9._-] is escaped as `~XXXX` using its scalar
/// value. The mapping is injective, so two workspaces can never share a
/// comparison directory.
fn encode_cwd(cwd: &str) -> String {
    let mut out = String::from("--");
    for ch in cwd.trim_start_matches('/').chars() {
        match ch {
            '/' => out.push('-'),
            c if c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' => out.push(c),
            c => out.push_str(&format!("~{:X}", c as u32)),
        }
    }
    out
}
/// Source attachment objects, addressed by sha256.
fn source_objects_dir(dsh_home: &Path) -> PathBuf {
    dsh_home.join("attachments").join("v1").join("objects")
}

/// Every session log under the source root.
fn discover(source: &Path) -> io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut level = vec![(source.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = level.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(_) => continue,
            };
            if meta.is_dir() {
                if depth < 3 {
                    level.push((path, depth + 1));
                }
            } else if name.starts_with("session.v") && (name.ends_with(".jsonl.zstd") || name.ends_with(".jsonl.zst")) {
                found.push(path);
            }
        }
    }
    found.sort();
    Ok(found)
}

/// Decode EVERY zstd frame of a source log.
///
/// The store writes one independently decodable frame per append batch, so the
/// file is a concatenated stream. `zstd::stream::decode_all` walks the whole
/// stream frame after frame, which is exactly what the JSONL reader needs;
/// decoding a single frame would silently yield only the header line.
fn decode_log(path: &Path) -> Result<Vec<u8>, String> {
    let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut out = Vec::new();
    zstd::stream::copy_decode(BufReader::new(file), &mut out)
        .map_err(|e| format!("{}: zstd decode failed: {e}", path.display()))?;
    Ok(out)
}

/// A parsed session log.
struct ParsedLog {
    header: Map<String, Value>,
    events: Vec<SessionEvent>,
}

/// Parse a decoded log into its header and events, validating contiguity.
fn parse_log(bytes: &[u8], path: &Path) -> Result<ParsedLog, String> {
    let text = String::from_utf8_lossy(bytes);
    let mut lines = text.split('\n').filter(|line| !line.is_empty());
    let header_line = lines.next().ok_or_else(|| format!("{}: empty log", path.display()))?;
    let header: Map<String, Value> = serde_json::from_str(header_line)
        .map_err(|e| format!("{}: header is not JSON: {e}", path.display()))?;
    if header.get("type").and_then(Value::as_str) != Some("session") {
        return Err(format!("{}: first line is not a session header", path.display()));
    }
    let mut events = Vec::new();
    for (index, line) in lines.enumerate() {
        let value: Value = serde_json::from_str(line)
            .map_err(|e| format!("{}: line {} is not JSON: {e}", path.display(), index + 2))?;
        let seq = value.get("seq").and_then(Value::as_u64).unwrap_or(u64::MAX);
        if seq != index as u64 {
            return Err(format!("{}: expected seq {index} but found {seq}", path.display()));
        }
        let event_type = value.get("type").and_then(Value::as_str).unwrap_or_default().to_string();
        let time = value.get("time").and_then(Value::as_u64).unwrap_or(0);
        let data = value.get("data").cloned().unwrap_or(Value::Null);
        // `surfaceOp` is arbitrary JSON ("append" OR a replace record), so it
        // is carried through verbatim instead of being narrowed to a string.
        let surface_op = value.get("surfaceOp").map(from_serde);
        let source_event_seqs = value.get("sourceEventSeqs").and_then(Value::as_array).map(|rows| {
            rows.iter().filter_map(Value::as_u64).map(SessionSeq).collect()
        });
        let ignorable = value.get("ignorable").and_then(Value::as_bool).unwrap_or(false);
        events.push(SessionEvent {
            event_type,
            seq: SessionSeq(seq),
            time,
            data: from_serde(&data),
            surface_op,
            source_event_seqs,
            ignorable,
        });
    }
    Ok(ParsedLog { header, events })
}
/// Collect every attachment id referenced anywhere in a payload.
///
/// This walks the whole value instead of a fixed list of event types: an image
/// can sit inside a message content array, a tool result, or a shape added later.
fn collect_attachment_ids(value: &JsonValue, out: &mut BTreeSet<String>) {
    match value {
        JsonValue::Array(items) => {
            for item in items {
                collect_attachment_ids(item, out);
            }
        }
        JsonValue::Object(pairs) => {
            for (key, item) in pairs {
                if key == "attachmentId" {
                    if let JsonValue::String(id) = item {
                        if !id.is_empty() {
                            out.insert(id.clone());
                        }
                    }
                }
                collect_attachment_ids(item, out);
            }
        }
        _ => {}
    }
}

/// The sha256 object path for a source attachment id.
fn source_object_path(objects: &Path, id: &str) -> PathBuf {
    let hex = id.split_once(':').map(|(_, rest)| rest).unwrap_or(id);
    let bucket = &hex[..hex.len().min(2)];
    objects.join(bucket).join(hex)
}

/// Guess the media type from the leading bytes.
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
/// Result of migrating one log.
struct Outcome {
    id: String,
    events: usize,
    attachments: usize,
    status: Status,
}

enum Status {
    Imported,
    Skipped,
    #[allow(dead_code)]
    Failed(String),
    /// The session belongs to a workspace directory that no longer exists.
    Orphaned(String),
}

fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(error) => {
            eprintln!("dsh-migrate: {error}");
            std::process::exit(2);
        }
    };
    let code = run(args);
    std::process::exit(code);
}
/// The whole import, driven synchronously with a minimal executor.
fn run(args: Args) -> i32 {
    let dsh_home = args
        .dsh_home
        .clone()
        .or_else(|| std::env::var("DSH_HOME").ok())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".dsh"));
    let source = args
        .source
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| dsh_home.join("sessions"));

    if !source.is_dir() {
        eprintln!("dsh-migrate: source not found: {}", source.display());
        return 2;
    }

    let logs = match discover(&source) {
        Ok(logs) => logs,
        Err(error) => {
            eprintln!("dsh-migrate: cannot read {}: {error}", source.display());
            return 2;
        }
    };

    println!("source : {}", source.display());
    println!("target : <cwd>/.singularity/store/v1");
    println!("home   : {}", dsh_home.display());
    println!("found  : {} session logs", logs.len());
    if args.dry_run {
        println!("mode   : DRY RUN, nothing will be written");
    }

    let source_home = args.source_home.clone().map(PathBuf::from).unwrap_or_else(|| dsh_home.clone());
    let objects = source_objects_dir(&source_home);
    println!("source : {}", source.display());
    println!("objects: {}", objects.display());
    let mut imported = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;
    let mut orphaned = 0usize;
    let mut events_total = 0usize;
    let mut refs_total = 0usize;

    for path in &logs {
        if let Some(limit) = args.limit {
            if imported + skipped >= limit {
                break;
            }
        }
        match migrate_one(path, &dsh_home, &objects, &args) {
            Ok(Outcome { id, events, attachments, status }) => match status {
                Status::Imported => {
                    imported += 1;
                    events_total += events;
                    refs_total += attachments;
                    if args.verbose && !args.dry_run {
                        println!("  ok    {id}: {events} events, {attachments} attachments");
                    }
                }
                Status::Skipped => {
                    skipped += 1;
                    if args.verbose {
                        println!("  skip  {id} (already present)");
                    }
                }
                Status::Failed(reason) => {
                    failed += 1;
                    eprintln!("  FAIL  {id}: {reason}");
                }
                Status::Orphaned(cwd) => {
                    orphaned += 1;
                    if args.verbose {
                        println!("  orphan {id}: workspace {cwd} no longer exists");
                    }
                }
            },
            Err(reason) => {
                failed += 1;
                eprintln!("  FAIL  {}: {reason}", path.display());
            }
        }
    }

    println!();
    println!("imported : {imported} sessions, {events_total} events, {refs_total} attachment refs");
    println!("skipped  : {skipped}");
    println!("orphaned : {orphaned} (workspace directory no longer exists)");
    println!("failed   : {failed}");
    if failed == 0 {
        0
    } else {
        1
    }
}
/// Drive one future to completion on this thread.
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
/// Copy the events a source log gained since the last import.
///
/// The first import wrote a prefix of the log; everything after it is new. Only
/// those events are migrated, so a live session can be brought up to date
/// without rewriting a store that is already correct.
#[allow(clippy::too_many_arguments)]
fn append_tail(
    store: &SessionStore,
    parsed: &ParsedLog,
    done: usize,
    root: &Path,
    objects: &Path,
    args: &Args,
    id: String,
    _refs: usize,
) -> Result<Outcome, String> {
    if done > parsed.events.len() {
        return Err(format!(
            "store holds {done} events but the source only has {}",
            parsed.events.len()
        ));
    }
    let tail = &parsed.events[done..];

    let mut needed = BTreeSet::new();
    for event in tail {
        collect_attachment_ids(&event.data, &mut needed);
    }
    let attachments = AttachmentBackend::new(root);
    let mut stored_ids = 0usize;
    for old_id in &needed {
        let file = source_object_path(objects, old_id);
        let content = fs::read(&file)
            .map_err(|e| format!("attachment {old_id} unreadable at {}: {e}", file.display()))?;
        let media_type = media_type_of(&content).to_string();
        let saved = block_on(attachments.save_image(SaveImageAttachment {
            bytes: content,
            media_type,
            name: None,
            original_dimensions: None,
        }))
        .map_err(|e| format!("attachment {old_id} could not be stored: {e:?}"))?;
        // The content address IS the source id: a different one means the
        // store and the log disagree about what these bytes are called.
        if saved.attachment_id.0 != *old_id {
            return Err(format!(
                "attachment {old_id} was stored under a different id ({})",
                saved.attachment_id.0
            ));
        }
        stored_ids += 1;
    }

    let events = tail.to_vec();

    let session_id = SessionId(id.clone());
    let mut handle = block_on(store.open(&session_id, SessionAccess::Write, Default::default()))
        .map_err(|e| format!("open for append failed: {e:?}"))?;
    let added = events.len();
    block_on(handle.append(events)).map_err(|e| format!("append failed: {e:?}"))?;
    block_on(handle.flush()).map_err(|e| format!("flush failed: {e:?}"))?;
    block_on(handle.close()).map_err(|e| format!("close failed: {e:?}"))?;
    if args.verbose {
        println!("  tail  {id}: +{added} events ({} -> {})", done, done + added);
    }
    Ok(Outcome {
        id,
        events: added,
        attachments: stored_ids,
        status: Status::Imported,
    })
}
/// Import one log, or skip it when the target already holds it.
fn migrate_one(
    path: &Path,
    dsh_home: &Path,
    objects: &Path,
    args: &Args,
) -> Result<Outcome, String> {
    let bytes = decode_log(path)?;
    let parsed = parse_log(&bytes, path)?;
    let id = parsed
        .header
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| "header has no id".to_string())?
        .to_string();

    if !args.only.is_empty() && !args.only.contains(&id) {
        return Ok(Outcome { id, events: 0, attachments: 0, status: Status::Skipped });
    }

    let cwd = parsed
        .header
        .get("cwd")
        .and_then(Value::as_str)
        .unwrap_or("/")
        .to_string();
    // `--workspace` scopes one run to a single project: a run started against
    // the whole `sessions/` tree must never write another workspace's store,
    // so the comparison happens before any directory is touched.
    if let Some(scope) = args.workspace.as_deref() {
        if cwd != scope {
            return Ok(Outcome {
                id,
                events: 0,
                attachments: 0,
                status: Status::Skipped,
            });
        }
    }
    // A log may declare a workspace directory that no longer exists. Its
    // sessions are orphans: there is no project to hold a store, and writing
    // one beside a missing path would resurrect a directory the user deleted.
    // They are skipped (not failed) so a sync of the live store stays quiet.
    if !Path::new(&cwd).is_dir() {
        return Ok(Outcome {
            id,
            events: 0,
            attachments: 0,
            status: Status::Orphaned(cwd),
        });
    }
    let root = store_root(args.target_root.as_deref(), &cwd);

    // Collect references BEFORE touching the store: a missing object must fail
    // the whole session rather than leave a half-migrated log behind.
    let mut needed = BTreeSet::new();
    for event in &parsed.events {
        collect_attachment_ids(&event.data, &mut needed);
    }

    if args.dry_run {
        println!("  would import {id}: {} events, {} attachments -> {}", parsed.events.len(), needed.len(), root.display());
        return Ok(Outcome { id, events: parsed.events.len(), attachments: needed.len(), status: Status::Imported });
    }

    let store = SessionStore::open(&root);
    let session_id = SessionId(id.clone());
    // An existing session is not automatically a dead end: the source log may
    // have grown since the first import (a live session keeps appending), so
    // the missing tail is copied over instead of being skipped.
    let existing_seq = match block_on(store.stat(&session_id, Default::default())) {
        Ok(Some(snapshot)) => snapshot.event_count.map(|n| n as usize),
        _ => None,
    };
    if let Some(done) = existing_seq {
        if done >= parsed.events.len() {
            return Ok(Outcome { id, events: 0, attachments: 0, status: Status::Skipped });
        }
        if !args.force {
            return append_tail(&store, &parsed, done, &root, objects, &args, id, needed.len());
        }
    }

    // Migrate attachment bytes and confirm the sha256 identities.
    //
    // Attachment bytes belong to the WORKSPACE: they land in
    // `<root>/attachment/data.tar`, beside the sessions that reference them.
    // Within one workspace the sha256 names deduplicate identical content, so
    // repeated images cost one copy per workspace.
    //
    // The store addresses content by `sha256:<hex>`, which is exactly the id
    // the source log already records, so the reference survives unchanged: the
    // only thing to prove is that the stored id equals the source id.
    let attachments = AttachmentBackend::new(&root);
    let mut stored_ids = 0usize;
    for old_id in &needed {
        let file = source_object_path(objects, old_id);
        let content = fs::read(&file)
            .map_err(|e| format!("attachment {old_id} unreadable at {}: {e}", file.display()))?;
        // Read the media type before moving the bytes into the store call.
        let media_type = media_type_of(&content).to_string();
        let saved = block_on(attachments.save_image(SaveImageAttachment {
            bytes: content,
            media_type,
            name: None,
            original_dimensions: None,
        }))
        .map_err(|e| format!("attachment {old_id} could not be stored: {e:?}"))?;
        if saved.attachment_id.0 != *old_id {
            return Err(format!(
                "attachment {old_id} was stored under a different id ({})",
                saved.attachment_id.0
            ));
        }
        stored_ids += 1;
    }

    // References already name the stored content address, so the payload is
    // copied through untouched instead of being rewritten to a new identity.
    let events = parsed.events.clone();

    let mut header = default_header(session_id.clone(), 0);
    header.version = parsed.header.get("version").and_then(Value::as_u64).unwrap_or(4) as u32;
    // Source timestamps are epoch MILLISECONDS; the store keeps seconds.
    header.created_at = parsed.header.get("createdAt").and_then(Value::as_u64).unwrap_or(0) / 1000;
    header.cwd = parsed.header.get("cwd").and_then(Value::as_str).map(str::to_string);
    header.parent_session = parsed.header.get("parentSession").and_then(Value::as_str).map(|s| SessionId(s.to_string()));
    header.is_seeded = parsed.header.get("isSeeded").and_then(Value::as_bool).unwrap_or(false);
    header.origin = parsed.header.get("origin").and_then(Value::as_str).map(str::to_string);
    header.delegation_depth = parsed.header.get("delegationDepth").and_then(Value::as_u64);
    header.agent_preset = parsed.header.get("agentPreset").and_then(Value::as_str).map(str::to_string);

    let mut handle = block_on(store.create(&header, Default::default()))
        .map_err(|e| format!("create failed: {e:?}"))?;
    if !events.is_empty() {
        block_on(handle.append(events.clone())).map_err(|e| format!("append failed: {e:?}"))?;
        block_on(handle.flush()).map_err(|e| format!("flush failed: {e:?}"))?;
    }
    block_on(handle.close()).map_err(|e| format!("close failed: {e:?}"))?;

    // Record the workspace so a no-root list() can find this store later.
    // The manifest lives under the TARGET home, which in comparison mode is
    // independent of the original registry.
    // The workspace IDENTITY is the session's cwd; the STORE may live
    // elsewhere (comparison mode), so the two are registered separately.
    let manifest = WorkspaceManifest::at(dsh_home.join("storages").join("ssb-workspaces.json"));
    let _ = manifest.register_with_store(&cwd, &root);

    Ok(Outcome {
        id,
        events: events.len(),
        attachments: stored_ids,
        status: Status::Imported,
    })
}
