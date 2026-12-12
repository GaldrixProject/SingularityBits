//! End-to-end tests for the `parity-check` tool.
//!
//! Each test builds a tiny legacy store (a project directory under a temp root,
//! a multi-frame zstd JSONL log, and one sha256 attachment object), runs the
//! importer into a sandbox `DSH_HOME`, then runs `parity-check` against the
//! same sandbox. The checker must prove parity, and it must fail loudly for
//! each way parity usually breaks.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use session_storage::traits::SessionPersistence;
use session_storage::types::{JsonValue, SessionAccess, SessionEvent, SessionId, SessionSeq};
use session_storage_backend::SessionStore;

/// A temp sandbox: `<root>/home` is the DSH_HOME, `<root>/workspace` a project.
struct Sandbox {
    root: PathBuf,
}

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\x00IEND\xaeB`\x82";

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

impl Sandbox {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!("ssb-parity-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("home").join("sessions")).unwrap();
        fs::create_dir_all(root.join("home").join("attachments").join("v1").join("objects")).unwrap();
        fs::create_dir_all(root.join("workspace")).unwrap();
        Sandbox { root }
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    fn workspace(&self) -> PathBuf {
        self.root.join("workspace")
    }

    fn store(&self) -> PathBuf {
        self.workspace().join(".singularity").join("store").join("v1")
    }

    fn manifest(&self) -> PathBuf {
        self.home().join("storages").join("ssb-workspaces.json")
    }

    fn session_dir(&self, id: &str) -> PathBuf {
        self.store().join("session").join(id)
    }

    /// Write a multi-frame zstd legacy log plus one attachment object.
    fn write_legacy(&self, id: &str, events: usize) {
        let sha = session_storage_backend::sha256_hex(PNG);
        let object = self
            .home()
            .join("attachments")
            .join("v1")
            .join("objects")
            .join(&sha[..2])
            .join(&sha);
        fs::create_dir_all(object.parent().unwrap()).unwrap();
        fs::write(&object, PNG).unwrap();

        let cwd = self.workspace().display().to_string();
        let header = format!(
            r#"{{"type":"session","version":4,"id":"{id}","createdAt":1700000000123,"cwd":"{cwd}","parentSession":null,"isSeeded":false,"origin":null,"delegationDepth":null,"agentPreset":"ptc"}}"#
        );
        let log_dir = self.home().join("sessions").join("--workspace--").join(id);
        fs::create_dir_all(&log_dir).unwrap();

        // One frame per batch, exactly like the legacy writer writes them.
        let mut out: Vec<u8> = zstd::stream::encode_all(format!("{header}\n").as_bytes(), 3).unwrap();
        for seq in 0..events {
            let time = 1_700_000_000 + seq;
            let line = if seq % 3 == 0 {
                format!(
                    r#"{{"type":"user/message","seq":{seq},"time":{time},"data":{{"zeta":{seq},"alpha":[1,2.5,null,"héllo"],"content":[{{"type":"image","attachmentId":"sha256:{sha}","width":1,"height":1,"bytes":{len}}}]}},"ignorable":false}}"#,
                    len = PNG.len()
                )
            } else {
                format!(
                    r#"{{"type":"assistant/message","seq":{seq},"time":{time},"data":{{"text":"event {seq}"}}}}"#
                )
            };
            out.extend_from_slice(&zstd::stream::encode_all(format!("{line}\n").as_bytes(), 3).unwrap());
        }
        fs::write(log_dir.join("session.v4.jsonl.zstd"), &out).unwrap();
    }

    fn migrate(&self) -> Output {
        Command::new(binary("session_storage_dsh_migrate"))
            .arg("--source")
            .arg(self.home().join("sessions"))
            .arg("--dsh-home")
            .arg(self.home())
            .output()
            .expect(&format!("importer runs: {}", binary("session_storage_dsh_migrate").display()))
    }

    fn check(&self) -> Output {
        Command::new(binary("parity-check"))
            .arg("--verbose")
            .arg("--legacy-sessions")
            .arg(self.home().join("sessions"))
            .arg("--legacy-attachments")
            .arg(self.home().join("attachments").join("v1").join("objects"))
            .arg("--manifest")
            .arg(self.manifest())
            .arg("--shared-attachments")
            .arg(self.home().join("storages").join("ssb-attachments"))
            .output()
            .expect("checker runs")
    }

    /// Apply one statement to a store's session index (a damage simulation).
    fn edit_index(&self, id: &str, sql: &str) {
        let conn = rusqlite::Connection::open(self.session_dir(id).join("index.sqlite3")).unwrap();
        conn.execute(sql, []).unwrap();
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Locate one of this crate's binaries.
///
/// `SSB_BIN_DIR` wins when set (it must hold the binaries). Otherwise the
/// search starts at the running test executable and walks up until a REAL
/// executable named `name` appears. The executable check matters: this
/// toolchain also creates a DIRECTORY named after each crate under
/// `<target>/<profile>/build/`, so a plain `exists()` would stop one level too
/// early and try to exec a directory.
fn binary(name: &str) -> PathBuf {
    if let Some(dir) = std::env::var_os("SSB_BIN_DIR") {
        let candidate = PathBuf::from(dir).join(name);
        assert!(candidate.is_file(), "SSB_BIN_DIR does not hold {name}");
        return candidate;
    }
    let exe = std::env::current_exe().expect("test executable path");
    let mut dir = exe.parent().expect("deps directory").to_path_buf();
    while dir.components().count() > 1 {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return candidate;
        }
        dir.pop();
    }
    panic!("missing binary {name}; build it first (`cargo build -p session_storage_dsh_migrate`) or set SSB_BIN_DIR");
}

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

fn migrated_sandbox(name: &str, id: &str, events: usize) -> Sandbox {
    let sandbox = Sandbox::new(name);
    sandbox.write_legacy(id, events);
    let migrated = sandbox.migrate();
    assert!(migrated.status.success(), "import failed: {}", text(&migrated));
    sandbox
}

/// A migrated store passes the check.
#[test]
fn migrated_store_reports_parity() {
    let sandbox = migrated_sandbox("clean", "ses_clean", 40);
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(checked.status.success(), "parity check failed: {report}");
    assert!(report.contains("ok        : 1"), "expected one OK session: {report}");
    assert!(report.contains("refs=1\n"), "attachment refs counted: {report}");
    assert!(!report.contains("lossy numbers"), "no lossy numbers expected: {report}");
}

/// A missing session is not parity.
#[test]
fn missing_session_is_reported() {
    let sandbox = migrated_sandbox("missing", "ses_missing", 5);
    fs::remove_dir_all(sandbox.store().join("session")).unwrap();
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(!checked.status.success(), "missing session must fail: {report}");
    assert!(report.contains("missing   : 1"), "{report}");
}

/// A store behind the legacy log (a lost segment) is not parity.
#[test]
fn truncated_history_is_reported() {
    let sandbox = migrated_sandbox("truncated", "ses_trunc", 30);
    sandbox.edit_index(
        "ses_trunc",
        "DELETE FROM \"index\" WHERE first_seq = (SELECT MAX(first_seq) FROM \"index\")",
    );
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(!checked.status.success(), "truncated store must fail: {report}");
    assert!(report.contains("store holds"), "{report}");
}

/// A store ahead of the legacy log (an event the legacy store never had).
#[test]
fn extra_stored_events_are_reported() {
    let sandbox = migrated_sandbox("extra", "ses_extra", 3);
    let store = SessionStore::open(sandbox.store());
    let id = SessionId("ses_extra".into());
    let mut handle = block_on(store.open(&id, SessionAccess::Write, Default::default())).unwrap();
    block_on(handle.append(vec![SessionEvent {
        event_type: "assistant/message".into(),
        seq: SessionSeq(3),
        time: 1_700_000_099,
        data: JsonValue::Object(vec![("text".into(), JsonValue::String("invented".into()))]),
        surface_op: None,
        source_event_seqs: None,
        ignorable: false,
    }]))
    .unwrap();
    block_on(handle.flush()).unwrap();
    block_on(handle.close()).unwrap();
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(!checked.status.success(), "extra events must fail: {report}");
    assert!(report.contains("store holds 4 events, legacy holds 3"), "{report}");
}

/// A header field the importer dropped is not parity.
#[test]
fn header_drift_is_reported() {
    let sandbox = migrated_sandbox("header", "ses_header", 3);
    sandbox.edit_index("ses_header", "UPDATE meta SET value = '' WHERE key = 'agent_preset'");
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(!checked.status.success(), "header drift must fail: {report}");
    assert!(report.contains("header.agentPreset"), "{report}");
}

/// Attachment bytes must resolve from the store, byte-identically.
#[test]
fn attachment_bytes_must_match() {
    let sandbox = migrated_sandbox("attach", "ses_attach", 4);
    // Empty the store's attachment index: the legacy side still has the
    // object, but the store can no longer serve the bytes the log references.
    let index = sandbox.store().join("attachment").join("index.sqlite3");
    let conn = rusqlite::Connection::open(&index).unwrap();
    conn.execute("DELETE FROM \"index\"", []).unwrap();
    drop(conn);
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(!checked.status.success(), "unreadable attachment must fail: {report}");
    assert!(report.contains("do not read back byte-identically"), "{report}");
}

/// A legacy object missing from the legacy store is reported (the reference
/// dangles on the legacy side; purging it would lose the evidence).
#[test]
fn dangling_legacy_reference_is_reported() {
    let sandbox = migrated_sandbox("dangling", "ses_dangling", 4);
    let objects = sandbox.home().join("attachments").join("v1").join("objects");
    for bucket in fs::read_dir(&objects).unwrap() {
        fs::remove_dir_all(bucket.unwrap().path()).unwrap();
    }
    let checked = sandbox.check();
    let report = text(&checked);
    assert!(!checked.status.success(), "lost legacy object must fail: {report}");
    assert!(report.contains("no object in the legacy store"), "{report}");
}

/// The checker never modifies either store.
#[test]
fn checker_is_read_only() {
    let sandbox = migrated_sandbox("readonly", "ses_ro", 6);
    let before = snapshot(&sandbox.root);
    let checked = sandbox.check();
    assert!(checked.status.success(), "{}", text(&checked));
    assert_eq!(before, snapshot(&sandbox.root), "the checker modified the sandbox");
}

fn snapshot(root: &Path) -> Vec<(PathBuf, u64)> {
    fn walk(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
        for entry in fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push((path.clone(), fs::metadata(&path).map(|m| m.len()).unwrap_or(0)));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &mut out);
    out.sort();
    out
}
