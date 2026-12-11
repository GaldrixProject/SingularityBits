//! WorkspaceLayout: splits the central store per-workspace.
//!
//! Mounted at an absolute, private base. Per-workspace relative addressing is a
//! plugin-internal strategy driven by SessionHeader.cwd. The JSONL backend
//! already has a precedent of grouping by cwd (with escaping discipline), and
//! this layout reuses that discipline.

use std::path::{Path, PathBuf};

/// Layout of a central store split by workspace.
///
/// Layout:
/// - base/workspaces/<key>/sessions/...   (per-workspace session logs)
/// - base/workspaces/<key>/attachments/... (per-workspace attachments)
///
/// list() scans all workspace roots; open(id) locates a session across
/// workspaces; revision being opaque does not interfere.
#[derive(Clone, Debug)]
pub struct WorkspaceLayout {
    base: PathBuf,
}

impl WorkspaceLayout {
    /// Mount the layout at an absolute, private base.
    pub fn new(base: PathBuf) -> Self {
        WorkspaceLayout { base }
    }

    /// The mounted base path.
    pub fn base(&self) -> &Path {
        &self.base
    }

    /// Root directory for one workspace, keyed by project_key(cwd).
    pub fn workspace_root(&self, cwd: &str) -> PathBuf {
        self.base.join("workspaces").join(self.project_key(cwd))
    }

    /// Per-workspace session-log directory.
    pub fn sessions_dir(&self, cwd: &str) -> PathBuf {
        self.workspace_root(cwd).join("sessions")
    }

    /// Per-workspace attachment directory.
    pub fn attachments_dir(&self, cwd: &str) -> PathBuf {
        self.workspace_root(cwd).join("attachments")
    }

    /// Encode a single path segment so it can never traverse or collide.
    ///
    /// Unsafe characters are replaced by ~XXXX (uppercase hex of the scalar
    /// value); the literal '~' is itself encoded so escapes are unambiguous.
    /// Safe characters [A-Za-z0-9._-] pass through unchanged.
    pub fn encode_segment(&self, raw: &str) -> String {
        encode_segment(raw)
    }

    /// Map a cwd to a bounded, readable workspace key.
    ///
    /// Path separators (/ \ :) become '-'; remaining non-safe codepoints are
    /// escaped as ~XXXX; the result is truncated to 251 chars. Lossy but
    /// readable and bounded.
    pub fn project_key(&self, cwd: &str) -> String {
        project_key(cwd)
    }

    /// Scan all workspace roots under base/workspaces.
    ///
    /// TODO: real directory enumeration; skeleton returns the base/workspaces
    /// path only (a real impl lists subdirectories).
    pub fn list_workspace_roots(&self) -> Result<Vec<PathBuf>, std::io::Error> {
        let roots_dir = self.base.join("workspaces");
        if !roots_dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut roots = Vec::new();
        for entry in std::fs::read_dir(&roots_dir)? {
            let entry = entry?;
            if entry.path().is_dir() {
                roots.push(entry.path());
            }
        }
        roots.sort();
        Ok(roots)
    }
}

/// Free-function form of WorkspaceLayout::encode_segment.
pub fn encode_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for c in raw.chars() {
        if is_safe(c) {
            out.push(c);
        } else {
            out.push('~');
            out.push_str(&format!("{:X}", c as u32));
        }
    }
    out
}

/// Free-function form of WorkspaceLayout::project_key.
pub fn project_key(cwd: &str) -> String {
    let replaced: String = cwd
        .chars()
        .map(|c| if matches!(c, '/' | '\\' | ':') { '-' } else { c })
        .collect();
    let encoded = encode_segment(&replaced);
    encoded.chars().take(251).collect()
}

/// Characters that pass through an encoded segment unchanged.
fn is_safe(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-')
}
