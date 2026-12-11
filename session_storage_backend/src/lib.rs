//! # session_storage_backend
//!
//! A concrete [`session_storage`] backend:
//!
//! | seam | physical container |
//! |------|--------------------|
//! | [`SessionPersistence`] / [`SessionHandle`] | `<base>/session/<seg>/history.tar` + `index.sqlite3` |
//! | [`AttachmentStore`] | `<base>/attachment/data.tar` + `index.sqlite3` |
//!
//! ## Quick start
//!
//! ```no_run
//! use std::sync::Arc;
//! use session_storage::{SessionAccess, SessionLogOffset};
//! use session_storage::types::{default_header, SessionId};
//! use session_storage::traits::{SessionHandle, SessionPersistence};
//! use session_storage_backend::SessionStore;
//!
//! # async fn demo() -> Result<(), session_storage::SessionError> {
//! let store = SessionStore::open(std::env::temp_dir().join("example-store"));
//! let header = default_header(SessionId("s1".into()), 1_700_000_000);
//! let mut handle = store.create(&header, Default::default()).await?;
//! // handle.append(vec![...]).await?;
//! handle.flush().await?;
//! handle.close().await?;
//! let reader = store.open(&SessionId("s1".into()), SessionAccess::Read, Default::default()).await?;
//! let result = reader.read(SessionLogOffset(0), None).await?;
//! assert!(result.events.is_empty());
//! # Ok(())
//! # }
//! ```
//!
//! ## Module map
//!
//! - [`session`]    - `SessionStore` (session persistence), leases, flush pipeline.
//! - [`attachment`] - `AttachmentBackend` (content-addressed attachments).
//! - [`segment`]    - segment naming + rolling rules, JSONL line schema, zstd.
//! - [`tar`]        - append-only ustar writer and offset-based reader.
//! - [`db`]         - SQLite schemas and per-operation connections.
//! - [`date`]       - `Clock` trait, `SystemClock`, `TestClock`, Hinnant UTC dates.
//! - [`json`]       - lossless `JsonValue` <-> `serde_json::Value` conversion.
//! - [`workspace`]  - the per-workspace store manifest
//!                    (`<DSH_HOME>/storages/ssb-workspaces.json`) and the
//!                    `<workspace>/.singularity/store/v1` root rule.
//!
//! See `README.md` for the full format specification and tradeoffs.

pub mod attachment;
pub mod date;
pub mod db;
pub mod json;
pub mod lock;
pub mod memvfs;
pub mod segment;
pub mod session;
pub mod tar;
pub mod workspace;

pub use attachment::{attachment_id, hex_of, image_dimensions, sha256_hex, AttachmentBackend};
pub use date::{utc_date, utc_date_stamp, Clock, SystemClock, TestClock};
pub use lock::{LockOutcome, LockRecord, StoreLock, LOCK_FILE, STALE_AFTER};
pub use segment::{SegmentLine, SegmentRow, SEGMENT_MAX_EVENTS, ZSTD_LEVEL};
pub use session::{SessionHandleImpl, SessionStore};
pub use workspace::{
    resolve_workspace, workspace_store_root, WorkspaceEntry, WorkspaceManifest, MANIFEST_FORMAT,
};

use std::ops::Deref;

impl Deref for SessionStore {
    type Target = AttachmentBackend;

    /// `SessionStore` exposes the shared attachment seam: `store.save_image(..)`
    /// resolves to [`AttachmentStore::save_image`] via
    /// `store.deref().save_image(..)`.
    fn deref(&self) -> &AttachmentBackend {
        self.attachment_backend()
    }
}
