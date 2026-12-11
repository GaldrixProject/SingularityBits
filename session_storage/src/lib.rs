//! # session_storage - core library for dsh session persistence
//!
//! This crate is the **core library** of the Rust bridge to the dsh (Cordis)
//! session-persistence seam. It is deliberately backend-agnostic: it defines
//! the abstract service contracts, stable error classes, shared validation
//! helpers, and the workspace layout, exactly as the physical storage format
//! layer is pluggable while the logical session format is not.
//!
//! ## Two-layer model (from dsh source exploration)
//!
//! - **Physical storage format** (pluggable): a backend implements
//!   SessionPersistence and AttachmentStore using any physical container
//!   (JSONL, SQLite, object storage, ...). Backends do **not** share
//!   implementation mechanics.
//! - **Logical session format** (not pluggable): SESSION_FORMAT_VERSION
//!   (= 4), the event vocabulary, and the v0->v4 migration chain are a
//!   build-static catalog. Plugins cannot introduce new logical record
//!   versions/event types; reads fail-closed against unknown formats.
//!
//! ## Module map
//!
//! - [types]           - branded newtypes, session header/event, read results,
//!                       snapshots, access modes, minimal lossless JSON value.
//! - [errors]          - stable, catchable error enums (SessionError,
//!                       AttachmentError).
//! - [traits]          - the abstract service contracts (SessionPersistence,
//!                       SessionHandle, AttachmentStore).
//! - [storage_contract]- shared, backend-independent validation helpers.
//! - [layout]          - WorkspaceLayout splitting the central store per
//!                       workspace (project-keyed paths, segment escaping).
//! - [invariants]      - the documented invariants every backend must uphold.
//!
//! ## Status
//!
//! This is a **compilable skeleton**: interfaces and invariants are fully
//! documented; concrete storage backends are intentionally not implemented
//! (marked todo!() / // TODO). cargo build / cargo check pass.
//!
//! ## Toolchain note
//!
//! Uses async-trait: this toolchain (rustc 1.100.1) treats async fn in traits as
//! NOT dyn-compatible, and SessionHandle must be a trait object
//! (Box<dyn SessionHandle>), so the trait methods are boxed-future fns.

pub mod errors;
pub mod invariants;
pub mod layout;
pub mod storage_contract;
pub mod traits;
pub mod types;

pub use errors::{AttachmentError, SessionError};
pub use layout::WorkspaceLayout;
pub use storage_contract::{
    assert_contiguous, assert_stored_id, assert_version, materialize_append_batch,
    materialize_create_header, validate_stored_events,
};
pub use traits::{AttachmentStore, SessionHandle, SessionPersistence};
pub use types::{
    AttachmentId, CancellationSignal, CreateOptions, EventState, FileAttachmentRef,
    FormatStatus, ImageAttachmentRef, ImageRequestTarget, JsonValue, ListOptions,
    OpenOptions, ReadResult, RequestImageAttachment, SaveFileAttachment, SaveImageAttachment,
    SessionAccess, SessionEvent, SessionHeader, SessionId, SessionLogOffset,
    SessionPersistenceRevision, SessionSeq, SessionSnapshot, StatOptions,
    StoredFileAttachment, StoredImageAttachment,
};

/// Current logical session format version. Backends must store headers whose
/// version equals this value (assert_version); unknown versions fail-closed.
pub const SESSION_FORMAT_VERSION: u32 = 4;
