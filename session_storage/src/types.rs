//! Core data types for the session-persistence seam.
//!
//! Identity and data types are **branded newtypes**: at runtime they are plain
//! strings/numbers, but the type system prevents mixing them up at compile time
//! (e.g. passing a SessionSeq where a SessionLogOffset is expected).
//!
//! The two-layer rule is visible here: the logical session format (header,
//! events, version) is shared by every backend, while the physical container is
//! backend-private.

use std::path::PathBuf;

/// A session identifier. Opaque at the logical level; the physical backend
/// decides how to map it to storage. Never a filesystem path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionId(pub String);

/// Sequence number of an already-appended event within a session log.
/// Events are numbered from 0; the next append must start at the current
/// next-seq (see assert_contiguous).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionSeq(pub u64);

/// Prefix length / read boundary of a session log, in units of event count.
/// May equal the event count; reads never return a torn tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionLogOffset(pub u64);

/// Immutable storage metadata carried separately from the event log.
///
/// - version: logical format version; must equal SESSION_FORMAT_VERSION.
/// - id: the session identity (assert_stored_id).
/// - created_at: unix-ish timestamp (u64) at creation.
/// - cwd / parent_session / origin / delegation_depth / agent_preset:
///   optional context; cwd drives per-workspace routing in WorkspaceLayout.
/// - is_seeded: whether the session was pre-seeded with a header before events.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionHeader {
    pub version: u32,
    pub id: SessionId,
    pub created_at: u64,
    pub cwd: Option<String>,
    pub parent_session: Option<SessionId>,
    pub is_seeded: bool,
    pub origin: Option<String>,
    pub delegation_depth: Option<u64>,
    pub agent_preset: Option<String>,
}

/// A single logical session event.
///
/// - type: event vocabulary type. Unknown types are rejected on read unless
///   ignorable is true (fail-closed; see validate_stored_events).
/// - seq: monotonically increasing, gap-free within a session.
/// - time: timestamp (u64).
/// - data: lossless JSON payload (see JsonValue).
/// - surface_op / source_event_seqs: optional, only meaningful for surface
///   events (projection / offload style records). `surface_op` is an ARBITRARY
///   JSON value: the shipped v4 store writes `"append"` as a bare string but
///   also `{"op":"replace","startSeq":..,"endSeq":..}` records, so narrowing it
///   to a string silently drops the replace markers and makes those sessions
///   unreadable.
/// - ignorable: if true, a backend that does not understand this event type
///   may drop it on read instead of failing closed.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionEvent {
    pub event_type: String,
    pub seq: SessionSeq,
    pub time: u64,
    pub data: JsonValue,
    pub surface_op: Option<JsonValue>,
    pub source_event_seqs: Option<Vec<SessionSeq>>,
    pub ignorable: bool,
}

/// Minimal, allocation-based, lossless JSON value used by the skeleton.
///
/// A real backend should use a lossless representation (e.g. serde_json::Value
/// or a custom big-int-preserving value). This local enum is deliberately
/// dependency-free: it is a value tree, so it can never be cyclic or sparse,
/// and integer precision is bounded by i64 (so "BigInt" inputs are rejected by
/// construction). See materialize_append_batch.
#[derive(Clone, Debug, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Array(Vec<JsonValue>),
    /// Ordered object (insertion-ordered pairs) so lossless round-trips keep
    /// key order.
    Object(Vec<(String, JsonValue)>),
}

/// Read-access ownership hint returned with a ReadResult.
///
/// - Detached: this handle is the sole owner of the returned events; the
///   caller may mutate/consume them freely.
/// - SharedFrozen: the same bytes may also live in a backend cache; can be
///   shared without copying, but must be cloned before mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventState {
    Detached,
    SharedFrozen,
}

/// Result of a SessionHandle::read call.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadResult {
    pub event_state: EventState,
    pub events: Vec<SessionEvent>,
}

/// Access mode for opening a session.
///
/// - Read: does not take ownership; may coexist with other write handles.
/// - Write: atomically grabs the single-writer ownership; a second write open
///   is rejected (AlreadyOwned). Ownership is released on handle close.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionAccess {
    Read,
    Write,
}

/// Format status of a stored session, reported in snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatStatus {
    Current,
    MigrationRequired,
}

/// Opaque, backend-private revision token for a session.
///
/// Only comparable within the same service instance and the same session. Used
/// to derive read-model caches; it never participates in open/resume logic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SessionPersistenceRevision(pub u64);

/// Lightweight, read-only observation of a session: header plus revision
/// (and, when cheap, event_count / size_bytes).
#[derive(Clone, Debug, PartialEq)]
pub struct SessionSnapshot {
    pub header: SessionHeader,
    pub format_status: Option<FormatStatus>,
    pub revision: SessionPersistenceRevision,
    pub event_count: Option<u64>,
    pub size_bytes: Option<u64>,
}

/// Options for SessionPersistence::create. Fields are placeholder extension
/// points; a backend may ignore them.
#[derive(Clone, Debug, Default)]
pub struct CreateOptions {
    /// TODO: expected parent / delegation context to pre-fill header.
    pub expected_parent: Option<SessionId>,
}

/// Options for SessionPersistence::open.
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    /// TODO: freshness / read-model-cache hints.
    pub prefer_revision: Option<SessionPersistenceRevision>,
}

/// Options for SessionPersistence::stat.
#[derive(Clone, Debug, Default)]
pub struct StatOptions {
    /// TODO: whether to cheaply include event_count / size_bytes.
    pub include_sizes: bool,
}

/// Options for SessionPersistence::list.
#[derive(Clone, Debug, Default)]
pub struct ListOptions {
    /// TODO: workspace / cwd filter; None means all workspaces.
    pub cwd: Option<String>,
}

/// Opaque attachment id. Content-addressed, never a path or a bearer URL.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AttachmentId(pub String);

/// Serializable reference to a stored image attachment.
///
/// Only this reference may enter the session log; the image bytes live in the
/// independent attachment seam (see AttachmentStore). attachment_id is opaque
/// and must never be materialized as a filesystem path.
#[derive(Clone, Debug, PartialEq)]
pub struct ImageAttachmentRef {
    pub attachment_id: AttachmentId,
    pub media_type: String,
    pub bytes: u64,
    pub width: u32,
    pub height: u32,
    pub name: Option<String>,
    pub original_dimensions: Option<(u32, u32)>,
}

/// Input to AttachmentStore::save_image. Deliberately carries **no** cwd /
/// workspace context: the attachment seam is workspace-agnostic; per-workspace
/// routing is the adapter's job (supplied from session header / request
/// context).
#[derive(Clone, Debug)]
pub struct SaveImageAttachment {
    pub bytes: Vec<u8>,
    pub media_type: String,
    pub name: Option<String>,
    pub original_dimensions: Option<(u32, u32)>,
}

/// Stored image bytes, verified to still match the reference.
#[derive(Clone, Debug)]
pub struct StoredImageAttachment {
    pub reference: ImageAttachmentRef,
    pub bytes: Vec<u8>,
}

/// Deterministic model-request version of an image (e.g. a resized/encoded
/// projection) used by the model-facing path.
#[derive(Clone, Debug)]
pub struct RequestImageAttachment {
    pub reference: ImageAttachmentRef,
    pub request_bytes: Vec<u8>,
}

/// Serializable reference to a stored file attachment (byte-exact fidelity).
#[derive(Clone, Debug, PartialEq)]
pub struct FileAttachmentRef {
    pub attachment_id: AttachmentId,
    pub name: String,
    pub bytes: u64,
}

/// Input to AttachmentStore::save_file. No admission restrictions; bytes are
/// preserved verbatim.
#[derive(Clone, Debug)]
pub struct SaveFileAttachment {
    pub bytes: Vec<u8>,
    pub name: String,
}

#[derive(Clone, Debug)]
pub struct StoredFileAttachment {
    pub reference: FileAttachmentRef,
    pub bytes: Vec<u8>,
}

/// Cancellation signal passed to read paths. Skeleton: opaque placeholder.
/// TODO: wire to a real cancellation token (e.g. tokio_util::CancelToken).
#[derive(Clone, Debug, Default)]
pub struct CancellationSignal {
    pub cancelled: bool,
}

/// Target description for read_image_request. Skeleton: opaque placeholder.
/// TODO: encode deterministic model-request parameters (size, media type, ...).
#[derive(Clone, Debug, Default)]
pub struct ImageRequestTarget {
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub media_type: Option<String>,
}

/// Convenience constructor for a default logical-format header.
pub fn default_header(id: SessionId, created_at: u64) -> SessionHeader {
    SessionHeader {
        version: crate::SESSION_FORMAT_VERSION,
        id,
        created_at,
        cwd: None,
        parent_session: None,
        is_seeded: false,
        origin: None,
        delegation_depth: None,
        agent_preset: None,
    }
}

/// Utility: absolute path for a stored image host path (see layout).
pub fn image_host_path(base: &std::path::Path, reference: &ImageAttachmentRef) -> PathBuf {
    // TODO: real content-addressed path derivation under <base>/attachments/v1.
    let _ = reference;
    base.join("attachments").join("v1")
}
