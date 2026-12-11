//! Abstract service contracts for the session-persistence seam.
//!
//! These traits are the Rust analogue of the dsh abstract service
//! SessionPersistence / SessionHandle / AttachmentStore. Consumers couple to
//! these traits only; concrete backends are private to each plugin.
//!
//! ## Method-shape rationale
//!
//! There is **no** per-id append/load on SessionPersistence: all reads and
//! writes go through a handle, because single-writer ownership and
//! prefix-visibility/freshness are bound to the handle state machine. Handles
//! are trait objects (the concrete handle class is backend-private).

use async_trait::async_trait;

use crate::errors::{AttachmentError, SessionError};
use crate::types::{
    CancellationSignal, CreateOptions, ImageAttachmentRef, ImageRequestTarget, ListOptions,
    OpenOptions, ReadResult, SaveFileAttachment, SaveImageAttachment, SessionAccess,
    SessionEvent, SessionHeader, SessionId, SessionSnapshot, StatOptions,
    StoredFileAttachment, StoredImageAttachment, RequestImageAttachment, FileAttachmentRef,
};
use std::path::PathBuf;

/// The abstract session-persistence service. One instance per backend.
///
/// Backend-agnostic by design: the physical container is pluggable, but the
/// logical format it stores is not (see invariants).
///
/// ## Invariants this service must uphold
///
/// - Single writer / single backend instance: create and open(Write) grab
///   ownership in-process; a second write open is rejected (AlreadyOwned);
///   ownership is released when the write handle closes.
/// - create resolves -> this process observes the session immediately; the
///   backend may defer physical materialization until first append/flush, and
///   an un-materialized session before a crash is as if it never existed.
/// - flush is a backend-level durability barrier: it drains all active write
///   handles and materializes them; failures are aggregated per-session into
///   SessionError::Aggregate.
#[async_trait]
pub trait SessionPersistence: Send + Sync {
    /// Create a new session and return a fresh write handle.
    ///
    /// Errors: AlreadyExists if the session id already exists.
    async fn create(
        &self,
        header: &SessionHeader,
        opts: CreateOptions,
    ) -> Result<Box<dyn SessionHandle>, SessionError>;

    /// Open an existing session.
    ///
    /// access=Read takes no ownership and may coexist with other write handles;
    /// access=Write atomically grabs single-writer ownership and rejects a
    /// second write open.
    ///
    /// Errors: NotFound / AlreadyOwned.
    async fn open(
        &self,
        id: &SessionId,
        access: SessionAccess,
        opts: OpenOptions,
    ) -> Result<Box<dyn SessionHandle>, SessionError>;

    /// Backend-level persistence barrier: drain all active write handles and
    /// materialize them. Failures are aggregated per-session as
    /// SessionError::Aggregate.
    async fn flush(&self) -> Result<(), SessionError>;

    /// Lightweight, read-only observation of a session (header + revision,
    /// optionally event_count / size_bytes). Returns None if the session does
    /// not exist.
    async fn stat(
        &self,
        id: &SessionId,
        opts: StatOptions,
    ) -> Result<Option<SessionSnapshot>, SessionError>;

    /// List snapshots across all workspaces (or filtered by cwd).
    async fn list(&self, opts: ListOptions) -> Result<Vec<SessionSnapshot>, SessionError>;
}

/// A handle to a single session log. Concrete handle classes are backend-private.
///
/// ## Invariants this handle must uphold
///
/// - append-only, contiguous seqs, never rewrite (invariant 1).
/// - No torn physical tail ever reaches a reader: the write path durably
///   truncates before the first new append (invariant 2).
/// - append is best-effort; flush is the barrier that promises "still present
///   after a crash", and also materializes an empty created session
///   (invariant 3).
/// - fail-closed reads: unknown vocabulary rejected unless ignorable
///   (invariant 4).
/// - Freshness: once an append/flush resolves, a reader started afterwards
///   observes at least that prefix (invariant 7).
#[async_trait]
pub trait SessionHandle: Send {
    /// Read events starting at offset; length is an upper bound (None = all).
    ///
    /// Never returns a torn tail. Repeated reads on the same handle never
    /// observe a state older than the previous read.
    async fn read(
        &self,
        offset: crate::types::SessionLogOffset,
        length: Option<usize>,
    ) -> Result<ReadResult, SessionError>;

    /// Append a batch of events. The first event's seq must equal the next-seq;
    /// a gap is rejected (assert_contiguous). Persistence is best-effort.
    async fn append(&mut self, events: Vec<SessionEvent>) -> Result<(), SessionError>;

    /// Durability barrier for this handle; also materializes an empty created
    /// session.
    async fn flush(&self) -> Result<(), SessionError>;

    /// Close the handle. Idempotent and non-cancellable: a read handle
    /// releases local resources; a write handle completes pending persistence
    /// and releases write ownership.
    async fn close(&self) -> Result<(), SessionError>;
}

/// The multi-modal attachment seam (images/file bytes), independent of the
/// session log.
///
/// Image bytes never enter the session log; they live under
/// <DSH_HOME>/attachments/v1, content-addressed and deduplicated. Only the
/// serializable ImageAttachmentRef enters the log. Projection/offload events
/// (image/offload and similar) are stored by the persistence layer as opaque
/// log records.
///
/// ## Workspace-agnostic
///
/// SaveImageAttachment carries no cwd/workspace context; per-workspace routing
/// is the adapter's job (supplied from session header / request context).
#[async_trait]
pub trait AttachmentStore: Send + Sync {
    /// Persist image bytes first; only then may a session append an event
    /// referencing them.
    async fn save_image(
        &self,
        input: SaveImageAttachment,
    ) -> Result<ImageAttachmentRef, AttachmentError>;

    /// Read stored bytes and verify they still match the reference
    /// (content-addressed mismatch => AttachmentError::Corrupt).
    async fn read_image(
        &self,
        reference: &ImageAttachmentRef,
        signal: &CancellationSignal,
    ) -> Result<StoredImageAttachment, AttachmentError>;

    /// Read the deterministic model-request version of an image.
    async fn read_image_request(
        &self,
        reference: &ImageAttachmentRef,
        target: &ImageRequestTarget,
    ) -> Result<RequestImageAttachment, AttachmentError>;

    /// Read-only host path for tooling; None if not host-readable.
    fn image_host_path(&self, reference: &ImageAttachmentRef) -> Option<PathBuf>;

    /// Persist a file verbatim (no admission restrictions).
    async fn save_file(
        &self,
        input: SaveFileAttachment,
    ) -> Result<FileAttachmentRef, AttachmentError>;

    /// Read stored file bytes byte-exact.
    async fn read_file(
        &self,
        reference: &FileAttachmentRef,
        signal: &CancellationSignal,
    ) -> Result<StoredFileAttachment, AttachmentError>;
}
