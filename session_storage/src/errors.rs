//! Stable, catchable error classes for the session-persistence seam.
//!
//! Errors are enums so consumers can branch on them (the JS/Cordis side maps
//! these to stable error classes). They are deliberately stable: adding a
//! variant is a breaking change, so consumers can rely on the existing set.

use crate::types::SessionId;

/// Errors returned by SessionPersistence / SessionHandle operations.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionError {
    /// The requested session does not exist (open / stat).
    NotFound { session_id: SessionId },

    /// create() collided with an already-existing session (create).
    AlreadyExists { session_id: SessionId },

    /// Write ownership is already held by another handle (open with Write).
    AlreadyOwned { session_id: SessionId },

    /// A mutating operation was attempted on a read-only handle.
    ReadOnly { session_id: SessionId, operation: &'static str },

    /// An operation was attempted on a closed handle.
    HandleClosed { session_id: SessionId, operation: &'static str },

    /// The single-writer lease was lost (reserved for cross-process lease
    /// layers). A handle may no longer append.
    OwnershipLost { session_id: SessionId },

    /// The stored content is genuinely corrupted (cannot be faithfully read).
    Corruption { session_id: SessionId, location: String, detail: String },

    /// The log is intact but this build cannot faithfully interpret it
    /// (unknown logical version / vocabulary). Distinct from Corruption: the
    /// difference is "content damaged" vs "format unsupported here".
    FormatUnsupported { session_id: SessionId, location: String, detail: String },

    /// flush() aggregated failures across multiple active write handles.
    Aggregate { failures: Vec<SessionError> },

    /// Internal / backend-specific failure.
    Internal { detail: String },
}

/// Errors returned by the AttachmentStore seam.
#[derive(Clone, Debug, PartialEq)]
pub enum AttachmentError {
    /// The referenced attachment does not exist.
    NotFound { attachment_id: crate::types::AttachmentId },
    /// Stored bytes no longer match the reference (content-addressed mismatch).
    Corrupt { attachment_id: crate::types::AttachmentId, detail: String },
    /// The requested model-request target is unsupported.
    Unsupported { detail: String },
    /// Backend-specific failure.
    Internal { detail: String },
}

impl SessionError {
    /// Binds a session id into an error where the variant carries none.
    pub fn with_session(self, session_id: &SessionId) -> Self {
        match self {
            SessionError::Corruption { location, detail, .. } => SessionError::Corruption {
                session_id: session_id.clone(),
                location,
                detail,
            },
            SessionError::FormatUnsupported { location, detail, .. } => {
                SessionError::FormatUnsupported {
                    session_id: session_id.clone(),
                    location,
                    detail,
                }
            }
            other => other,
        }
    }
}
