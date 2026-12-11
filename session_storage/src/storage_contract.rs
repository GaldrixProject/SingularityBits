//! Shared storage contract: backend-independent, pure validation helpers.
//!
//! These are **free functions / a module**, not trait methods, because
//! validation must be identical across every backend while backends do not
//! share implementation mechanics. Every backend must run the same checks so
//! that "the value validated == the value stored".

use crate::errors::SessionError;
use crate::types::{SessionEvent, SessionHeader, SessionId, SessionSeq};
use crate::SESSION_FORMAT_VERSION;

/// Single-pass validation + deep copy of a create header.
///
/// Guarantees "the validated value == the stored value": the returned copy is
/// what the backend must persist.
///
/// Errors:
/// - FormatUnsupported if header.version != SESSION_FORMAT_VERSION.
pub fn materialize_create_header(header: &SessionHeader) -> Result<SessionHeader, SessionError> {
    assert_version(header, "create-header")?;
    // Deep copy: every field is cloned (String/SessionId are owned, Vec-free
    // here), so the returned header is independent of the input.
    Ok(header.clone())
}

/// Single-pass validation + deep copy of an append batch.
///
/// Rejects non-lossless JSON (BigInt / cycles / sparse arrays). The local
/// JsonValue is an owned value tree, so cycles and sparse arrays are impossible
/// by construction; integer precision is bounded by i64, so BigInt inputs are
/// rejected at the type level. A real backend should apply the same checks to
/// its own lossless representation.
///
/// Errors:
/// - Corruption if any event fails validation (location "append-batch").
pub fn materialize_append_batch(events: &[SessionEvent]) -> Result<Vec<SessionEvent>, SessionError> {
    let mut out = Vec::with_capacity(events.len());
    for (i, ev) in events.iter().enumerate() {
        let location = format!("append-batch[{i}]");
        if ev.event_type.is_empty() {
            return Err(SessionError::Corruption {
                session_id: SessionId(String::new()),
                location,
                detail: "empty event type".into(),
            });
        }
        // TODO: real lossless-JSON validation (BigInt/cycle/sparse detection)
        // is representation-dependent; the skeleton's JsonValue is inherently
        // lossless, so this is a no-op. See the module docs.
        out.push(ev.clone());
    }
    Ok(out)
}

/// Assert that the batch is contiguous: the first event's seq must equal
/// next_seq (the next expected seq), and seqs must advance by exactly 1.
///
/// Errors:
/// - Corruption if a gap / misalignment is detected (location "contiguity").
pub fn assert_contiguous(
    id: &SessionId,
    events: &[SessionEvent],
    next_seq: SessionSeq,
) -> Result<(), SessionError> {
    let mut expected = next_seq.0;
    for ev in events {
        if ev.seq.0 != expected {
            return Err(SessionError::Corruption {
                session_id: id.clone(),
                location: "contiguity".into(),
                detail: format!("expected seq {} but got {}", expected, ev.seq.0),
            });
        }
        expected += 1;
    }
    Ok(())
}

/// Fail-closed vocabulary validation of stored events.
///
/// Unknown event types are rejected unless the event is ignorable:true, because
/// an unknown required event may change how the whole log segment is
/// interpreted and must never be silently dropped.
///
/// known_types is the build-static vocabulary catalog (the real one is a
/// build-static dsh-session-format-catalog; this parameter keeps the helper
/// backend-independent).
///
/// Errors:
/// - FormatUnsupported if an unknown, non-ignorable event type is found.
pub fn validate_stored_events(
    meta: &SessionHeader,
    events: &[SessionEvent],
    location: &str,
    known_types: &[&str],
) -> Result<(), SessionError> {
    for ev in events {
        if !known_types.contains(&ev.event_type.as_str()) {
            if ev.ignorable {
                continue;
            }
            return Err(SessionError::FormatUnsupported {
                session_id: meta.id.clone(),
                location: location.to_string(),
                detail: format!("unknown required event type '{}'", ev.event_type),
            });
        }
    }
    Ok(())
}

/// Version gate: meta.version must equal the current logical format version.
///
/// Errors:
/// - FormatUnsupported if version does not match (the log is intact but this
///   build cannot faithfully interpret it).
pub fn assert_version(meta: &SessionHeader, location: &str) -> Result<(), SessionError> {
    if meta.version != SESSION_FORMAT_VERSION {
        return Err(SessionError::FormatUnsupported {
            session_id: meta.id.clone(),
            location: location.to_string(),
            detail: format!(
                "unsupported format version {} (expected {})",
                meta.version, SESSION_FORMAT_VERSION
            ),
        });
    }
    Ok(())
}

/// Identity check: the stored header id must equal the requested id.
///
/// Errors:
/// - Corruption if ids mismatch (location "identity").
pub fn assert_stored_id(id: &SessionId, meta: &SessionHeader) -> Result<(), SessionError> {
    if &meta.id != id {
        return Err(SessionError::Corruption {
            session_id: id.clone(),
            location: "identity".into(),
            detail: format!("stored id '{}' != requested id '{}'", meta.id.0, id.0),
        });
    }
    Ok(())
}
