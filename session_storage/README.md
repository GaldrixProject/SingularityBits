# session_storage — core library (Rust skeleton)

Core library for the dsh session-persistence Rust bridge. Backend-agnostic:
defines the abstract service contracts, stable error classes, shared validation
helpers, and the workspace layout, exactly as the physical storage format layer
is pluggable while the logical session format is not.

## Modules

- src/types.rs — branded newtypes (SessionId, SessionSeq, SessionLogOffset),
  SessionHeader, SessionEvent, ReadResult, Snapshot, access modes, minimal
  lossless JsonValue, attachment reference types.
- src/traits.rs — SessionPersistence (5 methods), SessionHandle, AttachmentStore.
- src/errors.rs — stable catchable enums: SessionError, AttachmentError.
- src/storage_contract.rs — shared backend-independent validation:
  materialize_create_header, materialize_append_batch, assert_contiguous,
  validate_stored_events, assert_version, assert_stored_id.
- src/layout.rs — WorkspaceLayout (per-workspace split, encode_segment,
  project_key).
- src/invariants.rs — the 8 documented invariants every backend must uphold.

## Status

Compilable skeleton. Interfaces and invariants are fully documented; concrete
storage backends are intentionally not implemented (todo!() / // TODO).
No external dependencies; native async fn in trait (Rust >= 1.75).
