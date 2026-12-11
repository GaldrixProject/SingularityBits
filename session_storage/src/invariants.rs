//! Documented invariants that every storage backend must uphold.
//!
//! These are the contract a backend promises to the logical format layer. They
//! appear as doc comments on the traits too; this module keeps a single,
//! machine-readable list so the skeleton can reference them by index.
//!
//! 1. **append-only**: the event log is append-only, seqs are contiguous, and
//!    history is never rewritten.
//! 2. **no torn tail**: a torn physical tail never reaches a reader. The write
//!    path durably truncates before the first new append.
//! 3. **persistence layering**: append is best-effort; flush is the barrier
//!    that promises "still present after a crash", and also materializes an
//!    empty created session.
//! 4. **fail-closed reads**: unknown vocabulary is rejected on read unless the
//!    event is ignorable.
//! 5. **single writer / single backend instance**: create / open(Write) grab
//!    ownership in-process; a second write open is rejected; ownership is
//!    released on handle close.
//! 6. **in-process visibility vs cross-process materialization**: after create
//!    resolves, this process observes the session immediately; the backend may
//!    defer physical materialization until first append/flush, and a session
//!    never materialized before a crash is as if it never existed.
//! 7. **freshness**: once an append/flush resolves, a reader started afterwards
//!    observes at least that prefix.
//! 8. **opaque revision**: revision is only comparable within the same service
//!    instance and the same session; it serves derived read-model caches and
//!    never participates in open/resume.

pub const INVARIANTS: [&str; 8] = [
    "append-only, contiguous seqs, never rewrite",
    "no torn physical tail reaches a reader",
    "append best-effort; flush is the crash barrier and materializes empty created sessions",
    "fail-closed reads: unknown vocabulary rejected unless ignorable",
    "single writer / single backend instance; ownership released on close",
    "in-process visibility after create; un-materialized sessions vanish on crash",
    "freshness: resolved append/flush is observed by later readers",
    "opaque revision: comparable only within same instance + session",
];
