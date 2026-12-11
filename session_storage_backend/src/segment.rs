//! Immutable segment naming, the JSONL line format, and zstd compression.
//!
//! ## Rolling scheme
//!
//! A segment file inside `history.tar` is named `YYYYMMDD-NNNN.jsonl.zst`:
//!
//! - `YYYYMMDD` is the **UTC civil date of the flush instant** (not of any
//!   event's `.time`).
//! - `NNNN` is a zero-padded per-day index starting at `0000`.
//!
//! A flush splits the pending buffer into chunks of at most
//! [`SEGMENT_MAX_EVENTS`] events and writes each chunk as a **new** segment.
//! Existing segments are never extended or rewritten; consequently segments can
//! be shorter than 1000 events (any flush of fewer than 1000 events produces a
//! short segment, and a day boundary may split the last chunk of the buffer).
//!
//! New day: if no segment exists for the flush date yet, numbering starts again
//! at `0000` for that date.
//!
//! ## Line format
//!
//! Each JSONL line is one compressed-uncompressed event:
//!
//! ```text
//! {"type":str,"seq":u64,"time":u64,"data":<json>,"surface_op":opt,"source_event_seqs":opt,"ignorable":bool}
//! ```
//!
//! `surface_op` / `source_event_seqs` are omitted when `None`; every other key
//! is always present. Lines are newline-terminated, so an empty segment body is
//! unrepresentable (segments always hold >= 1 event).

use std::io::Write;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use session_storage::{JsonValue, SessionEvent, SessionSeq};

use crate::json;

/// `data` payload (isomorphism notes in [`crate::json`]).
#[derive(Clone, Debug, PartialEq)]
pub struct JsonPayload(pub JsonValue);

impl Serialize for JsonPayload {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        json::serialize_value(&self.0, serializer)
    }
}

impl<'de> Deserialize<'de> for JsonPayload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        json::deserialize_value(deserializer).map(JsonPayload)
    }
}

/// Maximum number of events written into one segment. The last segment of a
/// flush may be shorter.
pub const SEGMENT_MAX_EVENTS: usize = 1000;
/// zstd compression level used for segment bodies.
pub const ZSTD_LEVEL: i32 = 3;
/// File name extension of a compressed segment entry.
pub const SEGMENT_SUFFIX: &str = ".jsonl.zst";

/// Metadata of one index-listed segment (the SQLite `index` row).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentRow {
    /// Entry name inside `history.tar`, e.g. `20240101-0000.jsonl.zst`.
    pub name: String,
    /// Sequence number of the first event in the segment.
    pub first_seq: u64,
    /// Number of events in the segment (>= 1).
    pub count: u64,
    /// Byte offset of the entry header inside the tar.
    pub offset: u64,
    /// Compressed payload size in bytes.
    pub size: u64,
}

/// One serialized JSONL line (the on-disk schema).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SegmentLine {
    #[serde(rename = "type")]
    pub event_type: String,
    pub seq: u64,
    pub time: u64,
    pub data: JsonPayload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_op: Option<JsonPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_event_seqs: Option<Vec<u64>>,
    #[serde(default)]
    pub ignorable: bool,
}

impl SegmentLine {
    /// Build the on-disk line for `event`.
    pub fn from_event(event: &SessionEvent) -> Self {
        SegmentLine {
            event_type: event.event_type.clone(),
            seq: event.seq.0,
            time: event.time,
            data: JsonPayload(event.data.clone()),
            surface_op: event.surface_op.clone().map(JsonPayload),
            source_event_seqs: event
                .source_event_seqs
                .as_ref()
                .map(|seqs| seqs.iter().map(|s| s.0).collect()),
            ignorable: event.ignorable,
        }
    }

    /// Rebuild the in-memory event from an on-disk line.
    pub fn into_event(self) -> SessionEvent {
        SessionEvent {
            event_type: self.event_type,
            seq: SessionSeq(self.seq),
            time: self.time,
            data: self.data.0,
            surface_op: self.surface_op.map(|p| p.0),
            source_event_seqs: self
                .source_event_seqs
                .map(|seqs| seqs.into_iter().map(SessionSeq).collect()),
            ignorable: self.ignorable,
        }
    }
}

/// The date stamp and per-day counter parsed out of a segment name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentName {
    /// `YYYYMMDD` UTC date stamp.
    pub date: [u8; 8],
    /// Per-day index.
    pub index: u32,
}

/// Format the segment name for `(date_stamp, index)`.
pub fn format_segment_name(date_stamp: &str, index: u32) -> String {
    format!("{date_stamp}-{index:04}{SEGMENT_SUFFIX}")
}

/// Parse `YYYYMMDD-NNNN.jsonl.zst`; returns `None` for anything else.
pub fn parse_segment_name(name: &str) -> Option<SegmentName> {
    let stem = name.strip_suffix(SEGMENT_SUFFIX)?;
    let (date, index) = stem.split_once('-')?;
    if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if index.len() != 4 || !index.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut stamp = [0u8; 8];
    stamp.copy_from_slice(date.as_bytes());
    Some(SegmentName {
        date: stamp,
        index: index.parse().ok()?,
    })
}

/// Whether `name` has the segment naming scheme.
pub fn is_segment_name(name: &str) -> bool {
    parse_segment_name(name).is_some()
}

/// Encode `events` as a JSONL body, one line per event.
pub fn encode_jsonl(events: &[SessionEvent]) -> Result<Vec<u8>, serde_json::Error> {
    let mut out = Vec::with_capacity(events.len() * 128);
    for event in events {
        serde_json::to_writer(&mut out, &SegmentLine::from_event(event))?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Decode a JSONL body of `expected` events.
///
/// Errors carry a human-readable detail (the caller maps them to
/// `SessionError::Corruption` with the segment name as location).
pub fn decode_jsonl(bytes: &[u8], expected: u64) -> Result<Vec<SessionEvent>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("segment is not UTF-8: {e}"))?;
    let mut events = Vec::with_capacity(expected as usize);
    for (line_no, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let parsed: SegmentLine = serde_json::from_str(line)
            .map_err(|e| format!("line {}: invalid JSON line: {e}", line_no + 1))?;
        events.push(parsed.into_event());
    }
    if events.len() as u64 != expected {
        return Err(format!(
            "segment holds {} events but the index says {}",
            events.len(),
            expected
        ));
    }
    Ok(events)
}

/// Compress a segment body with zstd level 3.
pub fn compress(body: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    zstd::stream::encode_all(body, ZSTD_LEVEL)
}

/// Decompress a zstd segment payload.
pub fn decompress(payload: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    zstd::stream::decode_all(payload)
}

/// Write a zstd frame produced by [`compress`] into `w` (helper for tooling).
pub fn write_compressed<W: Write>(w: &mut W, body: &[u8]) -> std::io::Result<()> {
    w.write_all(&compress(body)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(seq: u64) -> SessionEvent {
        SessionEvent {
            event_type: "message".into(),
            seq: SessionSeq(seq),
            time: 1_700_000_000 + seq,
            data: JsonValue::Object(vec![
                ("z".into(), JsonValue::Int(1)),
                ("a".into(), JsonValue::Array(vec![
                    JsonValue::Float(0.25),
                    JsonValue::Null,
                    JsonValue::Bool(true),
                ])),
                ("s".into(), JsonValue::String("h\u{e9}llo \"q\"".into())),
            ]),
            surface_op: None,
            source_event_seqs: None,
            ignorable: true,
        }
    }

    #[test]
    fn segment_names() {
        assert_eq!(format_segment_name("20240101", 0), "20240101-0000.jsonl.zst");
        assert_eq!(format_segment_name("20240101", 42), "20240101-0042.jsonl.zst");
        let parsed = parse_segment_name("20240101-0042.jsonl.zst").unwrap();
        assert_eq!(&parsed.date, b"20240101");
        assert_eq!(parsed.index, 42);
        assert!(parse_segment_name("20240101-0042.jsonl").is_none());
        assert!(parse_segment_name("2024011-0042.jsonl.zst").is_none());
        assert!(parse_segment_name("20240101-42.jsonl.zst").is_none());
        assert!(parse_segment_name("20240101-0042.txt").is_none());
        assert!(is_segment_name("20240101-0000.jsonl.zst"));
    }

    #[test]
    fn jsonl_schema_and_round_trip() {
        let mut with_optional = event(0);
        with_optional.surface_op = Some(JsonValue::String("project".into()));
        with_optional.source_event_seqs = Some(vec![SessionSeq(3), SessionSeq(4)]);
        let body = encode_jsonl(&[with_optional.clone(), event(1)]).unwrap();
        let text = String::from_utf8(body.clone()).unwrap();
        let first = text.lines().next().unwrap();
        assert!(first.starts_with(r#"{"type":"message","seq":0,"time":1700000000,"data":"#));
        assert!(first.contains(r#""surface_op":"project""#));
        assert!(first.contains(r#""source_event_seqs":[3,4]"#));
        assert!(first.ends_with(r#""ignorable":true}"#));
        let second = text.lines().nth(1).unwrap();
        assert!(!second.contains("surface_op"));
        assert!(!second.contains("source_event_seqs"));
        let back = decode_jsonl(&body, 2).unwrap();
        assert_eq!(back, vec![with_optional, event(1)]);
    }

    #[test]
    fn zstd_round_trip() {
        let body = encode_jsonl(&(0..500).map(event).collect::<Vec<_>>()).unwrap();
        let compressed = compress(&body).unwrap();
        assert!(compressed.len() < body.len());
        let mut decoder = zstd::stream::Decoder::new(&compressed[..]).unwrap();
        let mut out = Vec::new();
        std::io::copy(&mut decoder, &mut out).unwrap();
        assert_eq!(out, body);
        assert_eq!(decompress(&compressed).unwrap(), body);
    }

    #[test]
    fn jsonl_count_mismatch_is_an_error() {
        let body = encode_jsonl(&[event(0)]).unwrap();
        assert!(decode_jsonl(&body, 2).is_err());
    }
}
