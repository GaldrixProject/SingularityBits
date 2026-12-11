//! End-to-end scenarios for the tar + SQLite session backend.
//!
//! Each `scenario_N_*` body is a self-contained async function driven by the
//! minimal executor in `common` (see that module's docs).

mod common;

use std::sync::Arc;

use common::*;
use session_storage::errors::{AttachmentError, SessionError};
// `SessionPersistence` provides create/open/stat/list on the store;
// `AttachmentStore` is the attachment seam (handle methods are called through
// the boxed trait object, so `SessionHandle` is not needed here).
use session_storage::traits::{AttachmentStore, SessionPersistence};
use session_storage::types::{
    AttachmentId, CancellationSignal, EventState, FormatStatus, ImageAttachmentRef, ListOptions,
    SaveFileAttachment, SaveImageAttachment, SessionAccess, SessionId, SessionLogOffset,
    SessionPersistenceRevision, SessionSnapshot,
};
use session_storage_backend::{SessionStore, TestClock};

fn id(name: &str) -> SessionId {
    SessionId(name.into())
}

/// Whether `name` matches `YYYYMMDD-NNNN.jsonl.zst`.
fn is_segment_name(name: &str) -> bool {
    match name.strip_suffix(".jsonl.zst") {
        Some(stem) => {
            let bytes = stem.as_bytes();
            bytes.len() == 13
                && bytes[..8].iter().all(|b| b.is_ascii_digit())
                && bytes[8] == b'-'
                && bytes[9..].iter().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// SHA-256 hex of bytes (independent re-implementation for verification).
fn sha256_hex(bytes: &[u8]) -> String {
    use std::io::Write as _;
    let dir = std::env::temp_dir().join(format!(
        "ssb-sha256-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("bytes");
    std::fs::File::create(&path).unwrap().write_all(bytes).unwrap();
    let digest = python_sha256(&path);
    std::fs::remove_dir_all(&dir).unwrap();
    digest
}

/// Tar entry names and index keys carry the bare hex, without the `sha256:` prefix.
fn store_hex(id: &str) -> String {
    id.split_once(':').map(|(_, rest)| rest.to_string()).unwrap_or_else(|| id.to_string())
}

// ---------------------------------------------------------------------------
// 1. create -> append -> flush -> open(Read) -> read back equal
// ---------------------------------------------------------------------------

async fn scenario_1() {
    let temp = TempStore::new("s1");
    let store = temp.store();
    let header = header("sess-1", Some("/work/dir"));
    let mut writer = store.create(&header, Default::default()).await.unwrap();
    assert_eq!(
        std::fs::metadata(temp.history_tar("sess-1")).unwrap().len(),
        1024,
        "create materializes an empty (end-marker only) archive"
    );

    let batch = events(0, 10);
    writer.append(batch.clone()).await.unwrap();
    writer.flush().await.unwrap();

    let reader = store
        .open(&id("sess-1"), SessionAccess::Read, Default::default())
        .await
        .unwrap();
    let all = reader.read(SessionLogOffset(0), None).await.unwrap();
    assert_eq!(all.event_state, EventState::Detached);
    assert_eq!(all.events, batch);

    // Offset / length slicing.
    let slice = reader.read(SessionLogOffset(3), Some(4)).await.unwrap();
    assert_eq!(slice.events, batch[3..7].to_vec());
    let tail = reader.read(SessionLogOffset(8), None).await.unwrap();
    assert_eq!(tail.events, batch[8..].to_vec());
    let beyond = reader.read(SessionLogOffset(50), None).await.unwrap();
    assert!(beyond.events.is_empty());

    // ... and in a completely fresh store instance (no in-memory state).
    let reopened = SessionStore::open(&temp.path);
    let reader2 = reopened
        .open(&id("sess-1"), SessionAccess::Read, Default::default())
        .await
        .unwrap();
    assert_eq!(
        reader2.read(SessionLogOffset(0), None).await.unwrap().events,
        batch
    );

    // stat
    let snap: SessionSnapshot = store
        .stat(&id("sess-1"), Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.header, header);
    assert_eq!(snap.format_status, Some(FormatStatus::Current));
    assert_eq!(snap.revision, SessionPersistenceRevision(1));
    assert_eq!(snap.event_count, Some(10));
    assert_eq!(
        snap.size_bytes,
        Some(std::fs::metadata(temp.history_tar("sess-1")).unwrap().len())
    );

    // list (all + cwd filter)
    assert_eq!(store.list(Default::default()).await.unwrap().len(), 1);
    let filtered = store
        .list(ListOptions {
            cwd: Some("/work/dir".into()),
        })
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    let other = store
        .list(ListOptions {
            cwd: Some("/elsewhere".into()),
        })
        .await
        .unwrap();
    assert!(other.is_empty());

    writer.close().await.unwrap();
    reader.close().await.unwrap();
    reader2.close().await.unwrap();
}

#[test]
fn t01_create_append_flush_read_back() {
    block_on(scenario_1())
}

// ---------------------------------------------------------------------------
// 2. second open(Write) => AlreadyOwned; after close, reopen works
// ---------------------------------------------------------------------------

async fn scenario_2() {
    let temp = TempStore::new("s2");
    let store = temp.store();
    let mut writer = store
        .create(&header("s2", None), Default::default())
        .await
        .unwrap();
    writer.append(events(0, 3)).await.unwrap();

    let err = store
        .open(&id("s2"), SessionAccess::Write, Default::default())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(err, SessionError::AlreadyOwned { ref session_id } if session_id == &id("s2")),
        "expected AlreadyOwned, got {err:?}"
    );

    // create colliding with an existing session.
    let err = store
        .create(&header("s2", None), Default::default())
        .await
        .err()
        .unwrap();
    assert!(matches!(err, SessionError::AlreadyExists { .. }));

    // read handles coexist and see unflushed (pending) events.
    let reader = store
        .open(&id("s2"), SessionAccess::Read, Default::default())
        .await
        .unwrap();
    assert_eq!(
        reader.read(SessionLogOffset(0), None).await.unwrap().events,
        events(0, 3)
    );

    // close releases ownership; reopening works and continues the sequence.
    writer.close().await.unwrap();
    let mut again = store
        .open(&id("s2"), SessionAccess::Write, Default::default())
        .await
        .unwrap();
    again.append(events(3, 2)).await.unwrap();
    again.close().await.unwrap();

    let mut third = store
        .open(&id("s2"), SessionAccess::Write, Default::default())
        .await
        .unwrap();
    let err = third.append(events(0, 1)).await.err().unwrap();
    assert!(
        matches!(err, SessionError::Corruption { ref location, .. } if location == "contiguity"),
        "got {err:?}"
    );
    third.append(events(5, 1)).await.unwrap();
    third.close().await.unwrap();

    let mut reader2 = store
        .open(&id("s2"), SessionAccess::Read, Default::default())
        .await
        .unwrap();
    assert_eq!(
        reader2.read(SessionLogOffset(0), None).await.unwrap().events,
        events(0, 6)
    );
    // Read handles reject appends.
    let err = reader2.append(events(6, 1)).await.err().unwrap();
    assert!(matches!(err, SessionError::ReadOnly { .. }), "got {err:?}");

    // NotFound for an unknown id.
    let err = store
        .open(&id("missing"), SessionAccess::Write, Default::default())
        .await
        .err()
        .unwrap();
    assert!(matches!(err, SessionError::NotFound { .. }));
    assert!(store
        .stat(&id("missing"), Default::default())
        .await
        .unwrap()
        .is_none());
}

#[test]
fn t02_second_write_open_is_already_owned() {
    block_on(scenario_2())
}

// ---------------------------------------------------------------------------
// 3. >1000 events in one flush => multiple segments (YYYYMMDD-NNNN.jsonl.zst)
// ---------------------------------------------------------------------------

async fn scenario_3() {
    let temp = TempStore::new("s3");
    let clock = Arc::new(TestClock::new(1_704_067_200)); // 2024-01-01T00:00:00Z
    let store = SessionStore::open_with_clock(&temp.path, clock);
    let mut writer = store
        .create(&header("s3", None), Default::default())
        .await
        .unwrap();
    let total = 2500u64;
    writer.append(events(0, total)).await.unwrap();
    writer.flush().await.unwrap();

    let names = tar_entry_names(&temp.history_tar("s3"));
    assert_eq!(
        names,
        vec![
            "20240101-0000.jsonl.zst".to_string(),
            "20240101-0001.jsonl.zst".to_string(),
            "20240101-0002.jsonl.zst".to_string(),
        ]
    );
    assert!(names.iter().all(|n| is_segment_name(n)));

    let rows = sqlite_index_rows(&temp.index_db("s3"));
    let summary: Vec<(&str, i64, i64)> = rows.iter().map(|r| (r.0.as_str(), r.1, r.2)).collect();
    assert_eq!(
        summary,
        vec![
            ("20240101-0000.jsonl.zst", 0, 1000),
            ("20240101-0001.jsonl.zst", 1000, 1000),
            ("20240101-0002.jsonl.zst", 2000, 500),
        ]
    );
    // Offsets are strictly increasing packed positions inside the archive.
    assert!(rows[0].3 < rows[1].3 && rows[1].3 < rows[2].3);
    assert!(rows.iter().all(|r| r.4 > 0));

    // A short second flush appends a < 1000-event segment (never rewrites).
    writer.append(events(total, 7)).await.unwrap();
    writer.flush().await.unwrap();
    let names = tar_entry_names(&temp.history_tar("s3"));
    assert_eq!(
        names.last().map(String::as_str),
        Some("20240101-0003.jsonl.zst")
    );
    let rows = sqlite_index_rows(&temp.index_db("s3"));
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3].2, 7, "short segment");

    // The full log round-trips, across segment boundaries.
    let reader = store
        .open(&id("s3"), SessionAccess::Read, Default::default())
        .await
        .unwrap();
    let read = reader.read(SessionLogOffset(0), None).await.unwrap();
    assert_eq!(read.events.len() as u64, total + 7);
    assert_eq!(read.events, events(0, total + 7));
    let read = reader.read(SessionLogOffset(990), Some(20)).await.unwrap();
    assert_eq!(read.events, events(990, 20));
    writer.close().await.unwrap();
}

#[test]
fn t03_over_1000_events_split_into_segments() {
    block_on(scenario_3())
}

// ---------------------------------------------------------------------------
// 4. injected Clock advancing a day => new segment with the new date
// ---------------------------------------------------------------------------

async fn scenario_4() {
    let temp = TempStore::new("s4");
    let clock = Arc::new(TestClock::new(1_704_067_200)); // 2024-01-01T00:00:00Z
    let store = SessionStore::open_with_clock(&temp.path, clock.clone());
    let mut writer = store
        .create(&header("s4", None), Default::default())
        .await
        .unwrap();
    // Event timestamps are from 2023: the event .time never sets the date.
    writer.append(events(0, 5)).await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(
        tar_entry_names(&temp.history_tar("s4")),
        vec!["20240101-0000.jsonl.zst"]
    );

    // Same day, next flush: the counter increments.
    clock.advance(3_600);
    writer.append(events(5, 5)).await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(
        tar_entry_names(&temp.history_tar("s4")),
        vec!["20240101-0000.jsonl.zst", "20240101-0001.jsonl.zst"]
    );

    // Next UTC day: new date, numbering restarts at 0000.
    clock.advance_days(1);
    writer.append(events(10, 5)).await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(
        tar_entry_names(&temp.history_tar("s4")),
        vec![
            "20240101-0000.jsonl.zst",
            "20240101-0001.jsonl.zst",
            "20240102-0000.jsonl.zst"
        ]
    );

    // Two more days: each starts again at 0000.
    clock.advance_days(1);
    writer.append(events(15, 2)).await.unwrap();
    writer.flush().await.unwrap();
    clock.advance_days(1);
    writer.append(events(17, 2)).await.unwrap();
    writer.flush().await.unwrap();
    let names = tar_entry_names(&temp.history_tar("s4"));
    assert_eq!(names[3], "20240103-0000.jsonl.zst");
    assert_eq!(names[4], "20240104-0000.jsonl.zst");

    // revision == number of non-empty flushes.
    let snap = store
        .stat(&id("s4"), Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.revision, SessionPersistenceRevision(5));
    assert_eq!(snap.event_count, Some(19));
    writer.close().await.unwrap();

    // A fresh store with the same clock continues per-day numbering.
    let store2 = SessionStore::open_with_clock(&temp.path, clock);
    let mut writer = store2
        .open(&id("s4"), SessionAccess::Write, Default::default())
        .await
        .unwrap();
    writer.append(events(19, 1)).await.unwrap();
    writer.close().await.unwrap();
    assert_eq!(
        tar_entry_names(&temp.history_tar("s4")).last().unwrap(),
        "20240104-0001.jsonl.zst"
    );
}

#[test]
fn t04_clock_advancing_a_day_rolls_segment_date() {
    block_on(scenario_4())
}

// ---------------------------------------------------------------------------
// 5. save_image twice => same id, one tar entry, SHA-256 verified
// ---------------------------------------------------------------------------

fn png(w: u32, h: u32, fill: u8) -> Vec<u8> {
    let mut v = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
    v.extend_from_slice(&13u32.to_be_bytes());
    v.extend_from_slice(b"IHDR");
    v.extend_from_slice(&w.to_be_bytes());
    v.extend_from_slice(&h.to_be_bytes());
    v.extend_from_slice(&[8, 6, 0, 0, 0]);
    v.resize(200, fill);
    v
}

async fn scenario_5() {
    let temp = TempStore::new("s5");
    let store = temp.store();
    let bytes = png(64, 32, 1);
    let input = SaveImageAttachment {
        bytes: bytes.clone(),
        media_type: "image/png".into(),
        name: Some("shot.png".into()),
        original_dimensions: Some((128, 64)),
    };
    let first = store.save_image(input.clone()).await.unwrap();
    let second = store.save_image(input).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first.attachment_id.0, format!("sha256:{}", sha256_hex(&bytes)));
    assert_eq!(first.width, 64);
    assert_eq!(first.height, 32);
    assert_eq!(first.bytes, bytes.len() as u64);
    assert_eq!(first.media_type, "image/png");
    assert_eq!(first.name.as_deref(), Some("shot.png"));
    assert_eq!(first.original_dimensions, Some((128, 64)));

    // Exactly one entry for two identical saves.
    assert_eq!(
        tar_entry_names(&temp.data_tar()),
        vec![store_hex(&first.attachment_id.0)]
    );
    let rows = sqlite_attachment_rows(&temp.attachment_db());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, store_hex(&first.attachment_id.0));
    assert_eq!(rows[0].2, bytes.len() as i64);
    assert_eq!(rows[0].1, 0, "first entry starts at offset 0");

    let stored = store
        .read_image(&first, &CancellationSignal::default())
        .await
        .unwrap();
    assert_eq!(stored.bytes, bytes);
    assert_eq!(stored.reference.attachment_id, first.attachment_id);

    // Independent SHA-256 check: extract the tar entry and hash it with Python.
    let extract = temp.path.join("extract");
    std::fs::create_dir_all(&extract).unwrap();
    let status = std::process::Command::new("tar")
        .arg("-xf")
        .arg(temp.data_tar())
        .arg("-C")
        .arg(&extract)
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(
        python_sha256(&extract.join(store_hex(&first.attachment_id.0))),
        store_hex(&first.attachment_id.0)
    );

    // A different image gets its own entry.
    let other = store
        .save_image(SaveImageAttachment {
            bytes: png(8, 8, 2),
            media_type: "image/png".into(),
            name: None,
            original_dimensions: None,
        })
        .await
        .unwrap();
    assert_ne!(other.attachment_id, first.attachment_id);
    assert_eq!(tar_entry_names(&temp.data_tar()).len(), 2);

    // Files share the same deduplicated archive.
    let file = SaveFileAttachment {
        bytes: b"hello, file".to_vec(),
        name: "note.txt".into(),
    };
    let file_ref = store.save_file(file.clone()).await.unwrap();
    assert_eq!(store.save_file(file).await.unwrap(), file_ref);
    assert_eq!(file_ref.name, "note.txt");
    assert_eq!(file_ref.bytes, 11);
    assert_eq!(
        store
            .read_file(&file_ref, &CancellationSignal::default())
            .await
            .unwrap()
            .bytes,
        b"hello, file"
    );

    // Missing reference and host-path semantics.
    let missing = ImageAttachmentRef {
        attachment_id: AttachmentId("0".repeat(40)),
        ..first.clone()
    };
    assert!(matches!(
        store.read_image(&missing, &CancellationSignal::default()).await,
        Err(AttachmentError::NotFound { .. })
    ));
    let request = store
        .read_image_request(&first, &Default::default())
        .await
        .unwrap();
    assert_eq!(request.request_bytes, bytes);
    assert!(store.image_host_path(&first).is_none());
}

#[test]
fn t05_save_image_dedup_and_sha256_verify() {
    block_on(scenario_5())
}

// ---------------------------------------------------------------------------
// 6. fresh SessionStore instance reopens and reads all committed events
// ---------------------------------------------------------------------------

async fn scenario_6() {
    let temp = TempStore::new("s6");
    {
        let store = temp.store();
        for (name, count) in [("a", 3u64), ("b", 1400)] {
            let mut writer = store
                .create(&header(name, Some("/proj")), Default::default())
                .await
                .unwrap();
            for chunk in (0..count).step_by(100) {
                let n = (count - chunk).min(100);
                writer.append(events(chunk, n)).await.unwrap();
            }
            writer.flush().await.unwrap();
            writer.close().await.unwrap();
        }
    }
    for round in 0..3 {
        let store = SessionStore::open(&temp.path);
        let listed = store.list(Default::default()).await.unwrap();
        assert_eq!(listed.len(), 2, "round {round}");
        assert!(listed
            .iter()
            .all(|s| s.header.cwd.as_deref() == Some("/proj")));
        // Session "a" gets one extra event at the end of round 0 (it is
        // committed by close()), so every later round also sees it.
        for (name, count) in [("a", 3u64), ("b", 1400)] {
            let expected = if name == "a" && round >= 1 { count + 1 } else { count };
            let reader = store
                .open(&id(name), SessionAccess::Read, Default::default())
                .await
                .unwrap();
            let read = reader.read(SessionLogOffset(0), None).await.unwrap();
            assert_eq!(read.events, events(0, expected), "round {round} {name}");
            reader.close().await.unwrap();
        }
        if round == 0 {
            // Writing from the fresh instance keeps the log contiguous.
            let mut writer = store
                .open(&id("a"), SessionAccess::Write, Default::default())
                .await
                .unwrap();
            writer.append(events(3, 1)).await.unwrap();
            writer.close().await.unwrap();
        }
    }
}

#[test]
fn t06_fresh_store_instance_reopens() {
    block_on(scenario_6())
}

// ---------------------------------------------------------------------------
// 7. `tar -tvf` lists the segment entries
// ---------------------------------------------------------------------------

async fn scenario_7() {
    let temp = TempStore::new("s7");
    let store = temp.store();
    let mut writer = store
        .create(&header("s7", None), Default::default())
        .await
        .unwrap();
    writer.append(events(0, 1200)).await.unwrap();
    writer.flush().await.unwrap();
    writer.close().await.unwrap();

    let listing = tar_listing(&temp.history_tar("s7"));
    let lines: Vec<&str> = listing.lines().collect();
    assert_eq!(lines.len(), 2, "listing {listing:?}");
    assert!(lines[0].starts_with("-rw-r--r--"), "listing {listing:?}");
    assert!(lines[0].ends_with(".jsonl.zst"), "listing {listing:?}");
    assert!(lines[1].ends_with(".jsonl.zst"), "listing {listing:?}");
    let names = tar_entry_names(&temp.history_tar("s7"));
    assert_eq!(names.len(), 2);
    assert!(names.iter().all(|n| is_segment_name(n)));

    // `tar` itself must consider the archive intact (status 0, no warning).
    let output = std::process::Command::new("tar")
        .args(["-tf", temp.history_tar("s7").to_str().unwrap()])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn t07_system_tar_lists_segments() {
    block_on(scenario_7())
}

// ---------------------------------------------------------------------------
// extras: close/flush semantics, store-level flush, torn tails, meta contents
// ---------------------------------------------------------------------------

async fn extras_close_flush_release() {
    let temp = TempStore::new("x1");
    let store = temp.store();
    let mut writer = store
        .create(&header("x1", None), Default::default())
        .await
        .unwrap();
    writer.append(events(0, 4)).await.unwrap();

    // Not flushed yet: an independent instance sees the committed state ...
    let disk_store = SessionStore::open(&temp.path);
    let snap = disk_store
        .stat(&id("x1"), Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.revision, SessionPersistenceRevision(0));
    assert_eq!(snap.event_count, Some(0));
    // ... while the owning store sees the pending events.
    let snap = store
        .stat(&id("x1"), Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.event_count, Some(4));
    assert_eq!(snap.revision, SessionPersistenceRevision(1));

    // close() persists and releases the lease; it is idempotent.
    writer.close().await.unwrap();
    writer.close().await.unwrap();
    let snap = disk_store
        .stat(&id("x1"), Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.event_count, Some(4));
    assert_eq!(snap.revision, SessionPersistenceRevision(1));

    // Empty flushes are idempotent: no segment, no revision bump.
    let mut writer = store
        .open(&id("x1"), SessionAccess::Write, Default::default())
        .await
        .unwrap();
    writer.flush().await.unwrap();
    store.flush().await.unwrap();
    let snap = disk_store
        .stat(&id("x1"), Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.revision, SessionPersistenceRevision(1));
    assert_eq!(tar_entry_names(&temp.history_tar("x1")).len(), 1);

    // Appending, flushing, then closing persists the third event.
    writer.append(events(4, 1)).await.unwrap();
    writer.flush().await.unwrap();
    writer.close().await.unwrap();
    // A closed write handle no longer owns the lease.
    let err = writer.append(events(5, 1)).await.err().unwrap();
    assert!(matches!(err, SessionError::OwnershipLost { .. }), "got {err:?}");
}

#[test]
fn x01_close_flushes_and_releases_lease() {
    block_on(extras_close_flush_release())
}

async fn extras_store_flush_all() {
    let temp = TempStore::new("x2");
    let store = temp.store();
    let mut a = store
        .create(&header("sa", None), Default::default())
        .await
        .unwrap();
    let mut b = store
        .create(&header("sb", None), Default::default())
        .await
        .unwrap();
    a.append(events(0, 2)).await.unwrap();
    b.append(events(0, 3)).await.unwrap();
    store.flush().await.unwrap();
    let fresh = SessionStore::open(&temp.path);
    for (name, count) in [("sa", 2u64), ("sb", 3)] {
        let reader = fresh
            .open(&id(name), SessionAccess::Read, Default::default())
            .await
            .unwrap();
        assert_eq!(
            reader.read(SessionLogOffset(0), None).await.unwrap().events,
            events(0, count)
        );
    }
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[test]
fn x02_store_level_flush_drains_all_leases() {
    block_on(extras_store_flush_all())
}

async fn extras_torn_tail() {
    let temp = TempStore::new("x3");
    let store = temp.store();
    let mut writer = store
        .create(&header("x3", None), Default::default())
        .await
        .unwrap();
    writer.append(events(0, 10)).await.unwrap();
    writer.flush().await.unwrap();
    writer.append(events(10, 10)).await.unwrap();
    writer.flush().await.unwrap();
    writer.close().await.unwrap();

    // Simulate a crash that tore off the trailing end marker.
    let history = temp.history_tar("x3");
    let len = std::fs::metadata(&history).unwrap().len();
    let file = std::fs::OpenOptions::new().write(true).open(&history).unwrap();
    file.set_len(len - 700).unwrap();
    drop(file);

    // Only index-listed, fully written entries are read.
    let reader = store
        .open(&id("x3"), SessionAccess::Read, Default::default())
        .await
        .unwrap();
    assert_eq!(
        reader.read(SessionLogOffset(0), None).await.unwrap().events,
        events(0, 20)
    );

    // A corrupted segment is reported as corruption, never as torn bytes.
    let rows = sqlite_index_rows(&temp.index_db("x3"));
    let offset = rows[0].3 as usize;
    let mut data = std::fs::read(&history).unwrap();
    for byte in data[offset + 600..offset + 640].iter_mut() {
        *byte ^= 0xff;
    }
    std::fs::write(&history, data).unwrap();
    let err = reader.read(SessionLogOffset(0), None).await.err().unwrap();
    assert!(
        matches!(err, SessionError::Corruption { .. }),
        "got {err:?}"
    );
}

#[test]
fn x03_torn_tail_is_never_read() {
    block_on(extras_torn_tail())
}

async fn extras_meta_contents() {
    let temp = TempStore::new("x4");
    let store = temp.store();
    let mut header = header("x4", Some("/meta/cwd"));
    header.parent_session = Some(id("parent"));
    header.origin = Some("test".into());
    header.delegation_depth = Some(2);
    header.agent_preset = Some("default".into());
    header.is_seeded = true;
    let mut writer = store.create(&header, Default::default()).await.unwrap();
    writer.append(events(0, 1)).await.unwrap();
    writer.flush().await.unwrap();
    writer.close().await.unwrap();

    let meta = sqlite_meta(&temp.index_db("x4"));
    let get = |k: &str| {
        meta.iter()
            .find(|(key, _)| key == k)
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| panic!("missing meta key {k}: {meta:?}"))
    };
    assert_eq!(get("format_version"), "1");
    assert_eq!(get("session_id"), "x4");
    assert_eq!(get("created_at"), "1700000000");
    assert_eq!(get("cwd"), "/meta/cwd");
    assert_eq!(get("parent_session"), "parent");
    assert_eq!(get("is_seeded"), "true");
    assert_eq!(get("origin"), "test");
    assert_eq!(get("delegation_depth"), "2");
    assert_eq!(get("agent_preset"), "default");
    assert_eq!(get("next_seq"), "1");
    assert_eq!(get("revision"), "1");
    // Session directories are encode_segment(id).
    assert_eq!(temp.session_dir("a/b c"), temp.path.join("session").join("a~2Fb~20c"));
    assert_eq!(temp.session_dir("x4"), temp.path.join("session").join("x4"));
}

#[test]
fn x04_meta_rows() {
    block_on(extras_meta_contents())
}
