//! Verification helper: build a sample store under a caller-provided temp dir
//! so the result can be inspected with system `tar` and `python3` sqlite3.
//!
//! Run with the standard env var for ignored tests, e.g.
//! `SSB_SAMPLE_DIR=/tmp/ssb-sample cargo test -p session_storage_backend --test sample_store -- --ignored`.
//! Without `SSB_SAMPLE_DIR` it uses `std::env::temp_dir()`.

mod common;

use std::sync::Arc;

use common::{block_on, events, header};
use session_storage::traits::SessionPersistence;
use session_storage::types::SaveImageAttachment;
use session_storage::AttachmentStore;
use session_storage_backend::{SessionStore, TestClock};

#[test]
#[ignore = "creates a persistent sample store for manual tar/sqlite inspection"]
fn generate_sample_store() {
    let base = match std::env::var_os("SSB_SAMPLE_DIR") {
        Some(dir) => std::path::PathBuf::from(dir),
        None => std::env::temp_dir().join(format!("ssb-sample-{}", std::process::id())),
    };
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    block_on(async {
        let clock = Arc::new(TestClock::new(1_704_067_200)); // 2024-01-01T00:00:00Z
        let store = SessionStore::open_with_clock(&base, clock.clone());
        let mut writer = store
            .create(&header("sample-session", Some("/home/user/project")), Default::default())
            .await
            .unwrap();
        writer.append(events(0, 1200)).await.unwrap();
        writer.flush().await.unwrap();
        clock.advance_days(1);
        writer.append(events(1200, 5)).await.unwrap();
        writer.close().await.unwrap();

        let mut png = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
        png.extend_from_slice(&13u32.to_be_bytes());
        png.extend_from_slice(b"IHDR");
        png.extend_from_slice(&320u32.to_be_bytes());
        png.extend_from_slice(&240u32.to_be_bytes());
        png.extend_from_slice(&[8, 6, 0, 0, 0]);
        png.resize(300, 7);
        let image = SaveImageAttachment {
            bytes: png.clone(),
            media_type: "image/png".into(),
            name: Some("pixel.png".into()),
            original_dimensions: None,
        };
        let first = store.save_image(image.clone()).await.unwrap();
        let second = store.save_image(image).await.unwrap();
        assert_eq!(first, second);
        println!("SAMPLE_DIR={}", base.display());
        println!("ATTACHMENT_ID={}", first.attachment_id.0);
    });
}
