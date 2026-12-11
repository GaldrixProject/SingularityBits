//! Content-addressed attachments: `base/attachment/data.tar` +
//! `base/attachment/index.sqlite3`.
//!
//! All attachments of the store share **one** data archive (deduplicated by
//! SHA-256 of the payload, so the same image or file saved twice produces one
//! tar entry and one index row). Entry name = lowercase hex SHA-256.
//!
//! The address is `sha256:<hex>`, exactly the durable attachment id the
//! DeepSeek Harness attachment provider (`dsh-attachment-local`) records in
//! session logs. Keeping that wire form means an imported log, a live upload
//! and a served history read all name the same bytes by the same id.
//!
//! Ordering on save: append entry to `data.tar` -> fsync -> insert index row ->
//! fsync the database. A crash between the two leaves an orphaned tar block
//! that no index row points at (harmless); it can never cause a *missing*
//! index row for a durable entry.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use session_storage::errors::AttachmentError;
use session_storage::traits::AttachmentStore;
use session_storage::types::{
    AttachmentId, CancellationSignal, FileAttachmentRef, ImageAttachmentRef, ImageRequestTarget,
    RequestImageAttachment, SaveFileAttachment, SaveImageAttachment, StoredFileAttachment,
    StoredImageAttachment,
};

use crate::db::{self, AttachmentRow};
use crate::tar;

/// Directory (under the base) holding the shared attachment archive + index.
pub const ATTACHMENT_DIR: &str = "attachment";
/// Shared, append-only attachment data archive.
pub const ATTACHMENT_DATA_FILE: &str = "data.tar";
/// Shared attachment index.
pub const ATTACHMENT_INDEX_FILE: &str = "index.sqlite3";

/// Read access to the shared attachment store (save + read).
///
/// `SessionStore` derefs to this type, so the attachment methods are available
/// directly on the store.
#[derive(Clone, Debug)]
pub struct AttachmentBackend {
    dir: PathBuf,
}

impl AttachmentBackend {
    /// Attachment store rooted at `<base>/attachment`.
    pub fn new(base: impl Into<PathBuf>) -> Self {
        AttachmentBackend {
            dir: base.into().join(ATTACHMENT_DIR),
        }
    }

    /// Attachment store whose directory is exactly `dir`: `data.tar` and
    /// `index.sqlite3` live directly inside it (`dir()` returns `dir`).
    ///
    /// The bridge uses this to keep ONE shared attachment archive at
    /// `<DSH_HOME>/storages/ssb-attachments` instead of inside any
    /// per-workspace root: with per-workspace roots a root-local archive would
    /// stop being shared (and stop deduplicating).
    pub fn at_dir(dir: impl Into<PathBuf>) -> Self {
        AttachmentBackend { dir: dir.into() }
    }

    /// `<base>/attachment` (or exactly the `at_dir` directory).
    pub fn dir(&self) -> PathBuf {
        self.dir.clone()
    }

    /// `<base>/attachment/data.tar`.
    pub fn data_path(&self) -> PathBuf {
        self.dir().join(ATTACHMENT_DATA_FILE)
    }

    /// `<base>/attachment/index.sqlite3`.
    pub fn index_path(&self) -> PathBuf {
        self.dir().join(ATTACHMENT_INDEX_FILE)
    }

    fn save_sync(&self, bytes: Vec<u8>) -> Result<(AttachmentId, u64), AttachmentError> {
        let id = attachment_id(&bytes);
        let hash = hex_of(&id);
        let index_path = self.index_path();
        if !index_path.exists() {
            let dir = self.dir();
            std::fs::create_dir_all(&dir).map_err(|e| internal(&dir, e))?;
            db::init_attachment_db(&index_path).map_err(|d| internal(&index_path, d))?;
        }
        if db::lookup_attachment(&index_path, &hash)
            .map_err(|d| internal(&index_path, d))?
            .is_some()
        {
            return Ok((id, bytes.len() as u64)); // dedup: nothing written
        }
        let data_path = self.data_path();
        let offsets = tar::append_entries(&data_path, &[(hash.clone(), bytes.clone())])
            .map_err(|e| internal(&data_path, e))?;
        let offset = offsets.first().copied().ok_or_else(|| AttachmentError::Internal {
            detail: "attachment tar append produced no entry offset".into(),
        })?;
        let row = AttachmentRow {
            hash: hash.clone(),
            offset,
            size: bytes.len() as u64,
        };
        db::insert_attachment(&index_path, &row).map_err(|d| internal(&index_path, d))?;
        Ok((id, row.size))
    }

    fn read_sync(&self, id: &AttachmentId) -> Result<Vec<u8>, AttachmentError> {
        let index_path = self.index_path();
        let row = db::lookup_attachment(&index_path, &hex_of(id))
            .map_err(|d| internal(&index_path, d))?
            .ok_or_else(|| AttachmentError::NotFound {
                attachment_id: id.clone(),
            })?;
        let data_path = self.data_path();
        let mut reader = tar::TarReader::open(&data_path).map_err(|e| {
            AttachmentError::Corrupt {
                attachment_id: id.clone(),
                detail: format!("{}: {e}", data_path.display()),
            }
        })?;
        let (header, bytes) = reader
            .read_entry_at(row.offset)
            .map_err(|e| AttachmentError::Corrupt {
                attachment_id: id.clone(),
                detail: format!("{}@{}: {e}", data_path.display(), row.offset),
            })?;
        if header.name != row.hash || bytes.len() as u64 != row.size {
            return Err(AttachmentError::Corrupt {
                attachment_id: id.clone(),
                detail: format!(
                    "tar entry '{}' ({} bytes) does not match index ({} bytes)",
                    header.name,
                    bytes.len(),
                    row.size
                ),
            });
        }
        if sha256_hex(&bytes) != hex_of(id) {
            return Err(AttachmentError::Corrupt {
                attachment_id: id.clone(),
                detail: "stored bytes no longer match the content hash".into(),
            });
        }
        Ok(bytes)
    }
}

#[async_trait]
impl AttachmentStore for AttachmentBackend {
    async fn save_image(
        &self,
        input: SaveImageAttachment,
    ) -> Result<ImageAttachmentRef, AttachmentError> {
        let (width, height) = image_dimensions(&input.bytes);
        let (attachment_id, bytes) = self.save_sync(input.bytes)?;
        Ok(ImageAttachmentRef {
            attachment_id,
            media_type: input.media_type,
            bytes,
            width,
            height,
            name: input.name,
            original_dimensions: input.original_dimensions,
        })
    }

    async fn read_image(
        &self,
        reference: &ImageAttachmentRef,
        signal: &CancellationSignal,
    ) -> Result<StoredImageAttachment, AttachmentError> {
        check_cancelled(signal)?;
        let bytes = self.read_sync(&reference.attachment_id)?;
        Ok(StoredImageAttachment {
            reference: reference.clone(),
            bytes,
        })
    }

    async fn read_image_request(
        &self,
        reference: &ImageAttachmentRef,
        _target: &ImageRequestTarget,
    ) -> Result<RequestImageAttachment, AttachmentError> {
        // No deterministic projection (resize/re-encode) is implemented: the
        // request form is the stored bytes, verified like a plain read.
        let bytes = self.read_sync(&reference.attachment_id)?;
        Ok(RequestImageAttachment {
            reference: reference.clone(),
            request_bytes: bytes,
        })
    }

    fn image_host_path(&self, _reference: &ImageAttachmentRef) -> Option<PathBuf> {
        // Attachments live inside a shared tar, not as individual files.
        None
    }

    async fn save_file(
        &self,
        input: SaveFileAttachment,
    ) -> Result<FileAttachmentRef, AttachmentError> {
        let name = input.name.clone();
        let (attachment_id, bytes) = self.save_sync(input.bytes)?;
        Ok(FileAttachmentRef {
            attachment_id,
            name,
            bytes,
        })
    }

    async fn read_file(
        &self,
        reference: &FileAttachmentRef,
        signal: &CancellationSignal,
    ) -> Result<StoredFileAttachment, AttachmentError> {
        check_cancelled(signal)?;
        let bytes = self.read_sync(&reference.attachment_id)?;
        Ok(StoredFileAttachment {
            reference: reference.clone(),
            bytes,
        })
    }
}

fn check_cancelled(signal: &CancellationSignal) -> Result<(), AttachmentError> {
    if signal.cancelled {
        Err(AttachmentError::Unsupported {
            detail: "cancelled before the attachment read started".into(),
        })
    } else {
        Ok(())
    }
}

fn internal(path: &Path, detail: impl std::fmt::Display) -> AttachmentError {
    AttachmentError::Internal {
        detail: format!("{}: {detail}", path.display()),
    }
}

/// Lowercase hex SHA-256 of `bytes` (the content address inside one id).
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// The `sha256:<hex>` durable attachment id every backend address uses.
pub fn attachment_id(bytes: &[u8]) -> AttachmentId {
    AttachmentId(format!("sha256:{}", sha256_hex(bytes)))
}

/// The 64 lowercase hex characters an id carries, with or without the
/// `sha256:` scheme prefix (tar entry names and index keys store the bare hex).
pub fn hex_of(id: &AttachmentId) -> String {
    match id.0.split_once(':') {
        Some((_, rest)) => rest.to_string(),
        None => id.0.clone(),
    }
}

/// Best-effort `(width, height)` from an image header.
///
/// Supports PNG, JPEG (SOF markers), GIF, WebP (VP8/VP8L/VP8X) and BMP.
/// Returns `(0, 0)` when the format is undecodable (the image is still stored
/// byte-exact; only the metadata is unknown).
pub fn image_dimensions(bytes: &[u8]) -> (u32, u32) {
    if let Some(dims) = png_dimensions(bytes) {
        dims
    } else if let Some(dims) = jpeg_dimensions(bytes) {
        dims
    } else if let Some(dims) = gif_dimensions(bytes) {
        dims
    } else if let Some(dims) = webp_dimensions(bytes) {
        dims
    } else if let Some(dims) = bmp_dimensions(bytes) {
        dims
    } else {
        (0, 0)
    }
}

fn be_u32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

fn le_u32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

fn le_u16(bytes: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(bytes.get(at..at + 2)?.try_into().ok()?))
}

fn png_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    const MAGIC: [u8; 8] = [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
    if bytes.get(0..8)? != MAGIC || bytes.get(12..16)? != b"IHDR" {
        return None;
    }
    // IHDR payload starts at 16: width (BE u32), height (BE u32).
    Some((be_u32(bytes, 16)?, be_u32(bytes, 20)?))
}

fn jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.get(0..2)? != [0xff, 0xd8] {
        return None;
    }
    let mut i = 2usize;
    while i + 4 <= bytes.len() {
        if bytes[i] != 0xff {
            i += 1;
            continue;
        }
        let marker = bytes[i + 1];
        // Standalone markers carry no length.
        if marker == 0xff {
            i += 1;
            continue;
        }
        if marker == 0xd8 || marker == 0x01 || (0xd0..=0xd7).contains(&marker) {
            i += 2;
            continue;
        }
        let len = usize::from(u16::from_be_bytes([bytes[i + 2], bytes[i + 3]]));
        if len < 2 {
            return None;
        }
        let is_sof = matches!(
            marker,
            0xc0 | 0xc1 | 0xc2 | 0xc3 | 0xc5 | 0xc6 | 0xc7 | 0xc9 | 0xca | 0xcb | 0xcd | 0xce | 0xcf
        );
        if is_sof {
            // SOFn payload: precision (1), height (BE u16), width (BE u16), ...
            let h = u16::from_be_bytes([*bytes.get(i + 5)?, *bytes.get(i + 6)?]);
            let w = u16::from_be_bytes([*bytes.get(i + 7)?, *bytes.get(i + 8)?]);
            return Some((u32::from(w), u32::from(h)));
        }
        if marker == 0xda {
            // Start of scan before any SOF: no dimensions available.
            return None;
        }
        i += 2 + len;
    }
    None
}

fn gif_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    let header = bytes.get(0..6)?;
    if header != b"GIF87a" && header != b"GIF89a" {
        return None;
    }
    // Logical screen width/height: LE u16 at 6 and 8.
    Some((
        u32::from(le_u16(bytes, 6)?),
        u32::from(le_u16(bytes, 8)?),
    ))
}

fn webp_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.get(0..4)? != b"RIFF" || bytes.get(8..12)? != b"WEBP" {
        return None;
    }
    match bytes.get(12..16)? {
        b"VP8 " => {
            // Lossy keyframe: 3-byte start code + 2-byte tag, then 14-bit width/height.
            let w = u32::from(le_u16(bytes, 26)? & 0x3fff);
            let h = u32::from(le_u16(bytes, 28)? & 0x3fff);
            Some((w, h))
        }
        b"VP8L" => {
            // Lossless: signature byte 0x2f, then 14-bit (width-1) / 14-bit (height-1).
            if *bytes.get(20)? != 0x2f {
                return None;
            }
            let b = bytes.get(21..25)?;
            let bits = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
            let w = (bits & 0x3fff) + 1;
            let h = ((bits >> 14) & 0x3fff) + 1;
            Some((w, h))
        }
        b"VP8X" => {
            // Extended: 24-bit (canvas width - 1), (canvas height - 1) at 24/27.
            let b = bytes.get(24..30)?;
            let w = u32::from_le_bytes([b[0], b[1], b[2], 0]) + 1;
            let h = u32::from_le_bytes([b[3], b[4], b[5], 0]) + 1;
            Some((w, h))
        }
        _ => None,
    }
}

fn bmp_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.get(0..2)? != b"BM" {
        return None;
    }
    // BITMAPINFOHEADER: width (LE i32) at 18, height (LE i32) at 22 (negative =
    // top-down bitmap).
    let w = le_u32(bytes, 18)?;
    let h = le_u32(bytes, 22)?;
    Some(((w as i32).unsigned_abs(), (h as i32).unsigned_abs()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn png(w: u32, h: u32) -> Vec<u8> {
        let mut v = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
        v.extend_from_slice(&13u32.to_be_bytes());
        v.extend_from_slice(b"IHDR");
        v.extend_from_slice(&w.to_be_bytes());
        v.extend_from_slice(&h.to_be_bytes());
        v.extend_from_slice(&[8, 6, 0, 0, 0]);
        v
    }

    #[test]
    fn png_dims() {
        assert_eq!(image_dimensions(&png(640, 480)), (640, 480));
    }

    #[test]
    fn gif_dims() {
        let mut v = b"GIF89a".to_vec();
        v.extend_from_slice(&320u16.to_le_bytes());
        v.extend_from_slice(&200u16.to_le_bytes());
        assert_eq!(image_dimensions(&v), (320, 200));
    }

    #[test]
    fn bmp_dims() {
        let mut v = b"BM".to_vec();
        v.resize(18, 0);
        v.extend_from_slice(&(17i32).to_le_bytes());
        v.extend_from_slice(&(-5i32).to_le_bytes());
        assert_eq!(image_dimensions(&v), (17, 5));
    }

    #[test]
    fn jpeg_dims() {
        // SOI, APP0 (len 16), SOF0 with 800x600, EOI.
        let mut v = vec![0xff, 0xd8];
        v.extend_from_slice(&[0xff, 0xe0, 0x00, 0x10]);
        v.extend_from_slice(&[0u8; 14]);
        v.extend_from_slice(&[0xff, 0xc0, 0x00, 0x11, 0x08]);
        v.extend_from_slice(&600u16.to_be_bytes());
        v.extend_from_slice(&800u16.to_be_bytes());
        v.extend_from_slice(&[3u8, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        v.extend_from_slice(&[0xff, 0xd9]);
        assert_eq!(image_dimensions(&v), (800, 600));
    }

    #[test]
    fn webp_dims() {
        // VP8X
        let mut v = b"RIFF".to_vec();
        v.extend_from_slice(&0u32.to_le_bytes());
        v.extend_from_slice(b"WEBP");
        v.extend_from_slice(b"VP8X");
        v.extend_from_slice(&10u32.to_le_bytes());
        v.extend_from_slice(&[0, 0, 0, 0]);
        v.extend_from_slice(&[99, 0, 0]);
        v.extend_from_slice(&[49, 0, 0]);
        assert_eq!(image_dimensions(&v), (100, 50));
        // VP8L
        let mut v = b"RIFF".to_vec();
        v.extend_from_slice(&0u32.to_le_bytes());
        v.extend_from_slice(b"WEBP");
        v.extend_from_slice(b"VP8L");
        v.extend_from_slice(&5u32.to_le_bytes());
        v.push(0x2f);
        let bits: u32 = (640 - 1) | ((480 - 1) << 14);
        v.extend_from_slice(&bits.to_le_bytes());
        assert_eq!(image_dimensions(&v), (640, 480));
    }

    #[test]
    fn undecodable_is_zero() {
        assert_eq!(image_dimensions(b"not an image"), (0, 0));
        assert_eq!(image_dimensions(b""), (0, 0));
        assert_eq!(image_dimensions(&[0x89, b'P']), (0, 0));
    }

    #[test]
    fn sha256_known_vectors() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            attachment_id(b"abc").0,
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            hex_of(&attachment_id(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
