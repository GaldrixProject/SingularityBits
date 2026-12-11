//! Minimal ustar archive reader/writer.
//!
//! An archive is *only ever appended to*: every flush truncates the trailing
//! two 512-byte zero blocks, appends new entries, then writes the end marker
//! again. The archive therefore stays a valid tarball (`tar -tvf` works) and no
//! byte of a previously committed entry is ever rewritten.
//!
//! Reading for the index (`read_entry_at`) does **not** use the `tar` crate: it
//! seeks to a recorded offset, parses the 512-byte header by hand and reads
//! `size` payload bytes. The `tar` crate is used for writing, where the append
//! semantics cannot go wrong.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

/// Tar block size.
pub const BLOCK: usize = 512;
/// Two zero blocks terminate an archive.
pub const END_MARKER: [u8; 1024] = [0u8; 1024];
/// Largest payload expressible in the ustar `size` field (11 octal digits).
pub const MAX_ENTRY_SIZE: u64 = 0o7_777_777_777;

/// A parsed ustar header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryHeader {
    /// Entry name (NUL-terminated `name` field; empty for a zero block).
    pub name: String,
    /// Payload size in bytes.
    pub size: u64,
    /// Entry type flag (b'0' regular file, b'5' directory, ...).
    pub typeflag: u8,
}

impl EntryHeader {
    /// Whether this is an archive end-of-archive zero block.
    pub fn is_zero_block(&self) -> bool {
        self.typeflag == 0 && self.name.is_empty() && self.size == 0
    }

    /// Whether this is a regular (or contiguous) file.
    pub fn is_regular(&self) -> bool {
        self.typeflag == b'0' || self.typeflag == 0 || self.typeflag == b'7'
    }
}

/// Why an entry could not be appended.
#[derive(Debug)]
pub enum AppendError {
    /// A payload larger than the ustar size field can express.
    EntryTooLarge { name: String, size: usize },
    /// The `tar` crate rejected the entry.
    Tar { name: String, detail: String },
    /// Underlying I/O failure.
    Io(std::io::Error),
}

impl std::fmt::Display for AppendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AppendError::EntryTooLarge { name, size } => {
                write!(f, "entry '{name}' is too large for ustar ({size} bytes)")
            }
            AppendError::Tar { name, detail } => write!(f, "cannot append '{name}': {detail}"),
            AppendError::Io(e) => write!(f, "tar io error: {e}"),
        }
    }
}

impl std::error::Error for AppendError {}

/// A read-only view over an archive on disk.
pub struct TarReader {
    file: File,
}

impl TarReader {
    /// Open an archive for reading.
    pub fn open(path: &Path) -> std::io::Result<Self> {
        Ok(TarReader {
            file: File::open(path)?,
        })
    }

    /// Read and parse the 512-byte header at byte `offset`.
    pub fn read_header_at(&mut self, offset: u64) -> std::io::Result<EntryHeader> {
        self.file.seek(SeekFrom::Start(offset))?;
        let mut block = [0u8; BLOCK];
        self.file.read_exact(&mut block)?;
        Ok(parse_header(&block))
    }

    /// Read the payload of the entry whose header starts at `offset`.
    ///
    /// Returns `(header, payload)`. Only index-listed offsets should be passed,
    /// so a reader never looks at a torn tail.
    pub fn read_entry_at(&mut self, offset: u64) -> std::io::Result<(EntryHeader, Vec<u8>)> {
        let header = self.read_header_at(offset)?;
        let mut buf = vec![0u8; header.size as usize];
        self.file.read_exact(&mut buf)?;
        Ok((header, buf))
    }
}

/// Parse one 512-byte ustar header block.
///
/// - name    : bytes 0..100 up to the first NUL
/// - size    : bytes 124..136, 12-byte octal field up to NUL / space
/// - typeflag: byte 156
pub fn parse_header(block: &[u8; BLOCK]) -> EntryHeader {
    let name_end = block[0..100].iter().position(|&b| b == 0).unwrap_or(100);
    let name = String::from_utf8_lossy(&block[0..name_end]).into_owned();
    EntryHeader {
        name,
        size: parse_octal(&block[124..136]),
        typeflag: block[156],
    }
}

/// Parse a NUL/space terminated octal field (big-endian digits).
pub fn parse_octal(field: &[u8]) -> u64 {
    let mut value: u64 = 0;
    let mut seen = false;
    for &b in field {
        match b {
            b'0'..=b'7' => {
                value = value.saturating_mul(8).saturating_add(u64::from(b - b'0'));
                seen = true;
            }
            b' ' | 0 if seen => break,
            b' ' | 0 => continue,
            _ => break,
        }
    }
    value
}

/// Bytes occupied by an entry with an `n`-byte payload: one header block plus
/// the payload padded to whole blocks.
pub fn entry_total_len(payload_len: u64) -> u64 {
    BLOCK as u64 + payload_len.div_ceil(BLOCK as u64) * BLOCK as u64
}

/// Open `path` (creating it when absent) positioned at the end of the last
/// committed entry, with the trailing end-of-archive marker removed.
///
/// - size == 0        -> empty archive, positioned at 0
/// - size <= 1024     -> truncated to 0
/// - otherwise        -> truncated to `size - 1024`
///
/// "Committed" means entries whose header *and* payload blocks were fully
/// written by an earlier successful append.
pub fn open_for_append(path: &Path) -> std::io::Result<File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let size = file.metadata()?.len();
    let keep = size.saturating_sub(END_MARKER.len() as u64);
    file.set_len(keep)?;
    file.seek(SeekFrom::Start(keep))?;
    Ok(file)
}

/// Wraps a `File` and records the byte position of everything written through
/// it (i.e. the entry offset stored in the index).
pub struct CountingWriter<'a> {
    file: &'a mut File,
    pos: u64,
}

impl<'a> CountingWriter<'a> {
    /// Wrap `file`, whose current position becomes the starting offset.
    pub fn new(file: &'a mut File) -> Self {
        let pos = file.stream_position().unwrap_or(0);
        CountingWriter { file, pos }
    }

    /// Bytes written so far.
    pub fn position(&self) -> u64 {
        self.pos
    }
}

impl Write for CountingWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(buf)?;
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// Append entries to the archive at `path`, then write the end marker and
/// `fsync` the file.
///
/// Each entry is a regular file named `name` whose payload is `data` verbatim.
/// Returns the byte offset of every entry header, in input order.
///
/// On failure the archive is left *without* an end marker and no offset is
/// returned, so the caller must not commit an index for this append; the next
/// successful append truncates back to the last committed entry.
pub fn append_entries(path: &Path, entries: &[(String, Vec<u8>)]) -> Result<Vec<u64>, AppendError> {
    let mut file = open_for_append(path).map_err(AppendError::Io)?;
    let start = file.stream_position().map_err(AppendError::Io)?;
    let mut counter = CountingWriter::new(&mut file);
    let mut offsets = Vec::with_capacity(entries.len());
    // Offsets are exact by construction: the tar crate writes one 512-byte
    // ustar header followed by the payload padded to whole blocks, and nothing
    // else. They are computed up front so the counting writer can be borrowed
    // mutably by the builder below.
    let mut next = start;
    for (name, data) in entries {
        if data.len() as u64 > MAX_ENTRY_SIZE {
            return Err(AppendError::EntryTooLarge {
                name: name.clone(),
                size: data.len(),
            });
        }
        offsets.push(next);
        next += entry_total_len(data.len() as u64);
    }
    {
        let mut builder = tar::Builder::new(&mut counter);
        // Deterministic headers (only the fields we set are meaningful).
        builder.mode(tar::HeaderMode::Deterministic);
        for (name, data) in entries {
            let mut header = tar::Header::new_ustar();
            header.set_entry_type(tar::EntryType::Regular);
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_uid(0);
            header.set_gid(0);
            header.set_mtime(0);
            if let Err(e) = header.set_path(Path::new(name)) {
                return Err(AppendError::Tar {
                    name: name.clone(),
                    detail: e.to_string(),
                });
            }
            // The checksum must be written last (it covers every other field).
            header.set_cksum();
            builder
                .append_data(&mut header, Path::new(name), &data[..])
                .map_err(|e| AppendError::Tar {
                    name: name.clone(),
                    detail: e.to_string(),
                })?;
        }
        // Builder end marker: part of the appended bytes, so it is counted and
        // then dropped again by truncating back to `next`.
        builder.finish().map_err(AppendError::Io)?;
    }
    // Safety net: the predicted layout must equal what was actually written.
    let written_with_marker = counter.position();
    if written_with_marker != next + END_MARKER.len() as u64 {
        return Err(AppendError::Io(std::io::Error::other(
            "tar layout mismatch while recording entry offsets",
        )));
    }
    file.set_len(next).map_err(AppendError::Io)?;
    file.seek(SeekFrom::Start(next)).map_err(AppendError::Io)?;
    file.write_all(&END_MARKER).map_err(AppendError::Io)?;
    file.flush().map_err(AppendError::Io)?;
    file.sync_all().map_err(AppendError::Io)?;
    Ok(offsets)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ssb-tar-unit-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn octal_and_header_parsing() {
        assert_eq!(parse_octal(b"00000000144\0"), 100);
        assert_eq!(parse_octal(b"144        \0"), 100);
        assert_eq!(parse_octal(b"\0\0\0\0\0\0\0\0\0\0\0\0"), 0);
        let mut block = [0u8; BLOCK];
        block[0..6].copy_from_slice(b"a.json");
        block[124..135].copy_from_slice(b"00000000144");
        block[156] = b'0';
        let h = parse_header(&block);
        assert_eq!(h.name, "a.json");
        assert_eq!(h.size, 100);
        assert!(h.is_regular());
        assert!(!h.is_zero_block());
        assert!(parse_header(&[0u8; BLOCK]).is_zero_block());
    }

    #[test]
    fn counting_writer_tracks_position() {
        let dir = temp_dir("counting");
        let path = dir.join("x.tar");
        let mut file = std::fs::File::create(&path).unwrap();
        let mut w = CountingWriter::new(&mut file);
        assert_eq!(w.position(), 0);
        w.write_all(&[1u8; 100]).unwrap();
        assert_eq!(w.position(), 100);
        drop(w);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn append_truncates_marker_and_records_offsets() {
        let dir = temp_dir("append");
        let path = dir.join("a.tar");
        let first = append_entries(&path, &[("0001.jsonl.zst".into(), vec![7u8; 600])]).unwrap();
        assert_eq!(first, vec![0]);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 512 + 1024 + 1024);
        // 512 header + 1024 payload (600 bytes padded) + 1024 end marker.
        let second = append_entries(&path, &[("0002.jsonl.zst".into(), vec![9u8; 10])]).unwrap();
        // The second entry starts where the first one ended.
        assert_eq!(second, vec![1536]);
        // 1536 + 512 (header) + 512 (10-byte payload padded) + 1024 (marker).
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 1536 + 512 + 512 + 1024);
        let mut reader = TarReader::open(&path).unwrap();
        let (h, payload) = reader.read_entry_at(second[0]).unwrap();
        assert_eq!(h.name, "0002.jsonl.zst");
        assert_eq!(payload, vec![9u8; 10]);
        let (h, payload) = reader.read_entry_at(first[0]).unwrap();
        assert_eq!(h.name, "0001.jsonl.zst");
        assert_eq!(payload.len(), 600);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
