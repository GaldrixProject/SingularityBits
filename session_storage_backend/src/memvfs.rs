//! A custom SQLite VFS: the database file lives in memory, its rollback
//! journal lives on disk.
//!
//! ## Why
//!
//! The index is small (a session index is tens of KB) but is consulted on
//! every read and touched on every flush. Keeping the database image in RAM
//! makes every page access a slice copy instead of a syscall, while the journal
//! staying on disk keeps crash recovery real.
//!
//! ## File routing
//!
//! SQLite asks the VFS to open more than one file. This VFS splits by name:
//!
//! | name | backing |
//! |------|---------|
//! | `<store>/…/index.sqlite3` | in-memory image, written back incrementally |
//! | `…-journal`, anything else | passthrough to the real file |
//!
//! The database runs `PRAGMA journal_mode=DELETE`, so a transaction writes its
//! rollback journal to a REAL file and fsyncs it, while page updates land in
//! the memory image. `xSync` then writes those pages back with `pwrite` and
//! fsyncs. No whole-file copy, no rename.
//!
//! ## Crash safety
//!
//! The journal is durable before any page of the image is written back, which
//! is exactly the ordering SQLite relies on:
//!
//! - crash before the journal is synced: the database file is untouched;
//! - crash while pages are being written back: the journal is on disk, so the
//!   next open rolls the partial update back;
//! - crash after the sync but before the journal is deleted: recovery rolls
//!   forward or back from the complete journal;
//!
//! so an interrupted write never leaves a half-updated database behind.
//!
//! ## Storage shape: fixed-size blocks, not one Vec
//!
//! A single growing `Vec<u8>` reallocates and copies, and SQLite writes pages in
//! place. The image is therefore a list of fixed-size blocks: an extension
//! appends a block instead of copying the whole image.
//!
//! ## Locking
//!
//! Every `xLock`/`xUnlock`/`xCheckReservedLock` succeeds. That is safe because
//! the in-process `Mutex` around the handle already serializes all access, and
//! cross-process exclusion is the store lock's job.

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use libsqlite3_sys as ffi;

/// Bytes per storage block. One SQLite page (4096) fits inside one block, so a
/// page access normally touches a single block.
pub const BLOCK_SIZE: usize = 128 * 1024;

/// Name the VFS registers under.
pub const VFS_NAME: &str = "ssb-memory";

/// The in-memory image: fixed-size blocks plus a logical length.
#[derive(Debug, Default)]
pub struct Image {
    blocks: Vec<Vec<u8>>,
    len: usize,
    /// Which blocks changed since the last write-back. The point of the image
    /// is to avoid moving data it does not have to, so `xSync` writes only the
    /// blocks a transaction actually touched.
    dirty: Vec<bool>,
    /// Whether any block is dirty (lets `xSync` skip a pointless fsync).
    anything_dirty: bool,
}

impl Image {
    /// Wrap an existing byte slice, padded out to whole blocks.
    pub fn from_bytes(bytes: &[u8]) -> Image {
        let mut image = Image::default();
        image.len = bytes.len();
        image.dirty = vec![false; bytes.len().div_ceil(BLOCK_SIZE)];
        for chunk in bytes.chunks(BLOCK_SIZE) {
            let mut block = vec![0u8; BLOCK_SIZE];
            block[..chunk.len()].copy_from_slice(chunk);
            image.blocks.push(block);
        }
        image
    }

    /// Grow so that `len` bytes are addressable, appending whole blocks.
    pub fn ensure_len(&mut self, len: usize) {
        if len <= self.len {
            return;
        }
        let need = len.div_ceil(BLOCK_SIZE);
        while self.blocks.len() < need {
            self.blocks.push(vec![0u8; BLOCK_SIZE]);
            self.dirty.push(true);
        }
        self.len = len;
    }

    /// Current logical length.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the image holds no bytes.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Copy `dst.len()` bytes starting at `offset`, zero-filling past the end.
    pub fn read_into(&self, offset: usize, dst: &mut [u8]) {
        let mut written = 0;
        while written < dst.len() {
            let at = offset + written;
            if at >= self.len {
                dst[written..].fill(0);
                return;
            }
            let block = at / BLOCK_SIZE;
            let in_block = at % BLOCK_SIZE;
            let take = (BLOCK_SIZE - in_block)
                .min(dst.len() - written)
                .min(self.len - at);
            dst[written..written + take]
                .copy_from_slice(&self.blocks[block][in_block..in_block + take]);
            written += take;
        }
    }

    /// Write `src` at `offset`, growing the image as needed.
    pub fn write_from(&mut self, offset: usize, src: &[u8]) {
        if src.is_empty() {
            return;
        }
        self.ensure_len(offset + src.len());
        let mut done = 0;
        while done < src.len() {
            let at = offset + done;
            let block = at / BLOCK_SIZE;
            let in_block = at % BLOCK_SIZE;
            let take = (BLOCK_SIZE - in_block).min(src.len() - done);
            self.blocks[block][in_block..in_block + take]
                .copy_from_slice(&src[done..done + take]);
            if let Some(flag) = self.dirty.get_mut(block) {
                *flag = true;
            }
            self.anything_dirty = true;
            done += take;
        }
    }

    /// Truncate to `len` bytes, dropping blocks that are no longer used.
    pub fn truncate(&mut self, len: usize) {
        if len < self.len && self.len > 0 {
            self.anything_dirty = true;
        }
        self.len = len;
        let keep = len.div_ceil(BLOCK_SIZE);
        self.blocks.truncate(keep);
        self.dirty.resize(keep, true);
    }

    /// Copy out a range as a contiguous vector (used for write-back).
    pub fn range(&self, offset: usize, len: usize) -> Vec<u8> {
        let mut out = vec![0u8; len];
        self.read_into(offset, &mut out);
        out
    }

    /// Serialize the whole image.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.range(0, self.len)
    }

    /// Collect the dirty regions as `(offset, bytes)` runs and clear the flags.
    ///
    /// Consecutive dirty blocks merge into one run so a transaction that
    /// touches neighbouring pages costs a single `pwrite`.
    pub fn dirty_runs(&self) -> Vec<(usize, Vec<u8>)> {
        if !self.anything_dirty {
            return Vec::new();
        }
        let mut runs: Vec<(usize, Vec<u8>)> = Vec::new();
        let mut index = 0;
        while index < self.blocks.len() {
            if !self.dirty.get(index).copied().unwrap_or(false) {
                index += 1;
                continue;
            }
            let start = index;
            while index < self.blocks.len() && self.dirty.get(index).copied().unwrap_or(false) {
                index += 1;
            }
            // Bytes inside the last block past `len` are padding, not content.
            let offset = start * BLOCK_SIZE;
            let end = (index * BLOCK_SIZE).min(self.len);
            let take = end.saturating_sub(offset);
            if take > 0 {
                runs.push((offset, self.range(offset, take)));
            }
        }
        runs
    }

    /// Forget that anything is dirty. Called only after the write-back is
    /// durable, so a failed write keeps its retry.
    pub fn clear_dirty(&mut self) {
        for flag in &mut self.dirty {
            *flag = false;
        }
        self.anything_dirty = false;
    }
}

/// What a single opened file is backed by.
#[derive(Debug)]
pub enum Backing {
    /// The database itself: pages live in this image.
    Memory(Arc<Mutex<Image>>),
    /// Everything else (rollback journal, temp files): a real file handle.
    Real(File),
}

/// Everything one open file owns; `pAppData` of the VFS points at the registry.
#[derive(Debug, Default)]
pub struct Registry {
    images: Mutex<std::collections::HashMap<String, Arc<Mutex<Image>>>>,
    /// Which database paths are written back to a real file on `xSync`.
    ///
    /// Lives on the shared registry (not on the per-open file handle) because
    /// SQLite owns and zero-initializes the handle storage; the registry is the
    /// only thing both sides can reliably reach.
    targets: Mutex<std::collections::HashMap<String, PersistTarget>>,
    /// Set by xSync; the owner drains it to decide whether to persist.
    dirty: AtomicI32,
}

impl Registry {
    /// Register (or fetch) the image a database path materializes into.
    pub fn image_for(&self, path: &str, initial: Image) -> Arc<Mutex<Image>> {
        let mut images = self.images.lock().unwrap_or_else(|e| e.into_inner());
        images
            .entry(path.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(initial)))
            .clone()
    }

    /// Bind a database path to the file its image is written back to.
    pub fn set_target(&self, path: &str, target: PersistTarget) {
        let mut targets = self.targets.lock().unwrap_or_else(|e| e.into_inner());
        targets.insert(path.to_string(), target);
    }

    /// The write-back target for a database path, if one is bound.
    pub fn target_for(&self, path: &str) -> Option<PersistTarget> {
        let targets = self.targets.lock().unwrap_or_else(|e| e.into_inner());
        targets.get(path).cloned()
    }

    /// Take and clear the dirty flag.
    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(0, Ordering::SeqCst) != 0
    }
}

/// One SQLite file handle: the vfs header plus our state.
#[repr(C)]
pub struct MemFile {
    base: ffi::sqlite3_file,
    registry: *const Registry,
    backing: Option<Backing>,
    /// Filesystem path of the database image this handle was opened for;
    /// `None` for a passthrough file.
    image_path: Option<String>,
}

/// Where an image is written back to on `xSync`.
#[derive(Debug, Clone)]
pub struct PersistTarget {
    /// The database file on disk.
    pub path: std::path::PathBuf,
}

struct VfsSlot {
    vfs: ffi::sqlite3_vfs,
    io: ffi::sqlite3_io_methods,
    name: CString,
    registry: Box<Registry>,
}

// SAFETY: the slot is only mutated during `install`, before any SQLite call,
// and the pointers it hands out live for the process lifetime.
unsafe impl Send for VfsSlot {}
unsafe impl Sync for VfsSlot {}

static VFS: OnceLock<Mutex<Option<Box<VfsSlot>>>> = OnceLock::new();

fn slot() -> &'static Mutex<Option<Box<VfsSlot>>> {
    VFS.get_or_init(|| Mutex::new(None))
}

/// Register the VFS (once per process) and return its name.
pub fn install() -> &'static str {
    let mut guard = slot().lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        let mut vfs: ffi::sqlite3_vfs = unsafe { std::mem::zeroed() };
        vfs.iVersion = 1;
        vfs.szOsFile = std::mem::size_of::<MemFile>() as c_int;
        vfs.mxPathname = 512;
        vfs.xOpen = Some(x_open);
        vfs.xDelete = Some(x_delete);
        vfs.xAccess = Some(x_access);
        vfs.xFullPathname = Some(x_full_pathname);
        vfs.xRandomness = Some(x_randomness);
        vfs.xSleep = Some(x_sleep);
        vfs.xCurrentTime = Some(x_current_time);

        let io = ffi::sqlite3_io_methods {
            iVersion: 1,
            xClose: Some(x_close),
            xRead: Some(x_read),
            xWrite: Some(x_write),
            xTruncate: Some(x_truncate),
            xSync: Some(x_sync),
            xFileSize: Some(x_file_size),
            xLock: Some(x_lock),
            xUnlock: Some(x_unlock),
            xCheckReservedLock: Some(x_check_reserved_lock),
            xFileControl: Some(x_file_control),
            xSectorSize: Some(x_sector_size),
            xDeviceCharacteristics: Some(x_device_characteristics),
            xShmMap: None,
            xShmLock: None,
            xShmBarrier: None,
            xShmUnmap: None,
            xFetch: None,
            xUnfetch: None,
        };

        let name = CString::new(VFS_NAME).expect("static name");
        let mut boxed = Box::new(VfsSlot {
            vfs,
            io,
            name,
            registry: Box::new(Registry::default()),
        });
        boxed.vfs.zName = boxed.name.as_ptr();
        // `pAppData` must be the address of the heap Registry, not the address
        // of the Box field itself: the Box moves with `boxed`, the heap value
        // does not, which is what makes the pointer survive into the slot.
        let registry_ptr: *const Registry = &*boxed.registry;
        boxed.vfs.pAppData = registry_ptr.cast_mut().cast::<c_void>();
        // SAFETY: `boxed` moves into the process-lifetime slot, so the
        // pointers handed to SQLite stay valid.
        unsafe { ffi::sqlite3_vfs_register(&mut boxed.vfs, 0) };
        *guard = Some(boxed);
    }
    VFS_NAME
}

/// Bind `path` to an image (created empty or fetched if already registered).
pub fn register_image(path: &str, image: Image) -> Arc<Mutex<Image>> {
    install();
    let guard = slot().lock().unwrap_or_else(|e| e.into_inner());
    let slot = guard.as_ref().expect("install() populated the slot");
    slot.registry.image_for(path, image)
}

///
/// Bind `path` to the file its image is written back to on `xSync`.
///
/// Must be called before opening the connection: it also registers the path's
/// image, so the open finds the loaded content instead of an empty image.
pub fn bind(path: &str, image: Image, target: PersistTarget) {
    install();
    let guard = slot().lock().unwrap_or_else(|e| e.into_inner());
    let slot = guard.as_ref().expect("install() populated the slot");
    slot.registry.image_for(path, image);
    slot.registry.set_target(path, target);
}

/// Whether xSync has fired since the last check.
pub fn take_dirty() -> bool {
    let guard = slot().lock().unwrap_or_else(|e| e.into_inner());
    guard.as_ref().map(|s| s.registry.take_dirty()).unwrap_or(false)
}

/// True when `path` is a database file this VFS serves from memory, rather than
/// a rollback journal or temp file it passes through to the real filesystem.
fn is_database_path(path: &str) -> bool {
    !(path.ends_with("-journal") || path.ends_with("-wal") || path.ends_with("-shm"))
}

unsafe fn file_mut(p: *mut ffi::sqlite3_file) -> Option<&'static mut MemFile> {
    if p.is_null() {
        return None;
    }
    Some(&mut *(p as *mut MemFile))
}

unsafe extern "C" fn x_open(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let Some(target) = file_mut(file) else {
        return ffi::SQLITE_IOERR;
    };
    let vfs = &mut *_vfs;
    let registry = vfs.pAppData as *const Registry;
    let path = if z_name.is_null() {
        String::new()
    } else {
        CStr::from_ptr(z_name).to_string_lossy().into_owned()
    };
    // SQLite hands us uninitialized storage of `szOsFile` bytes. Assigning to a
    // field of a not-yet-initialized Rust value runs the OLD value's drop glue,
    // which walks garbage pointers. Build the whole handle first and move it in:
    // `MemFile` never reads its own prior contents.
    let fresh = MemFile {
        base: ffi::sqlite3_file { pMethods: std::ptr::null() },
        registry,
        backing: None,
        image_path: None,
    };
    // `ptr::write` rather than `*target = fresh`: the destination is
    // uninitialized, so assignment would drop garbage.
    std::ptr::write(target, fresh);
    let guard = slot().lock().unwrap_or_else(|e| e.into_inner());
    let Some(s) = guard.as_ref() else {
        return ffi::SQLITE_IOERR;
    };
    target.base.pMethods = &s.io as *const ffi::sqlite3_io_methods;
    if !out_flags.is_null() {
        *out_flags = flags;
    }

    if is_database_path(&path) {
        let image = {
            let r = &*registry;
            let mut images = r.images.lock().unwrap_or_else(|e| e.into_inner());
            images
                .entry(path.clone())
                .or_insert_with(|| Arc::new(Mutex::new(Image::default())))
                .clone()
        };
        target.backing = Some(Backing::Memory(image));
        target.image_path = Some(path);
        return ffi::SQLITE_OK;
    }

    // Rollback journal and any other side file: a real file, so recovery data
    // is on disk before any page of the image is written back.
    let opened = if flags & ffi::SQLITE_OPEN_READONLY != 0 {
        OpenOptions::new().read(true).open(Path::new(&path))
    } else {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(Path::new(&path))
    };
    match opened {
        Ok(handle) => {
            target.backing = Some(Backing::Real(handle));
            ffi::SQLITE_OK
        }
        Err(_) => ffi::SQLITE_CANTOPEN,
    }
}

unsafe extern "C" fn x_close(file: *mut ffi::sqlite3_file) -> c_int {
    if let Some(f) = file_mut(file) {
        f.backing = None;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let Some(f) = file_mut(file) else {
        return ffi::SQLITE_IOERR_READ;
    };
    let Some(backing) = f.backing.as_ref() else {
        return ffi::SQLITE_IOERR_READ;
    };
    if amt <= 0 {
        return ffi::SQLITE_OK;
    }
    let dst = std::slice::from_raw_parts_mut(buf as *mut u8, amt as usize);
    match backing {
        Backing::Memory(image) => {
            let guard = image.lock().unwrap_or_else(|e| e.into_inner());
            let start = offset as usize;
            guard.read_into(start, dst);
            if start >= guard.len() {
                ffi::SQLITE_IOERR_SHORT_READ
            } else {
                ffi::SQLITE_OK
            }
        }
        Backing::Real(handle) => match handle.read_at(dst, offset as u64) {
            Ok(n) if n == dst.len() => ffi::SQLITE_OK,
            Ok(_) => ffi::SQLITE_IOERR_SHORT_READ,
            Err(_) => ffi::SQLITE_IOERR_READ,
        },
    }
}

unsafe extern "C" fn x_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    amt: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let Some(f) = file_mut(file) else {
        return ffi::SQLITE_IOERR_WRITE;
    };
    let Some(backing) = f.backing.as_ref() else {
        return ffi::SQLITE_IOERR_WRITE;
    };
    if amt <= 0 {
        return ffi::SQLITE_OK;
    }
    let src = std::slice::from_raw_parts(buf as *const u8, amt as usize);
    match backing {
        Backing::Memory(image) => {
            let mut guard = image.lock().unwrap_or_else(|e| e.into_inner());
            guard.write_from(offset as usize, src);
            ffi::SQLITE_OK
        }
        Backing::Real(handle) => match handle.write_all_at(src, offset as u64) {
            Ok(()) => ffi::SQLITE_OK,
            Err(_) => ffi::SQLITE_IOERR_WRITE,
        },
    }
}

unsafe extern "C" fn x_truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    let Some(f) = file_mut(file) else {
        return ffi::SQLITE_IOERR_TRUNCATE;
    };
    match f.backing.as_mut() {
        Some(Backing::Memory(image)) => {
            let mut guard = image.lock().unwrap_or_else(|e| e.into_inner());
            guard.truncate(size.max(0) as usize);
            ffi::SQLITE_OK
        }
        Some(Backing::Real(handle)) => match handle.set_len(size.max(0) as u64) {
            Ok(()) => ffi::SQLITE_OK,
            Err(_) => ffi::SQLITE_IOERR_TRUNCATE,
        },
        None => ffi::SQLITE_IOERR_TRUNCATE,
    }
}

/// The commit point.
///
/// A journal-backed file is fsynced directly. For the database image this
/// writes the dirty pages back with `pwrite` — incrementally, never as a
/// whole-file replacement — and then fsyncs, so on return the update is on
/// disk. The rollback journal was already durable before this point, which is
/// what makes an interrupted write-back recoverable.
unsafe extern "C" fn x_sync(file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    let Some(f) = file_mut(file) else {
        return ffi::SQLITE_IOERR_FSYNC;
    };
    match f.backing.as_ref() {
        Some(Backing::Real(handle)) => match handle.sync_all() {
            Ok(()) => ffi::SQLITE_OK,
            Err(_) => ffi::SQLITE_IOERR_FSYNC,
        },
        Some(Backing::Memory(image)) => {
            let target = f
                .image_path
                .as_ref()
                .and_then(|path| f.registry.as_ref().and_then(|r| r.target_for(path)));
            let Some(target) = target else {
                // Nobody wired a file to this image: it is scratch space.
                return ffi::SQLITE_OK;
            };
            match write_back(image, &target.path) {
                Ok(()) => {
                    if let Some(registry) = f.registry.as_ref() {
                        registry.dirty.store(1, Ordering::SeqCst);
                    }
                    ffi::SQLITE_OK
                }
                Err(_) => ffi::SQLITE_IOERR_FSYNC,
            }
        }
        None => ffi::SQLITE_IOERR_FSYNC,
    }
}

/// Write the image out in place: extend, overwrite, truncate, fsync.
///
/// In-place `pwrite` of exactly the image length keeps the file the same size
/// as the image and never produces a second copy, so a crash mid-write is
/// covered by the rollback journal rather than by file-name atomicity.
pub fn write_back(image: &Arc<Mutex<Image>>, path: &Path) -> io::Result<()> {
    // Copy only the dirty blocks out of the image, under the lock, and take the
    // dirty flags with them. The write itself then happens outside the lock.
    // Copy the dirty regions out WITHOUT clearing their flags. If any write
    // below fails, the blocks stay marked so the next sync retries them;
    // dropping the flags first would silently lose that retry.
    let (runs, len) = {
        let guard = image.lock().unwrap_or_else(|e| e.into_inner());
        (guard.dirty_runs(), guard.len())
    };
    let changed = !runs.is_empty();

    let handle = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)?;

    // Contiguous dirty blocks are written as one pwrite instead of one call per
    // block: a page-aligned transaction usually dirties a single run.
    for (offset, bytes) in &runs {
        handle.write_all_at(bytes, *offset as u64)?;
    }
    // A truncation is not a block write, so the file length always follows the
    // image length.
    if handle.metadata()?.len() != len as u64 {
        handle.set_len(len as u64)?;
    }
    if changed {
        handle.sync_all()?;
        // Only now that the bytes are durable may the dirty flags be cleared.
        let mut guard = image.lock().unwrap_or_else(|e| e.into_inner());
        guard.clear_dirty();
    }
    Ok(())
}

unsafe extern "C" fn x_file_size(file: *mut ffi::sqlite3_file, out: *mut ffi::sqlite3_int64) -> c_int {
    let Some(f) = file_mut(file) else {
        return ffi::SQLITE_IOERR_FSTAT;
    };
    let len = match f.backing.as_ref() {
        Some(Backing::Memory(image)) => image.lock().unwrap_or_else(|e| e.into_inner()).len(),
        Some(Backing::Real(handle)) => match handle.metadata() {
            Ok(meta) => meta.len() as usize,
            Err(_) => return ffi::SQLITE_IOERR_FSTAT,
        },
        None => return ffi::SQLITE_IOERR_FSTAT,
    };
    if !out.is_null() {
        *out = len as ffi::sqlite3_int64;
    }
    ffi::SQLITE_OK
}

// The in-process Mutex already serializes every access, so SQLite's own file
// locking adds nothing here. Cross-process exclusion is the store lock's job.
unsafe extern "C" fn x_lock(_: *mut ffi::sqlite3_file, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_unlock(_: *mut ffi::sqlite3_file, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_check_reserved_lock(_: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    if !out.is_null() {
        *out = 0;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_control(_: *mut ffi::sqlite3_file, _: c_int, _: *mut c_void) -> c_int {
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn x_sector_size(_: *mut ffi::sqlite3_file) -> c_int {
    4096
}

unsafe extern "C" fn x_device_characteristics(_: *mut ffi::sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_ATOMIC | ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
}

unsafe extern "C" fn x_delete(_: *mut ffi::sqlite3_vfs, z_name: *const c_char, _: c_int) -> c_int {
    if z_name.is_null() {
        return ffi::SQLITE_IOERR_DELETE;
    }
    let path = CStr::from_ptr(z_name).to_string_lossy().into_owned();
    match std::fs::remove_file(&path) {
        Ok(()) => ffi::SQLITE_OK,
        // A missing file is not an error for SQLite (it deletes journals
        // defensively).
        Err(_) => ffi::SQLITE_OK,
    }
}

unsafe extern "C" fn x_access(
    _: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    _: c_int,
    out: *mut c_int,
) -> c_int {
    let path = if z_name.is_null() {
        String::new()
    } else {
        CStr::from_ptr(z_name).to_string_lossy().into_owned()
    };
    // A database path is always "accessible": its content is the memory image.
    let exists = is_database_path(&path) || Path::new(&path).exists();
    if !out.is_null() {
        *out = i32::from(exists);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_full_pathname(
    _: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    out: c_int,
    z_out: *mut c_char,
) -> c_int {
    if out <= 0 || z_out.is_null() {
        return ffi::SQLITE_CANTOPEN;
    }
    let source = if name.is_null() { &b""[..] } else { CStr::from_ptr(name).to_bytes() };
    let n = source.len().min(out as usize - 1);
    std::ptr::copy_nonoverlapping(source.as_ptr() as *const c_char, z_out, n);
    *z_out.add(n) = 0;
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_randomness(_: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    // SQLite wants entropy to seed its PRNG for temporary keys; the memory image
    // contributes none of its own.
    if !out.is_null() && n > 0 {
        for i in 0..n as isize {
            *out.offset(i) = (i as u8).wrapping_mul(31) as i8;
        }
    }
    n
}

unsafe extern "C" fn x_sleep(_: *mut ffi::sqlite3_vfs, microseconds: c_int) -> c_int {
    if microseconds > 0 {
        std::thread::sleep(std::time::Duration::from_micros(microseconds as u64));
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_current_time(_: *mut ffi::sqlite3_vfs, out: *mut f64) -> c_int {
    if !out.is_null() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        *out = now / 86400.0 + 2440587.5;
    }
    ffi::SQLITE_OK
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_reads_and_writes_across_block_boundaries() {
        let mut image = Image::default();
        image.write_from(BLOCK_SIZE - 4, &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(image.len(), BLOCK_SIZE + 4);
        let mut out = [0u8; 8];
        image.read_into(BLOCK_SIZE - 4, &mut out);
        assert_eq!(out, [1, 2, 3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn reads_past_the_end_are_zero_filled() {
        let image = Image::from_bytes(&[9, 9]);
        let mut out = [7u8; 6];
        image.read_into(0, &mut out);
        assert_eq!(out, [9, 9, 0, 0, 0, 0]);
    }

    #[test]
    fn round_trip_through_bytes_preserves_content() {
        let original: Vec<u8> = (0..(BLOCK_SIZE * 2 + 123)).map(|i| (i % 251) as u8).collect();
        let image = Image::from_bytes(&original);
        assert_eq!(image.len(), original.len());
        assert_eq!(image.to_bytes(), original);
    }

    #[test]
    fn truncate_drops_blocks_but_keeps_length() {
        let mut image = Image::default();
        image.write_from(0, &vec![5u8; BLOCK_SIZE * 2]);
        image.truncate(100);
        assert_eq!(image.len(), 100);
        assert_eq!(image.to_bytes().len(), 100);
        assert_eq!(image.blocks.len(), 1);
    }

    #[test]
    fn database_paths_are_distinguished_from_journals() {
        assert!(is_database_path("/x/index.sqlite3"));
        assert!(!is_database_path("/x/index.sqlite3-journal"));
        assert!(!is_database_path("/x/index.sqlite3-wal"));
    }
}

#[cfg(test)]
mod vfs_integration {
    use super::*;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("ssb-memvfs-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    #[test]
    fn sqlite_persists_through_the_memory_vfs() {
        let dir = temp_dir("persist");
        let db_path = dir.join("index.sqlite3");
        let path = db_path.to_string_lossy().into_owned();
        let name = install();
        bind(&path, Image::default(), PersistTarget { path: db_path.clone() });

        {
            let conn = rusqlite::Connection::open_with_flags_and_vfs(
                &path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE,
                name,
            )
            .expect("open on memory vfs");
            conn.pragma_update(None, "journal_mode", "DELETE")
                .expect("journal mode");
            conn.execute_batch(
                "CREATE TABLE \"index\"(name TEXT PRIMARY KEY, first_seq INTEGER);\
                 CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);",
            )
            .expect("schema");
            for i in 0..64 {
                conn.execute(
                    "INSERT INTO \"index\" VALUES (?1, ?2)",
                    rusqlite::params![format!("seg-{i:04}"), i],
                )
                .expect("insert");
            }
            // Force a checkpoint commit so xSync runs and writes back.
            conn.execute_batch("PRAGMA wal_checkpoint; VACUUM;")
                .unwrap_or(());
        }

        // The image must hold a real SQLite database on disk.
        let bytes = std::fs::read(&db_path).expect("db written to disk");
        assert_eq!(&bytes[0..16], b"SQLite format 3\0", "not a sqlite file");
        assert!(bytes.len() >= 4096);

        // Re-open the file with stock SQLite (no VFS) and read the rows back.
        let check = rusqlite::Connection::open(&db_path).expect("plain open");
        let n: i64 = check
            .query_row("SELECT COUNT(*) FROM \"index\"", [], |r| r.get(0))
            .expect("count");
        assert_eq!(n, 64, "rows did not survive the write-back");
        drop(check);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
