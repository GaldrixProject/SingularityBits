//! # session_storage_dsh - Cordis-plugin adapter stub
//!
//! This crate is the **adapter layer** that bridges the Rust core library
//! (session_storage) to the dsh (Cordis) plugin system. In the dsh architecture
//! the session-persistence seam is explicit: @deepseek-ai/dsh-session-persistence
//! exports only the abstract SessionPersistence service (5 methods), the
//! SessionHandle contract, stable error classes, and shared validation helpers.
//! Each backend (JSONL, SQLite, object storage, ...) owns its full storage
//! runtime and registers ctx.sessionPersistence via super(ctx) (the Cordis
//! Service mechanism).
//!
//! ## What this adapter will do (future work)
//!
//! - Wrap a concrete session_storage backend (a SessionPersistence impl) and
//!   expose it to the JS/Cordis side as a Cordis Service named
//!   "sessionPersistence", registered via super(ctx).
//! - Wrap an AttachmentStore impl and register it as the "attachments" service.
//! - Map Rust SessionError / AttachmentError variants to the stable JS error
//!   classes consumers branch on.
//! - Supply per-workspace routing context (cwd) from session headers / request
//!   context, since the attachment seam itself is workspace-agnostic.
//!
//! ## Current status
//!
//! Compilable skeleton: PluginAdapter holds the core layout and a backend
//! reference placeholder. Concrete backend wiring and Cordis registration are
//! marked TODO. cargo build / cargo check pass.

use async_trait::async_trait;
use session_storage::{
    AttachmentStore, SessionError, SessionHandle, SessionPersistence, WorkspaceLayout,
};
use std::path::PathBuf;

/// The Cordis-plugin adapter for the session-storage core.
///
/// Holds the core WorkspaceLayout (the central-store split) and a placeholder
/// for the concrete backend(s). TODO: wire a real SessionPersistence /
/// AttachmentStore implementation and register them as Cordis services.
#[derive(Clone, Debug)]
pub struct PluginAdapter {
    /// Central-store layout mounted at an absolute private base.
    layout: WorkspaceLayout,
    /// TODO: concrete backend(s) implementing SessionPersistence /
    /// AttachmentStore. Skeleton keeps this empty.
    backend: Option<BackendPlaceholder>,
}

/// Placeholder for a concrete storage backend. TODO: replace with a real
/// SessionPersistence + AttachmentStore implementation (JSONL, SQLite, ...).
#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct BackendPlaceholder {
    name: String,
}

impl PluginAdapter {
    /// Create an adapter mounted at base.
    pub fn new(base: PathBuf) -> Self {
        PluginAdapter {
            layout: WorkspaceLayout::new(base),
            backend: None,
        }
    }

    /// The core layout (exposed for routing helpers).
    pub fn layout(&self) -> &WorkspaceLayout {
        &self.layout
    }

    /// The mounted base path.
    pub fn base(&self) -> PathBuf {
        self.layout.base().to_path_buf()
    }

    /// Install a concrete backend. TODO: accept a real
    /// Box<dyn SessionPersistence> + Box<dyn AttachmentStore> once implemented.
    pub fn install_backend(&mut self, name: &str) -> &mut Self {
        self.backend = Some(BackendPlaceholder {
            name: name.to_string(),
        });
        self
    }

    /// TODO: register the SessionPersistence service with the Cordis (dsh)
    /// runtime via super(ctx), so consumers can ctx.get("sessionPersistence")
    /// / ctx.inject(["sessionPersistence"]).
    pub fn register_session_persistence(&self) -> Result<(), SessionError> {
        let _ = self.backend.as_ref();
        // TODO: bridge to the JS/Cordis Service registry.
        todo!("bridge SessionPersistence to the Cordis service registry")
    }

    /// TODO: register the AttachmentStore seam as a Cordis service, supplying
    /// per-workspace routing context (cwd) from session header / request.
    pub fn register_attachments(&self) -> Result<(), SessionError> {
        let _ = self.backend.as_ref();
        // TODO: bridge to the JS/Cordis AttachmentStore service.
        todo!("bridge AttachmentStore to the Cordis service registry")
    }

    /// TODO: map a Rust SessionError to the stable JS error class.
    pub fn map_session_error(&self, _err: &SessionError) -> &'static str {
        // TODO: return the canonical stable error class name.
        "SessionError"
    }

    /// TODO: map a Rust AttachmentError to the stable JS error class.
    pub fn map_attachment_error(
        &self,
        _err: &session_storage::AttachmentError,
    ) -> &'static str {
        // TODO: return the canonical stable error class name.
        "AttachmentError"
    }
}

/// Proof-of-use so this crate actually depends on the core traits (compiles
/// against the skeleton interfaces). TODO: delete once real wiring exists.
#[allow(dead_code)]
mod smoke {
    use super::*;

    /// A stub backend that will eventually implement SessionPersistence.
    pub struct StubPersistence;

    #[async_trait]
    impl SessionPersistence for StubPersistence {
        async fn create(
            &self,
            _header: &session_storage::SessionHeader,
            _opts: session_storage::CreateOptions,
        ) -> Result<Box<dyn SessionHandle>, SessionError> {
            // TODO: real create path.
            todo!("implement create")
        }
        async fn open(
            &self,
            _id: &session_storage::SessionId,
            _access: session_storage::SessionAccess,
            _opts: session_storage::OpenOptions,
        ) -> Result<Box<dyn SessionHandle>, SessionError> {
            // TODO: real open path.
            todo!("implement open")
        }
        async fn flush(&self) -> Result<(), SessionError> {
            // TODO: backend-level durability barrier.
            todo!("implement flush")
        }
        async fn stat(
            &self,
            _id: &session_storage::SessionId,
            _opts: session_storage::StatOptions,
        ) -> Result<Option<session_storage::SessionSnapshot>, SessionError> {
            // TODO: real stat path.
            todo!("implement stat")
        }
        async fn list(
            &self,
            _opts: session_storage::ListOptions,
        ) -> Result<Vec<session_storage::SessionSnapshot>, SessionError> {
            // TODO: real list path.
            todo!("implement list")
        }
    }

    /// A stub handle that will eventually implement SessionHandle.
    pub struct StubHandle;

    #[async_trait]
    impl SessionHandle for StubHandle {
        async fn read(
            &self,
            _offset: session_storage::SessionLogOffset,
            _length: Option<usize>,
        ) -> Result<session_storage::ReadResult, SessionError> {
            // TODO: real read path.
            todo!("implement read")
        }
        async fn append(
            &mut self,
            _events: Vec<session_storage::SessionEvent>,
        ) -> Result<(), SessionError> {
            // TODO: real append path.
            todo!("implement append")
        }
        async fn flush(&self) -> Result<(), SessionError> {
            // TODO: handle-level durability barrier.
            todo!("implement flush")
        }
        async fn close(&self) -> Result<(), SessionError> {
            // TODO: release resources / write ownership.
            todo!("implement close")
        }
    }

    /// A stub attachment store that will eventually implement AttachmentStore.
    pub struct StubAttachments;

    #[async_trait]
    impl AttachmentStore for StubAttachments {
        async fn save_image(
            &self,
            _input: session_storage::SaveImageAttachment,
        ) -> Result<session_storage::ImageAttachmentRef, session_storage::AttachmentError> {
            // TODO: real save path.
            todo!("implement save_image")
        }
        async fn read_image(
            &self,
            _reference: &session_storage::ImageAttachmentRef,
            _signal: &session_storage::CancellationSignal,
        ) -> Result<session_storage::StoredImageAttachment, session_storage::AttachmentError> {
            // TODO: real read path.
            todo!("implement read_image")
        }
        async fn read_image_request(
            &self,
            _reference: &session_storage::ImageAttachmentRef,
            _target: &session_storage::ImageRequestTarget,
        ) -> Result<session_storage::RequestImageAttachment, session_storage::AttachmentError> {
            // TODO: real request path.
            todo!("implement read_image_request")
        }
        fn image_host_path(
            &self,
            _reference: &session_storage::ImageAttachmentRef,
        ) -> Option<PathBuf> {
            // TODO: derive content-addressed host path.
            todo!("implement image_host_path")
        }
        async fn save_file(
            &self,
            _input: session_storage::SaveFileAttachment,
        ) -> Result<session_storage::FileAttachmentRef, session_storage::AttachmentError> {
            // TODO: real save path.
            todo!("implement save_file")
        }
        async fn read_file(
            &self,
            _reference: &session_storage::FileAttachmentRef,
            _signal: &session_storage::CancellationSignal,
        ) -> Result<session_storage::StoredFileAttachment, session_storage::AttachmentError> {
            // TODO: real read path.
            todo!("implement read_file")
        }
    }
}

/// Ensure the adapter compiles against the core layout helpers.
pub fn workspace_dirs(layout: &WorkspaceLayout, cwd: &str) -> (PathBuf, PathBuf) {
    (layout.sessions_dir(cwd), layout.attachments_dir(cwd))
}
