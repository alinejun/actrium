// `lifecycle::node::Inner::start` boxes a deliberately large startup state
// machine here so downstream crates never need to lay out its nested loops.
#![recursion_limit = "256"]

//! # actr-hyper
//!
//! Hyper — Actr platform layer + runtime infrastructure
//!
//! ## Positioning
//!
//! Hyper is the operating system for Actrs: it defines boundaries (Sandbox), provides platform
//! primitives, and carries the full runtime infrastructure (transport, routing, lifecycle management).
//!
//! An Actr cannot open a database on its own, cannot hold its own private key, and cannot claim
//! to be a certain type — everything must go through Hyper's controlled interfaces.
//!
//! ## Responsibilities
//!
//! ### Platform Layer (formerly Hyper)
//!
//! - Package signature verification (binary_hash + publisher signature)
//! - Actr bootstrap (registers with Issuer on behalf of the Actr, obtains credential)
//! - Storage namespace isolation (independent SQLite space per Actr)
//! - Cryptographic primitives (Ed25519 sign/verify, Actr does not hold raw private keys)
//! - Runtime lifecycle management (ActrNode lifecycle for Executor execution bodies)
//!
//! ### Runtime Infrastructure (formerly actr-runtime)
//!
//! - **Actr Lifecycle**: system init, node start/stop (ActrNode / ActrRef)
//! - **Message Transport**: layered architecture (Wire -> Transport -> Gate -> Dispatch)
//! - **Communication Modes**: in-process (zero-copy) and cross-process (WebRTC / WebSocket)
//! - **Message Persistence**: SQLite-backed Mailbox (ACID guarantees)
//! - **Observability**: logging, distributed tracing (OpenTelemetry, optional feature)
//! - **WASM Engine**: WASM actr execution (optional feature)
//!
//! ## Architecture Layers
//!
//! ```text
//! ┌─────────────────────────────────────────────────────┐
//! │  Platform (Hyper)                                   │  Issuer Bootstrap
//! │  Sandbox / Verify / Storage / KeyCache              │  Package Verify
//! ├─────────────────────────────────────────────────────┤
//! │  Lifecycle Management (ActrNode → ActrRef)
//! ├─────────────────────────────────────────────────────┤
//! │  Layer 3: Inbound Dispatch                          │  DataChunkRegistry
//! │           (Fast Path Routing)                       │  MediaFrameRegistry
//! ├─────────────────────────────────────────────────────┤
//! │  Layer 2: Outbound Adapters (internal)             │  HostGate
//! │           (Message Sending)                         │  PeerGate
//! ├─────────────────────────────────────────────────────┤
//! │  Layer 1: Transport                                 │  Lane (core abstraction)
//! │           (Channel Management)                      │  HostTransport
//! │                                                     │  PeerTransport
//! ├─────────────────────────────────────────────────────┤
//! │  Layer 0: Wire                                      │  RtcPeerController
//! │           (Physical Connections)                     │  RtcConnectionManager
//! │                                                     │  SignalingClient
//! └─────────────────────────────────────────────────────┘
//! ```
//!
//! ## Non-Goals
//!
//! Hyper does not understand business logic, does not perform business-level message routing,
//! and is unaware of business relationships between Actrs.
//! The `hyper_send`/`hyper_recv` provided in WASM mode are network I/O primitives;
//! routing decisions are made by the ActrNode running inside the WASM.

// ═══════════════════════════════════════════════════════════════════════════════
// Platform modules (cross-platform)
// ═══════════════════════════════════════════════════════════════════════════════

pub mod config;
#[cfg(all(
    not(target_arch = "wasm32"),
    any(
        feature = "wasm-engine",
        all(
            feature = "oci-engine",
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
))]
pub mod egress;
pub mod error;
#[cfg(all(
    not(target_arch = "wasm32"),
    feature = "wasm-engine",
    not(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))
))]
#[path = "oci/permissions/https_stream.rs"]
mod https_stream;
#[cfg(all(
    feature = "oci-engine",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) use oci::https_stream;

// Runtime error re-exports (from actr_protocol, distinct from HyperError)
pub mod runtime_error;

// RFC-0400 audited timer facade and source-controlled inventory. Production
// code must not construct Tokio timers directly outside this module.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod timer;

// Verify module: TrustProvider trait + built-in verifiers (native-only).
// The verified manifest / package types live in `actr_pack` and are
// re-exported below for downstream consumers.
pub mod verify;

// ═══════════════════════════════════════════════════════════════════════════════
// Native-only modules (excluded on wasm32)
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(not(target_arch = "wasm32"))]
pub mod actr_ref;
#[cfg(not(target_arch = "wasm32"))]
pub mod actrium;
#[cfg(not(target_arch = "wasm32"))]
pub mod issuer_client;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod key_cache;
#[cfg(not(target_arch = "wasm32"))]
pub mod storage;

// Runtime infrastructure modules (native-only)
#[cfg(all(not(target_arch = "wasm32"), feature = "test-utils"))]
pub mod inbound;
#[cfg(all(not(target_arch = "wasm32"), not(feature = "test-utils")))]
pub(crate) mod inbound;
#[cfg(not(target_arch = "wasm32"))]
pub mod lifecycle;
#[cfg(all(not(target_arch = "wasm32"), feature = "test-utils"))]
pub mod outbound;
#[cfg(all(not(target_arch = "wasm32"), not(feature = "test-utils")))]
pub(crate) mod outbound;
#[cfg(not(target_arch = "wasm32"))]
pub mod transport;
#[cfg(not(target_arch = "wasm32"))]
pub mod wire;

// Shared helpers for integration tests (native-only)
#[cfg(all(not(target_arch = "wasm32"), feature = "test-utils"))]
pub mod test_support;

// Per-hop RPC cancellation scopes: cooperative cancel/deadline
// propagation for linked-guest calls (#390).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod request_scope;

// Context (native-only, depends on transport/wire)
#[cfg(not(target_arch = "wasm32"))]
pub mod context;
#[cfg(not(target_arch = "wasm32"))]
pub mod topology;

// Service lookup rules for opening an instance
pub mod service_lookup;

// Runtime workload abstraction (native-only, WASM/dynclib host)
#[cfg(not(target_arch = "wasm32"))]
pub mod workload;

// Per-actr serial command runner: replaces the node-global
// `Arc<Mutex<Workload>>` with a command channel feeding one owning task.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod executor;

// In-memory conflict-key dispatch scheduling layer (B2): sits between the node
// entry loops and the actr runner. The gate defaults on, but a keyless actr
// never creates the scheduler and remains on the serial path.
#[cfg(not(target_arch = "wasm32"))]
pub mod dispatch;

// ServiceSpec derivation from a verified package (native-only; pulls
// actr-service-compat/proto-fingerprint).
#[cfg(not(target_arch = "wasm32"))]
mod package_runtime;
#[cfg(not(target_arch = "wasm32"))]
pub mod verifier;
#[cfg(not(target_arch = "wasm32"))]
pub use package_runtime::{
    read_v2_lock as verified_package_lock, read_v2_lock_with as verified_package_lock_with,
    validate_realm_front_dependency,
};
#[cfg(not(target_arch = "wasm32"))]
mod service_spec;

// WASM actr execution engine (optional, native-only)
#[cfg(all(not(target_arch = "wasm32"), feature = "wasm-engine"))]
pub mod wasm;

// Dynclib actr execution engine (optional, native-only)
#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
pub mod dynclib;

// Observability is public so bindings can bootstrap tracing. Monitoring
// and resource management are reserved scaffolding; they stay crate-private.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod monitoring;
#[cfg(not(target_arch = "wasm32"))]
pub mod observability;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod resource;

// ═══════════════════════════════════════════════════════════════════════════════
// Re-exports: Cross-platform
// ═══════════════════════════════════════════════════════════════════════════════

pub use actr_pack::{
    RuntimePackageManifest, ValidatedActrIdentity, VerifiedPackage, VerifiedRuntimePackage,
};
pub use config::{HyperConfig, WasiDataDir};
pub use error::HyperError;
pub(crate) use error::HyperResult;

// Core protocol types
pub use actr_protocol::{Acl, ActrId, ActrType, ServiceSpec};

// Re-export MediaSample and MediaType from framework (dependency inversion)
pub use actr_framework::{MediaSample, MediaType};

// Runtime error types (distinct from HyperError — these are actr-facing errors)
pub use runtime_error::{ActrError, ActrResult, Classify, ErrorKind};

// Platform traits re-exports
pub use actr_platform_traits::{
    CryptoProvider, KvStore, PlatformError, PlatformProvider, StorageNamespace,
};

// ═══════════════════════════════════════════════════════════════════════════════
// Re-exports: Native-only
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(not(target_arch = "wasm32"))]
pub use issuer_client::{
    ActrKeySigner, FileActrKeySigner, IssuerClient, RealmClientKey, RealmKeySigner,
};
#[cfg(not(target_arch = "wasm32"))]
pub mod realm_membership;
// Conflict-key dispatch scheduling (B2).
#[cfg(not(target_arch = "wasm32"))]
pub use config::{DispatchConcurrency, WasmFuelPolicy};
#[cfg(not(target_arch = "wasm32"))]
pub use dispatch::{
    ConflictKeyError, ConflictKeySpec, ConflictKeySpecBuilder, KeySource, PayloadFieldKind,
};
#[cfg(not(target_arch = "wasm32"))]
pub use storage::{ActrStore, SecureStorageRoot};
#[cfg(not(target_arch = "wasm32"))]
pub use verify::{ChainTrust, PublisherCertCache, RegistryTrust, StaticTrust, TrustProvider};

#[cfg(all(
    feature = "oci-engine",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod oci;

// Observability
#[cfg(not(target_arch = "wasm32"))]
pub use observability::{ObservabilityGuard, init_observability};

#[cfg(not(target_arch = "wasm32"))]
pub use actr_ref::ActrRef;
// Runtime core structures
#[cfg(not(target_arch = "wasm32"))]
pub use lifecycle::{CredentialState, NetworkEventHandle};

// Layer 1: Transport layer
#[cfg(all(not(target_arch = "wasm32"), feature = "test-utils"))]
pub use transport::{
    ConnType, DataLane, DefaultWireBuilder, DefaultWireBuilderConfig, HostTransport, PeerTransport,
    WireBuilder, WireHandle,
};
#[cfg(not(target_arch = "wasm32"))]
pub use transport::{Dest, ExponentialBackoff, NetworkError, NetworkResult};

// Layer 0: Wire layer
#[cfg(all(not(target_arch = "wasm32"), feature = "test-utils"))]
pub use wire::WebSocketSignalingClient;
#[cfg(not(target_arch = "wasm32"))]
pub use wire::{
    AuthConfig, AuthType, DisconnectReason, InboundQueueConfig, ReconnectConfig, SignalingClient,
    SignalingConfig, SignalingEvent, SignalingStats, WebRtcConfig,
};

/// Process-wide relay runtime instance identifier, generated on first use.
///
/// Every relay connection in this process shares it. Actrium Service hosts
/// pass it as `ServiceConfig::runtime_instance_id` so the session registry can
/// match the channel's local runtime view.
#[cfg(not(target_arch = "wasm32"))]
pub fn process_runtime_instance_id() -> &'static str {
    wire::relay::runtime_instance_id()
}

// Mailbox (from actr-runtime-mailbox crate)
#[cfg(not(target_arch = "wasm32"))]
pub use actr_runtime_mailbox::{
    Mailbox, MailboxStats, MessagePriority, MessageRecord, MessageStatus,
};

// Bootstrap context builder (lifecycle hooks + ActrRef app-side context) is
// crate-internal; consumers go through the Node / ActrRef lifecycle.

// Runtime workload abstraction
#[cfg(not(target_arch = "wasm32"))]
pub use workload::{HostAbiFn, HostOperation, HostOperationResult, InvocationContext};

// ═══════════════════════════════════════════════════════════════════════════════
// Prelude
// ═══════════════════════════════════════════════════════════════════════════════

pub mod prelude {
    //! Convenience prelude module
    //!
    //! Re-exports commonly used types and traits for quick imports:
    //!
    //! ```rust
    //! use actr_hyper::prelude::*;
    //! ```

    // ── Platform types (cross-platform) ─────────────────────────────────────
    pub use crate::verify::{ChainTrust, RegistryTrust, StaticTrust, TrustProvider};
    #[cfg(not(target_arch = "wasm32"))]
    pub use crate::{Attached, Hyper, Init, Node, Registered, storage::ActrStore};
    pub use crate::{HyperConfig, HyperError};
    pub use actr_pack::{ActrPackageManifest, VerifiedRuntimePackage};

    // ── Core structures (native-only) ───────────────────────────────────────
    #[cfg(not(target_arch = "wasm32"))]
    pub use crate::actr_ref::ActrRef;

    // Re-export MediaSample and MediaType from framework (dependency inversion)
    pub use actr_framework::{MediaSample, MediaType};

    // ── Layer 0: Wire / WebRTC (native-only) ────────────────────────────────
    #[cfg(feature = "test-utils")]
    pub use crate::wire::webrtc::WebSocketSignalingClient;
    #[cfg(not(target_arch = "wasm32"))]
    pub use crate::wire::webrtc::{
        AuthConfig, AuthType, DisconnectReason, InboundQueueConfig, ReconnectConfig,
        SignalingClient, SignalingConfig, SignalingEvent, SignalingStats, WebRtcConfig,
    };

    // ── Mailbox (native-only) ───────────────────────────────────────────────
    #[cfg(not(target_arch = "wasm32"))]
    pub use actr_runtime_mailbox::{
        Mailbox, MailboxStats, MessagePriority, MessageRecord, MessageStatus,
    };

    // ── Layer 1: Transport (native-only) ────────────────────────────────────
    #[cfg(feature = "test-utils")]
    pub use crate::transport::{
        ConnType, DataLane, DefaultWireBuilder, DefaultWireBuilderConfig, HostTransport,
        PeerTransport, WireBuilder, WireHandle,
    };
    #[cfg(not(target_arch = "wasm32"))]
    pub use crate::transport::{Dest, NetworkError, NetworkResult};

    // ── Error types ─────────────────────────────────────────────────────────
    pub use crate::runtime_error::{ActrError, ActrResult};

    // ── Base types ──────────────────────────────────────────────────────────
    pub use actr_protocol::ActrId;

    // ── Framework traits (for implementing Workload) ────────────────────────
    pub use actr_framework::{Context, Workload};

    // ── Async trait support ─────────────────────────────────────────────────
    pub use async_trait::async_trait;

    // ── Common utilities ────────────────────────────────────────────────────
    pub use anyhow::{Context as AnyhowContext, Result as AnyhowResult};
    pub use chrono::{DateTime, Utc};
    pub use uuid::Uuid;

    // ── Tokio runtime primitives ────────────────────────────────────────────
    pub use tokio::sync::{Mutex, RwLock, broadcast, mpsc, oneshot};
    #[cfg(not(target_arch = "wasm32"))]
    pub use tokio::time::{Duration, Instant, sleep, timeout};

    // ── Logging ─────────────────────────────────────────────────────────────
    pub use tracing::{debug, error, info, trace, warn};
}

// ═══════════════════════════════════════════════════════════════════════════════
// Hyper runtime instance (platform singleton) — native-only
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
use std::io::Write;
#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
use std::path::Path;
#[cfg(not(target_arch = "wasm32"))]
use std::path::PathBuf;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::Arc;

#[cfg(not(target_arch = "wasm32"))]
use prost::Message;
#[cfg(not(target_arch = "wasm32"))]
use tracing::{debug, error, info, warn};
#[cfg(not(target_arch = "wasm32"))]
use uuid::Uuid;

#[cfg(not(target_arch = "wasm32"))]
use actr_platform_traits::KvOp;
#[cfg(not(target_arch = "wasm32"))]
use actr_protocol::{RegisterAuthMode, RegisterRequest, register_response};

#[cfg(not(target_arch = "wasm32"))]
/// Compile-time state marker: a [`Node`] has been born from a [`Hyper`]
/// plus a [`actr_config::RuntimeConfig`], but no attachment path has been
/// chosen yet. Transition to [`Attached`] via [`Node::attach`] or
/// [`Node::link`].
pub struct Init;
#[cfg(not(target_arch = "wasm32"))]
/// Compile-time state marker: a package has been verified and attached; Issuer credential still pending.
pub struct Attached;
#[cfg(not(target_arch = "wasm32"))]
/// Compile-time state marker: Issuer credential has been obtained and injected; ready to start.
pub struct Registered;

#[cfg(not(target_arch = "wasm32"))]
mod node_state_sealed {
    pub trait Sealed {}
    impl Sealed for super::Init {}
    impl Sealed for super::Attached {}
    impl Sealed for super::Registered {}
}

#[cfg(not(target_arch = "wasm32"))]
/// Sealed trait describing valid [`Node`] lifecycle states.
pub trait NodeState: node_state_sealed::Sealed {}
#[cfg(not(target_arch = "wasm32"))]
impl NodeState for Init {}
#[cfg(not(target_arch = "wasm32"))]
impl NodeState for Attached {}
#[cfg(not(target_arch = "wasm32"))]
impl NodeState for Registered {}

#[cfg(not(target_arch = "wasm32"))]
/// Hyper — pre-workload framework infrastructure.
///
/// `Hyper` is the operating system that runs an Actr: it owns configuration,
/// instance identity, trust material, and the package verifier. It is
/// deliberately generic-free and has no knowledge of a specific workload.
///
/// User code constructs Hyper only in the escape-hatch path
/// ([`Node::from_hyper`]); prefer [`Node::from_config_file`] for the common
/// case where config lives in `actr.toml`. The full typestate chain is:
///
/// ```text
/// Node::from_config_file(path)    -> Node<Init>              (framework only)
/// Node::from_hyper(hyper, config) -> Node<Init>              (escape hatch)
///     .attach(package)            -> Node<Attached>          (attach: wasm / dyn lib)
///     .link(workload)             -> Node<Attached>          (link: static lib)
///     .register(issuer_endpoint)     -> Node<Registered>        (credential obtained)
///     .start()                    -> ActrRef                 (running node)
/// ```
///
/// Once you call `attach`, you no longer have a `Hyper`: you have a `Node`,
/// which is "Hyper wired to a workload". `register` and `start` live on
/// `Node`, not on `Hyper`.
pub struct Hyper {
    inner: Arc<HyperInner>,
}

#[cfg(not(target_arch = "wasm32"))]
struct HyperInner {
    config: HyperConfig,
    /// Private runtime gate for on-demand membership recovery. Keeping it out
    /// of public `HyperConfig` preserves existing external struct literals.
    membership_controller_enabled: bool,
    oci_runtime: Option<actr_config::OciRuntimeConfig>,
    /// Locally unique ID generated and persisted on first startup
    instance_id: String,
    /// Optional platform provider for cross-platform abstraction
    platform: Option<Arc<dyn PlatformProvider>>,
    /// Secured per-actr storage root. `Some` only for the direct-filesystem
    /// branch; `None` when a platform provider owns the real root.
    secure_storage_root: Option<storage::SecureStorageRoot>,
}

#[cfg(not(target_arch = "wasm32"))]
/// Carries state-dependent data for an attached [`Node`].
struct Attachment {
    node: crate::lifecycle::node::Inner,
    /// Verified package retained for Issuer bootstrap: the manifest plus the raw
    /// manifest bytes and signature that Issuer may need to re-verify upstream.
    ///
    /// `None` for linked attachments, which have no verified package
    /// metadata attached. In that case `Node::register*` falls back to the
    /// runtime config's actr metadata instead of package-derived
    /// registration inputs.
    verified: Option<VerifiedRuntimePackage>,
    v2_service_spec: Option<ServiceSpec>,
    precheck: Option<verifier::Snapshot>,
}

#[cfg(not(target_arch = "wasm32"))]
/// Node — Hyper wired to a runtime configuration (and optionally a workload).
///
/// A `Node<Init>` is produced by [`Node::from_config_file`] or
/// [`Node::from_hyper`]; it carries `Hyper` + [`actr_config::RuntimeConfig`]
/// but has not yet been attached. Call one of the attach methods to progress
/// into `Node<Attached>`, then `register().start()` into a running
/// [`ActrRef`]:
///
/// ```text
/// Node::from_config_file(path) -> Node<Init>
///     .attach(package)         -> Node<Attached>   (attach: wasm / dyn lib)
///     .link(workload)          -> Node<Attached>   (link: static lib)
///
/// Node<Attached>.register(issuer) -> Node<Registered>
/// Node<Registered>.start()     -> ActrRef
/// ```
///
/// The default type parameter `Attached` means writing `Node` unqualified
/// refers to the attached state; `start()` only exists on `Node<Registered>`.
pub struct Node<S: NodeState = Attached> {
    hyper: Arc<HyperInner>,
    /// Present on `Node<Attached>` and `Node<Registered>`; `None` on
    /// `Node<Init>`, which holds `pending_runtime_config` instead.
    attachment: Option<Attachment>,
    /// Pending runtime configuration for `Node<Init>`; consumed by attach
    /// methods. `None` on `Attached` / `Registered`.
    pending_runtime_config: Option<actr_config::RuntimeConfig>,
    /// Explicit dynamic manifest for a linked workload. Package attachment
    /// never consults this field.
    pending_linked_manifest: Option<actr_config::ManifestConfig>,
    /// Conflict-key projection spec declared on `Node<Init>` via
    /// [`Node::with_conflict_keys`], consumed by attach / link into the dispatch
    /// scheduler. `None` = no declarations = fully serial dispatch.
    pending_conflict_keys: Option<crate::dispatch::ConflictKeySpec>,
    /// Test-only directed fault registries declared on `Node<Init>` via
    /// [`Node::with_test_faults`], consumed by attach / link into the node
    /// inner so `start()` wraps the v0.20 RTC runtime and signaling transport.
    #[cfg(feature = "test-utils")]
    pending_test_faults: Option<crate::wire::webrtc::test_runtime::TestFaultRegistries>,
    _state: std::marker::PhantomData<S>,
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Default)]
pub(crate) struct LinkedDependencyMetadata {
    aliases: std::collections::HashMap<String, actr_protocol::ActrType>,
    fingerprints: std::collections::HashMap<actr_protocol::ActrType, String>,
}

#[cfg(not(target_arch = "wasm32"))]
fn resolve_linked_dependency_metadata(
    manifest: &actr_config::ManifestConfig,
) -> HyperResult<LinkedDependencyMetadata> {
    let mut aliases = std::collections::HashMap::with_capacity(manifest.dependencies.len());
    let mut actr_types = std::collections::HashSet::with_capacity(manifest.dependencies.len());
    let mut fingerprints = std::collections::HashMap::with_capacity(manifest.dependencies.len());
    for dependency in &manifest.dependencies {
        let alias = dependency.alias.trim();
        if alias.is_empty() || alias != dependency.alias {
            return Err(HyperError::Config(format!(
                "linked manifest dependency alias `{}` must be non-empty and contain no surrounding whitespace",
                dependency.alias
            )));
        }
        if aliases.contains_key(alias) {
            return Err(HyperError::Config(format!(
                "linked manifest dependency alias `{alias}` is declared more than once"
            )));
        }
        let actr_type = dependency.actr_type.clone().ok_or_else(|| {
            HyperError::Config(format!(
                "linked manifest dependency `{alias}` must declare a complete actr_type for runtime alias resolution"
            ))
        })?;
        let canonical_type = actr_type.to_string_repr();
        if !actr_types.insert(canonical_type.clone()) {
            return Err(HyperError::Config(format!(
                "linked manifest ActrType `{canonical_type}` is assigned to more than one dependency alias"
            )));
        }
        if let Some(service) = &dependency.service {
            fingerprints.insert(actr_type.clone(), service.fingerprint.clone());
        }
        aliases.insert(alias.to_string(), actr_type);
    }
    Ok(LinkedDependencyMetadata {
        aliases,
        fingerprints,
    })
}

#[cfg(not(target_arch = "wasm32"))]
/// Execution backend selected from a verified `.actr` package target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryKind {
    /// Execute the package binary with the WASM runtime.
    Wasm,
    /// Execute a verified OCI workload.
    Oci,
    /// Execute the package binary as a C-ABI dynamic library (`cdylib`).
    DynClib,
}

#[cfg(not(target_arch = "wasm32"))]
/// An OCI package verified with a specific Hyper trust policy.
pub struct VerifiedOciPackage {
    hyper: Arc<HyperInner>,
    package: actr_pack::oci::VerifiedOciPackage,
}

#[cfg(not(target_arch = "wasm32"))]
impl VerifiedOciPackage {
    pub fn archive_digest(&self) -> [u8; 32] {
        self.package.archive_digest()
    }

    pub fn manifest(&self) -> &RuntimePackageManifest {
        &self.package.verification().manifest
    }
}

#[cfg(not(target_arch = "wasm32"))]
/// Public `.actr` package input object consumed by Hyper.
#[derive(Debug, Clone)]
pub struct WorkloadPackage {
    bytes: bytes::Bytes,
}

#[cfg(not(target_arch = "wasm32"))]
impl WorkloadPackage {
    /// Wrap already-loaded package bytes.
    pub fn new(bytes: impl Into<bytes::Bytes>) -> Self {
        Self {
            bytes: bytes.into(),
        }
    }

    /// Load a `.actr` package from the filesystem in one call.
    pub fn from_path(path: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        Ok(Self::new(bytes::Bytes::from_owner(
            actr_pack::archive::Snapshot::open(path)?,
        )))
    }

    /// Raw `.actr` bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Parse and return the package manifest (unverified).
    ///
    /// This reads the manifest TOML embedded in the `.actr` ZIP without checking
    /// the signature. Use [`Hyper::verify_package`] to obtain a verified manifest.
    /// Re-parses on every call — cache externally if you need it hot.
    pub fn manifest(&self) -> HyperResult<RuntimePackageManifest> {
        actr_pack::read_runtime_manifest(&self.bytes)
            .map_err(|e| HyperError::InvalidManifest(e.to_string()))
    }
}

#[cfg(not(target_arch = "wasm32"))]
/// Result of verifying a package and preparing a runtime workload from it.
pub(crate) struct LoadedWorkload {
    /// Verified package retained for downstream bootstrap and storage
    /// operations — carries the parsed manifest plus the raw manifest bytes
    /// and signature needed for transparent forwarding to Issuer.
    pub verified: VerifiedRuntimePackage,
    pub packaged_lock: Option<actr_config::lock::LockFile>,
    pub v2_service_spec: Option<ServiceSpec>,
    /// Backend selected from the signed workload profile or legacy target.
    pub binary_kind: BinaryKind,
    /// Whether the loaded WASM component runs with scoped egress active.
    pub scoped_egress: bool,
    /// Ready-to-attach runtime workload.
    pub workload: crate::workload::Workload,
}

#[cfg(not(target_arch = "wasm32"))]
impl std::fmt::Debug for LoadedWorkload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedWorkload")
            .field("manifest", &self.verified.manifest)
            .field("backend", &self.binary_kind)
            .finish_non_exhaustive()
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Hyper {
    /// Construct a Hyper with native defaults (uses `tokio::fs` / `ActrStore`).
    ///
    /// - Parse configuration
    /// - Load or generate instance_id (persisted to data_dir)
    /// - Initialize package verifier
    pub async fn new(config: HyperConfig) -> HyperResult<Self> {
        Self::init_inner(config, None).await
    }

    /// Construct a Hyper with an injected platform provider (cross-platform / embedded).
    ///
    /// When a `PlatformProvider` is injected:
    /// - instance UID comes from `platform.instance_uid()` (and its backing store)
    /// - `bootstrap_credential` uses `platform.secret_store()` instead of `ActrStore::open()`
    /// - `TrustProvider` verifies `.actr` package signatures using whatever
    ///   mechanism the injected provider implements
    pub async fn with_platform(
        config: HyperConfig,
        platform: Arc<dyn PlatformProvider>,
    ) -> HyperResult<Self> {
        Self::init_inner(config, Some(platform)).await
    }

    async fn init_inner(
        config: HyperConfig,
        platform: Option<Arc<dyn PlatformProvider>>,
    ) -> HyperResult<Self> {
        info!(
            data_dir = %config.data_dir.display(),
            "Hyper initializing"
        );

        // Resolve an instance UID + ensure data_dir exists. When a platform
        // provider is injected, delegate to it; otherwise fall back to direct
        // tokio::fs calls so this crate stays free of an actr-platform-native
        // dependency (which would be circular).
        let instance_id = if let Some(ref p) = platform {
            p.instance_uid()
                .await
                .map_err(|e| HyperError::Storage(format!("failed to load instance_uid: {e}")))?
        } else {
            tokio::fs::create_dir_all(&config.data_dir)
                .await
                .map_err(|e| {
                    HyperError::Config(format!(
                        "failed to create data_dir `{}`: {e}",
                        config.data_dir.display()
                    ))
                })?;
            load_or_create_instance_uid_local(&config.data_dir).await?
        };
        debug!(instance_id, "Hyper instance_uid ready");

        // Build the secured per-actr storage root only for the direct-filesystem
        // branch; an injected platform provider owns and protects its own root.
        let secure_storage_root = if platform.is_none() {
            Some(storage::SecureStorageRoot::new(&config.storage_root).await?)
        } else {
            None
        };

        Ok(Self {
            inner: Arc::new(HyperInner {
                config,
                membership_controller_enabled: false,
                oci_runtime: None,
                instance_id,
                platform,
                secure_storage_root,
            }),
        })
    }

    /// Enable or disable on-demand membership recovery.
    ///
    /// This builder lives on `Hyper` instead of adding a required field to the
    /// public [`HyperConfig`] struct.
    pub fn with_membership_controller_enabled(mut self, enabled: bool) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("Hyper is uniquely owned before Node construction")
            .membership_controller_enabled = enabled;
        self
    }

    /// Verify a [`WorkloadPackage`] and return the verified package bundle
    /// (parsed manifest + raw manifest bytes + signature).
    ///
    /// Delegates entirely to the configured [`crate::verify::TrustProvider`];
    /// the provider decides how to authenticate the package (static key,
    /// registry lookup, keyless transparency log, etc).
    pub async fn verify_package(
        &self,
        package: &WorkloadPackage,
    ) -> HyperResult<VerifiedRuntimePackage> {
        verify_package_for_hyper(&self.inner, package.bytes()).await
    }

    /// Configure the OCI execution environment for Nodes built from this Hyper.
    pub fn with_oci_runtime(mut self, config: actr_config::OciRuntimeConfig) -> HyperResult<Self> {
        Arc::get_mut(&mut self.inner)
            .ok_or_else(|| HyperError::Config("configure OCI before sharing Hyper".into()))?
            .oci_runtime = Some(config);
        Ok(self)
    }

    /// Verify a complete OCI package using a private file snapshot.
    pub async fn verify_oci_package(
        &self,
        path: impl AsRef<std::path::Path>,
        limits: actr_pack::oci::OciLimits,
    ) -> HyperResult<VerifiedOciPackage> {
        let path = path.as_ref().to_path_buf();
        let archive = tokio::task::spawn_blocking(move || {
            actr_pack::oci::OciArchive::snapshot(std::fs::File::open(path)?, limits)
        })
        .await
        .map_err(|error| HyperError::Runtime(format!("OCI package snapshot task failed: {error}")))?
        .map_err(verify::pack_err_to_hyper)?;
        let key = self
            .inner
            .config
            .trust_provider
            .verify_oci_metadata(archive.metadata())
            .await?;
        let staging = self.inner.config.data_dir.clone();
        let package = tokio::task::spawn_blocking(move || archive.verify(&key, Some(&staging)))
            .await
            .map_err(|error| {
                HyperError::Runtime(format!("OCI package validation task failed: {error}"))
            })?
            .map_err(verify::pack_err_to_hyper)?;
        Ok(VerifiedOciPackage {
            hyper: Arc::clone(&self.inner),
            package,
        })
    }

    /// Verify a package, select its execution backend, and prepare the workload.
    ///
    /// Internal helper used by attachment flow and test-support shims.
    #[cfg(feature = "test-utils")]
    pub(crate) async fn load_workload_package(
        &self,
        package: &WorkloadPackage,
    ) -> HyperResult<LoadedWorkload> {
        load_workload_package_inner(
            &self.inner,
            package,
            self.inner
                .config
                .wasi_data_dir
                .resolve(None, actr_config::WasiDataAccess::default()),
            Default::default(),
        )
        .await
    }
}

// ── Node entry methods (unparameterized) ─────────────────────────────────────

#[cfg(not(target_arch = "wasm32"))]
impl Node {
    /// Load `actr.toml` from disk, build the underlying [`Hyper`] from the
    /// `[hyper]` section (or an explicit `[[trust]]` / `[hyper.trust]`
    /// anchor set), and return a [`Node<Init>`] ready to attach a workload.
    ///
    /// The caller is expected to drive the typestate chain themselves:
    ///
    /// ```ignore
    /// let actr_ref = Node::from_config_file("actr.toml").await?
    ///     .attach(&package).await?
    ///     .register(&issuer_endpoint).await?
    ///     .start().await?;
    /// ```
    ///
    /// For a one-shot sugar covering the entire chain see
    /// [`Node::run_from_config`].
    pub async fn from_config_file(path: impl AsRef<std::path::Path>) -> HyperResult<Node<Init>> {
        config::node_from_config_file(path.as_ref()).await
    }

    /// Like [`Node::from_config_file`] but lets the caller pin the
    /// node's identity by supplying the [`actr_config::PackageInfo`]
    /// derived from a sibling `manifest.toml`.
    ///
    /// This is the path the language bindings use: they already parsed
    /// `manifest.toml` to find the runtime config dir and want their
    /// `[package]` honoured rather than collapsed to the
    /// `local/Client@0.0.0` placeholder that `from_config_file` synthesises.
    pub async fn from_config_with_package(
        path: impl AsRef<std::path::Path>,
        package_info: actr_config::PackageInfo,
    ) -> HyperResult<Node<Init>> {
        config::node_from_config_file_with_package(path.as_ref(), Some(package_info)).await
    }

    /// Load runtime configuration together with the exact dynamic manifest
    /// that supplies identity and dependency metadata for a linked workload.
    pub async fn from_config_with_manifest(
        path: impl AsRef<std::path::Path>,
        manifest: actr_config::ManifestConfig,
    ) -> HyperResult<Node<Init>> {
        let mut node = config::node_from_config_file_with_package(
            path.as_ref(),
            Some(manifest.package.clone()),
        )
        .await?;
        node.pending_linked_manifest = Some(manifest);
        Ok(node)
    }

    /// Escape-hatch constructor: wrap an already-built [`Hyper`] plus a
    /// pre-loaded [`actr_config::RuntimeConfig`] into a [`Node<Init>`].
    ///
    /// Use this when you need direct control over `HyperConfig`
    /// construction (custom trust chain, injected platform provider, etc.)
    /// and cannot drive the whole flow through
    /// [`Node::from_config_file`].
    pub fn from_hyper(hyper: Hyper, mut runtime_config: actr_config::RuntimeConfig) -> Node<Init> {
        // HyperConfig has already resolved defaults and relative paths. Make its
        // result authoritative everywhere so initial REGISTER, REISSUE and Relay
        // cannot silently select different Actr keys.
        runtime_config.storage_root = Some(hyper.inner.config.storage_root.clone());
        Node {
            hyper: hyper.inner,
            attachment: None,
            pending_runtime_config: Some(runtime_config),
            pending_linked_manifest: None,
            pending_conflict_keys: None,
            #[cfg(feature = "test-utils")]
            pending_test_faults: None,
            _state: std::marker::PhantomData,
        }
    }

    /// One-shot sugar: `from_config_file(path).attach(package).register().start()`.
    ///
    /// Loads the runtime configuration from `path`, attaches the given
    /// workload package, registers with Issuer at the `[issuer_endpoint]` URL
    /// from the config, and starts the node, returning a live
    /// [`ActrRef`]. Use the typestate chain directly when you need to
    /// interleave `create_network_event_handle` or swap in a custom
    /// `service_spec` via `register_with`.
    pub async fn run_from_config(
        path: impl AsRef<std::path::Path>,
        package: &WorkloadPackage,
    ) -> HyperResult<ActrRef> {
        let init = Self::from_config_file(path).await?;
        let issuer_endpoint = init
            .pending_runtime_config
            .as_ref()
            .map(|c| c.issuer_endpoint.clone())
            .expect("Node<Init> without pending runtime config");
        let attached = init.attach(package).await?;
        let registered = attached.register(&issuer_endpoint).await?;
        registered
            .start()
            .await
            .map_err(|e| HyperError::Runtime(format!("failed to start node: {e}")))
    }

    /// Verify and run a signed OCI archive from the host's runtime configuration.
    pub async fn run_oci_from_config(
        config: impl AsRef<std::path::Path>,
        archive: impl AsRef<std::path::Path>,
    ) -> HyperResult<ActrRef> {
        let node = Self::from_config_file(config).await?;
        let issuer_endpoint = node.runtime_config().issuer_endpoint.clone();
        node.attach_oci(archive)
            .await?
            .register(&issuer_endpoint)
            .await?
            .start()
            .await
            .map_err(|error| HyperError::Runtime(format!("failed to start OCI Node: {error}")))
    }
}

// ── Node<Init> accessors + state transition: Init → Attached ─────────────────

#[cfg(not(target_arch = "wasm32"))]
impl Node<Init> {
    /// Register a signed Keel Front rendered by the embedding host. The
    /// network node carries the Front's package identity and serves no RPCs.
    pub async fn attach_front(
        self,
        front: &WorkloadPackage,
        service_type: &actr_protocol::ActrType,
    ) -> HyperResult<Node<Attached>> {
        self.attach_front_with_events(front, service_type, None)
            .await
    }

    /// Register a Front with a host-side business-event route. Services publish
    /// an event as a reliable Tell whose route is the declared event name and
    /// whose payload is the unmodified business payload.
    #[tracing::instrument(name = "hyper.attach_front", skip_all)]
    pub async fn attach_front_with_events(
        self,
        front: &WorkloadPackage,
        service_type: &actr_protocol::ActrType,
        events: Option<FrontEventRouter>,
    ) -> HyperResult<Node<Attached>> {
        let front_identity = verify_package_for_hyper(&self.hyper, front.bytes()).await?;
        let RuntimePackageManifest::V2(front_manifest) = &front_identity.manifest;
        validate_realm_front_dependency(
            front.bytes(),
            front_manifest,
            service_type,
            self.hyper.config.resolved_wasm_limits().max_component_bytes,
        )?;
        let mut attached = self
            .with_actr_type(front_identity.manifest.actr_type())
            .link(FrontWorkload { events })
            .await?;
        let attachment = attached.attachment.as_mut().expect("attached Front");
        if attachment.node.config.verifier.is_some() {
            let components = verifier::keel_components(front_manifest, front.bytes());
            let verified_components = components.is_some();
            let mut snapshot = verifier::Snapshot::package(
                front_manifest,
                actr_protocol::verifier::hash_bytes(front.bytes()),
                components,
                false,
            );
            if !verified_components {
                snapshot.capabilities.catalog_digest = None;
            }
            attachment.precheck = Some(snapshot);
        }
        attachment.verified = Some(front_identity);
        Ok(attached)
    }

    /// Attach an already parsed dynamic manifest before linking. The manifest
    /// becomes authoritative for both actr identity and dependencies.
    pub fn with_linked_manifest(mut self, manifest: actr_config::ManifestConfig) -> Self {
        if let Some(runtime) = self.pending_runtime_config.as_mut() {
            runtime.package = manifest.package.clone();
        }
        self.pending_linked_manifest = Some(manifest);
        self
    }

    /// Read-only view of the runtime configuration pending attachment.
    /// Useful for callers that need to configure observability /
    /// tracing subscribers from the config before driving `attach`.
    pub fn runtime_config(&self) -> &actr_config::RuntimeConfig {
        self.pending_runtime_config
            .as_ref()
            .expect("Node<Init> without pending runtime config")
    }

    /// Override the runtime actr type before attaching or linking a workload.
    ///
    /// `Node::from_config_file` can synthesize a placeholder actr type when
    /// the runtime config has no package manifest. Linked/static hosts use this
    /// method to provide the concrete actr identity used for Issuer registration.
    pub fn with_actr_type(mut self, actr_type: actr_protocol::ActrType) -> Self {
        if let Some(manifest) = self.pending_linked_manifest.as_ref()
            && manifest.package.actr_type != actr_type
        {
            tracing::warn!(
                requested = %actr_type.to_string_repr(),
                manifest = %manifest.package.actr_type.to_string_repr(),
                "ignoring actr type override because the explicit linked manifest owns runtime identity"
            );
            return self;
        }
        let runtime_config = self
            .pending_runtime_config
            .as_mut()
            .expect("Node<Init> without pending runtime config");
        runtime_config.package.name = actr_type.name.clone();
        runtime_config.package.actr_type = actr_type;
        self
    }

    /// Declare per-method conflict keys for dispatch scheduling (B2).
    ///
    /// This is data, evaluated host-side once per message by projecting a few
    /// bytes of the request — no per-message guest crossing. It only takes
    /// effect when dispatch concurrency is enabled
    /// ([`crate::config::HyperConfig::with_dispatch_concurrency`]); with the gate
    /// off, or for methods left undeclared, dispatch stays fully serial.
    ///
    /// Declaring a key asserts that distinct-key invocations of that method may
    /// run concurrently — see [`crate::dispatch::ConflictKeySpec`] for the
    /// consumer-side concurrency contract. Execution concurrency is available
    /// only to native `Linked` workloads and 0.4.0 async-world WASM guests.
    /// The retired 0.1.0 sync-world is rejected at load. `DynClib` is the only
    /// supported packaged backend that stays serial regardless of the gate or
    /// budget: its key affects scheduler routing but provides no
    /// dispatch-throughput benefit.
    pub fn with_conflict_keys(mut self, spec: crate::dispatch::ConflictKeySpec) -> Self {
        self.pending_conflict_keys = Some(spec);
        self
    }

    /// Install test-only directed fault registries (`test-utils` builds only).
    ///
    /// When set, `Node::start` wraps the v0.20 `PeerConnectionFactory` runtime
    /// with the RTC registry (generation-scoped UDP packet rules) and the
    /// signaling transport with the signaling registry (per-class message
    /// rules). The host keeps its own clone of [`TestFaultRegistries`] for
    /// rule installation and hit observation — both registries share state
    /// across clones. Production builds without the `test-utils` feature do
    /// not expose this method and never wrap anything.
    #[cfg(feature = "test-utils")]
    pub fn with_test_faults(
        mut self,
        faults: crate::wire::webrtc::test_runtime::TestFaultRegistries,
    ) -> Self {
        self.pending_test_faults = Some(faults);
        self
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Node<Init> {
    /// Bind a verified [`WorkloadPackage`] to this node.
    ///
    /// Equivalent to the former `Hyper::attach` — verifies the package
    /// signature through the configured `TrustProvider`, loads its guest
    /// binary (WASM or dynclib), and advances the node to
    /// `Node<Attached>`.
    /// Attach a packaged workload (`wasm` / `dyn lib`) to this node.
    #[tracing::instrument(name = "hyper.attach", skip_all)]
    pub async fn attach(self, package: &WorkloadPackage) -> HyperResult<Node<Attached>> {
        let started = tokio::time::Instant::now();
        let runtime_config = self
            .pending_runtime_config
            .as_ref()
            .expect("Node<Init> without pending runtime config");
        let wasi_data_dir = self.hyper.config.wasi_data_dir.resolve(
            runtime_config.wasi_data_dir.as_deref(),
            runtime_config.wasi_data_access,
        );
        let loaded = match load_workload_package_inner(
            &self.hyper,
            package,
            wasi_data_dir,
            runtime_config.workload_config.clone(),
        )
        .await
        {
            Ok(loaded) => loaded,
            Err(err) => {
                crate::observability::record_attach_duration(
                    started.elapsed().as_secs_f64() * 1000.0,
                    "error",
                );
                return Err(err);
            }
        };
        let result = self
            .finish_package_attach(loaded, || {
                actr_protocol::verifier::hash_bytes(package.bytes())
            })
            .await;
        crate::observability::record_attach_duration(
            started.elapsed().as_secs_f64() * 1000.0,
            if result.is_ok() { "ok" } else { "error" },
        );
        result
    }

    /// Verify a local OCI package and attach it to this Node.
    #[tracing::instrument(name = "hyper.attach_oci", skip_all)]
    pub async fn attach_oci(
        self,
        path: impl AsRef<std::path::Path>,
    ) -> HyperResult<Node<Attached>> {
        let config = self.oci_settings()?;
        let hyper = Hyper {
            inner: Arc::clone(&self.hyper),
        };
        let verified = hyper
            .verify_oci_package(
                path,
                actr_pack::oci::OciLimits {
                    archive_bytes: config.max_package_bytes,
                    unpacked_layer_bytes: config.max_unpack_bytes,
                },
            )
            .await?;
        self.attach_verified_oci(verified).await
    }

    /// Attach an OCI package already verified with this Hyper instance.
    pub async fn attach_verified_oci(
        self,
        verified: VerifiedOciPackage,
    ) -> HyperResult<Node<Attached>> {
        if !Arc::ptr_eq(&self.hyper, &verified.hyper) {
            return Err(HyperError::Config(
                "OCI package was verified by a different Hyper".into(),
            ));
        }
        let config = self.oci_settings()?;
        #[cfg(all(
            feature = "oci-engine",
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            let values = self
                .pending_runtime_config
                .as_ref()
                .expect("Node<Init> without pending runtime config")
                .workload_config
                .clone();
            let digest = verified.archive_digest();
            let loaded = load_oci_workload(&self.hyper, config, verified.package, values).await?;
            self.finish_package_attach(loaded, || digest).await
        }
        #[cfg(not(all(
            feature = "oci-engine",
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )))]
        {
            let _ = (&verified.package, config);
            unreachable!("OCI settings gate unsupported platforms")
        }
    }

    fn oci_settings(&self) -> HyperResult<actr_config::OciRuntimeConfig> {
        if !cfg!(feature = "oci-engine") {
            return Err(HyperError::Config(
                "OCI requires the oci-engine feature".into(),
            ));
        }
        if !cfg!(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )) {
            return Err(HyperError::UnsupportedPlatform(
                "OCI requires Linux x86_64 or aarch64",
            ));
        }
        self.pending_runtime_config
            .as_ref()
            .and_then(|config| config.oci.clone())
            .or_else(|| self.hyper.oci_runtime.clone())
            .ok_or_else(|| HyperError::Config("OCI requires [hyper.oci] host configuration".into()))
    }

    #[tracing::instrument(
        name = "hyper.finish_attach",
        skip_all,
        fields(actr_type = %loaded.verified.manifest.actr_type().to_program_identity())
    )]
    async fn finish_package_attach(
        self,
        loaded: LoadedWorkload,
        archive_digest: impl FnOnce() -> [u8; 32],
    ) -> HyperResult<Node<Attached>> {
        let mut runtime_config = self
            .pending_runtime_config
            .expect("Node<Init> without pending runtime config");
        let precheck = runtime_config.verifier.as_ref().map(|_| {
            let RuntimePackageManifest::V2(manifest) = &loaded.verified.manifest;
            verifier::Snapshot::package(manifest, archive_digest(), None, loaded.scoped_egress)
        });
        let conflict_keys = self.pending_conflict_keys;
        #[cfg(feature = "test-utils")]
        let test_faults = self.pending_test_faults;
        let hyper_inner = self.hyper;
        let actr_type = loaded.verified.manifest.actr_type();
        runtime_config.package.name.clone_from(&actr_type.name);
        runtime_config.package.actr_type = actr_type;
        let mailbox_backpressure_threshold =
            hyper_inner.config.resolved_mailbox_backpressure_threshold();
        let credential_expiry_warning = hyper_inner.config.credential_expiry_warning;
        let dispatch_concurrency = hyper_inner.config.resolved_dispatch_concurrency();
        let membership_controller_enabled = hyper_inner.membership_controller_enabled;
        let mut node_inner = crate::lifecycle::node::Inner::build(
            runtime_config,
            loaded.workload,
            Some(loaded.verified.manifest.clone()),
            loaded.packaged_lock,
            None,
            mailbox_backpressure_threshold,
            credential_expiry_warning,
            dispatch_concurrency,
            conflict_keys,
            membership_controller_enabled,
        )
        .await
        .map_err(|e| HyperError::Runtime(e.to_string()))?;
        let observer: Arc<dyn crate::lifecycle::hooks::WorkloadHookObserver> =
            Arc::new(crate::workload::PackageHookObserver {
                workload_dispatch: node_inner.workload_dispatch.clone(),
            });
        node_inner.hook_observer = Some(observer);
        #[cfg(feature = "test-utils")]
        {
            node_inner.test_faults = test_faults;
        }
        Ok(Node {
            hyper: hyper_inner,
            attachment: Some(Attachment {
                node: node_inner,
                verified: Some(loaded.verified),
                v2_service_spec: loaded.v2_service_spec,
                precheck,
            }),
            pending_runtime_config: None,
            pending_linked_manifest: None,
            pending_conflict_keys: None,
            #[cfg(feature = "test-utils")]
            pending_test_faults: None,
            _state: std::marker::PhantomData,
        })
    }

    /// Bind an internal workload handle for the `link` path to this node.
    ///
    /// No package is loaded; the host process *is* the workload. The
    /// handle provides both observation hooks and an inbound-dispatch
    /// entry point (see [`workload::LinkedWorkloadHandle::dispatch`]).
    ///
    /// Prefer [`Node::link`] when you already have a generic
    /// [`actr_framework::Workload`] implementation — it wraps the
    /// workload in a [`workload::WorkloadAdapter`] automatically.
    pub(crate) async fn link_handle(
        self,
        handle: Arc<dyn workload::LinkedWorkloadHandle>,
    ) -> HyperResult<Node<Attached>> {
        let dependency_metadata = self
            .pending_linked_manifest
            .as_ref()
            .map(resolve_linked_dependency_metadata)
            .transpose()?
            .unwrap_or_default();
        let runtime_config = self
            .pending_runtime_config
            .expect("Node<Init> without pending runtime config");
        let conflict_keys = self.pending_conflict_keys;
        #[cfg(feature = "test-utils")]
        let test_faults = self.pending_test_faults;
        let hyper_inner = self.hyper;
        let mailbox_backpressure_threshold =
            hyper_inner.config.resolved_mailbox_backpressure_threshold();
        let credential_expiry_warning = hyper_inner.config.credential_expiry_warning;
        let dispatch_concurrency = hyper_inner.config.resolved_dispatch_concurrency();
        let membership_controller_enabled = hyper_inner.membership_controller_enabled;
        let mut node_inner = crate::lifecycle::node::Inner::build(
            runtime_config,
            crate::workload::Workload::Linked(handle.clone()),
            None,
            None,
            Some(dependency_metadata),
            mailbox_backpressure_threshold,
            credential_expiry_warning,
            dispatch_concurrency,
            conflict_keys,
            membership_controller_enabled,
        )
        .await
        .map_err(|e| HyperError::Runtime(e.to_string()))?;
        let observer: Arc<dyn crate::lifecycle::hooks::WorkloadHookObserver> =
            Arc::new(crate::workload::LinkedHandleObserver { handle });
        node_inner.hook_observer = Some(observer);
        #[cfg(feature = "test-utils")]
        {
            node_inner.test_faults = test_faults;
        }
        Ok(Node {
            hyper: hyper_inner,
            attachment: Some(Attachment {
                node: node_inner,
                verified: None,
                v2_service_spec: None,
                precheck: None,
            }),
            pending_runtime_config: None,
            pending_linked_manifest: None,
            pending_conflict_keys: None,
            #[cfg(feature = "test-utils")]
            pending_test_faults: None,
            _state: std::marker::PhantomData,
        })
    }

    /// Link a generic [`actr_framework::Workload`] implementation
    /// (`static lib`) into this node.
    ///
    /// This is the preferred `link` path for Rust hosts: the
    /// workload is wrapped in a [`workload::WorkloadAdapter`] so that its
    /// associated [`actr_framework::MessageDispatcher`] drives inbound
    /// RPC dispatch and its hook methods are bridged into the node's
    /// observer plumbing.
    pub async fn link<W: actr_framework::Workload>(
        self,
        workload: W,
    ) -> HyperResult<Node<Attached>> {
        let handle: Arc<dyn workload::LinkedWorkloadHandle> =
            workload::WorkloadAdapter::new(workload);
        self.link_handle(handle).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrontServiceEvent {
    pub event: String,
    pub payload: bytes::Bytes,
}

/// Host callback for Service business events delivered to a Front actr.
/// Synchronous so the embedding host can capture subscription ownership at the
/// acceptance boundary, before any executor hop can observe a replacement.
#[cfg(not(target_arch = "wasm32"))]
pub trait FrontEventListener: Send + Sync + 'static {
    fn on_event(&self, event: FrontServiceEvent);
}

/// Authenticates and filters inbound Service events before they cross into the
/// embedding host. The selected Service is set after discovery; no peer is
/// trusted by default, including when a Front has declared event names.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct FrontEventRouter {
    inner: std::sync::Arc<FrontEventRouterInner>,
}

#[cfg(not(target_arch = "wasm32"))]
struct FrontEventRouterInner {
    events: std::collections::HashSet<String>,
    service: std::sync::Mutex<Option<actr_protocol::ActrId>>,
    listener: std::sync::Arc<dyn FrontEventListener>,
}

#[cfg(not(target_arch = "wasm32"))]
impl FrontEventRouter {
    pub fn new(
        events: impl IntoIterator<Item = String>,
        listener: std::sync::Arc<dyn FrontEventListener>,
    ) -> Self {
        Self {
            inner: std::sync::Arc::new(FrontEventRouterInner {
                events: events.into_iter().collect(),
                service: std::sync::Mutex::new(None),
                listener,
            }),
        }
    }

    /// Replace the discovered Service identity. Passing `None` suspends event
    /// delivery without discarding the Front's declared event allowlist.
    pub fn set_service(&self, service: Option<actr_protocol::ActrId>) {
        *self
            .inner
            .service
            .lock()
            .expect("Front Service event lock poisoned") = service;
    }

    pub(crate) fn admits(
        &self,
        envelope: &actr_protocol::RpcEnvelope,
        caller: Option<&actr_protocol::ActrId>,
    ) -> bool {
        self.accept(envelope, caller).is_some()
    }

    fn accept(
        &self,
        envelope: &actr_protocol::RpcEnvelope,
        caller: Option<&actr_protocol::ActrId>,
    ) -> Option<FrontServiceEvent> {
        if envelope.direction != Some(actr_protocol::Direction::Tell as i32)
            || !self.inner.events.contains(&envelope.route_key)
        {
            return None;
        }
        let service = self
            .inner
            .service
            .lock()
            .expect("Front Service event lock poisoned")
            .clone();
        match (caller, service.as_ref()) {
            (Some(caller), Some(service)) if caller == service => {}
            // An in-process Tell may have no authenticated caller. Never let
            // two absent identities compare equal and select an arbitrary peer.
            _ => return None,
        }
        Some(FrontServiceEvent {
            event: envelope.route_key.clone(),
            payload: envelope.payload.clone().unwrap_or_default(),
        })
    }

    fn deliver(&self, event: FrontServiceEvent) {
        self.inner.listener.on_event(event);
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct FrontWorkload {
    events: Option<FrontEventRouter>,
}

#[cfg(not(target_arch = "wasm32"))]
impl actr_framework::Workload for FrontWorkload {
    type Dispatcher = Self;
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl actr_framework::MessageDispatcher for FrontWorkload {
    type Workload = Self;

    async fn dispatch<C: actr_framework::Context>(
        workload: &Self,
        envelope: actr_protocol::RpcEnvelope,
        ctx: &C,
    ) -> actr_protocol::ActrResult<bytes::Bytes> {
        if envelope.direction == Some(actr_protocol::Direction::Tell as i32)
            && let Some(events) = &workload.events
        {
            if let Some(event) = events.accept(&envelope, ctx.caller_id()) {
                events.deliver(event);
            }
            // Tell has no response body. Undeclared events and events from any
            // other peer are acknowledged but never exposed to the Host.
            return Ok(bytes::Bytes::new());
        }
        Err(actr_protocol::ActrError::NotImplemented(
            "A Realm Front does not serve RPCs".into(),
        ))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod front_event_tests {
    use super::*;

    struct NoopListener;

    impl FrontEventListener for NoopListener {
        fn on_event(&self, _: FrontServiceEvent) {}
    }

    fn envelope(route: &str, direction: actr_protocol::Direction) -> actr_protocol::RpcEnvelope {
        actr_protocol::RpcEnvelope {
            route_key: route.into(),
            payload: Some(bytes::Bytes::from_static(&[0, 1, 2])),
            direction: Some(direction as i32),
            ..Default::default()
        }
    }

    #[test]
    fn front_events_require_the_selected_service_and_declared_route() {
        let router = FrontEventRouter::new(
            ["counter.changed".into()],
            std::sync::Arc::new(NoopListener),
        );
        let service = actr_protocol::ActrId {
            realm: "realm@example.com".into(),
            serial_number: 7,
        };
        let other = actr_protocol::ActrId {
            serial_number: 8,
            ..service.clone()
        };
        let event = envelope("counter.changed", actr_protocol::Direction::Tell);

        assert!(router.accept(&event, Some(&service)).is_none());
        assert!(router.accept(&event, None).is_none());
        router.set_service(Some(service.clone()));
        assert!(router.accept(&event, Some(&other)).is_none());
        assert!(router.accept(&event, None).is_none());
        assert!(
            router
                .accept(
                    &envelope("other", actr_protocol::Direction::Tell),
                    Some(&service)
                )
                .is_none()
        );
        assert!(
            router
                .accept(&event, Some(&service))
                .is_some_and(|event| event.payload.as_ref() == [0, 1, 2])
        );
        assert!(
            router
                .accept(
                    &envelope("counter.changed", actr_protocol::Direction::Request),
                    Some(&service)
                )
                .is_none()
        );

        let restarted = actr_protocol::ActrId {
            serial_number: 9,
            ..service.clone()
        };
        router.set_service(Some(restarted.clone()));
        assert!(router.accept(&event, Some(&service)).is_none());
        assert!(router.accept(&event, Some(&restarted)).is_some());

        router.set_service(None);
        assert!(router.accept(&event, Some(&service)).is_none());
        assert!(router.accept(&event, None).is_none());
    }
}

// ── State transition: Attached → Registered ──────────────────────────────────
#[cfg(not(target_arch = "wasm32"))]
impl Node<Attached> {
    /// Use a platform-managed membership key for initial registration and all
    /// renew/reissue/re-registration proofs. No private key file is needed.
    pub fn with_realm_client_key(mut self, key: RealmClientKey) -> HyperResult<Self> {
        let node = &mut self.attachment.as_mut().expect("attached node").node;
        if key.realm() != node.config.realm {
            return Err(HyperError::Config("Realm client key realm mismatch".into()));
        }
        if node.config.realm_client_key.is_some() {
            return Err(HyperError::Config(
                "configure either a platform signer or a key file".into(),
            ));
        }
        node.realm_client_key = Some(key);
        Ok(self)
    }

    /// Set the stable creation-intent namespace used to derive the independent
    /// Actr key. Required for fixed Actrium Front instances so two Tabs never
    /// share an Actr private key. Service instances may leave it unset.
    pub fn with_actr_key_namespace(mut self, namespace: impl Into<String>) -> HyperResult<Self> {
        let node = &mut self.attachment.as_mut().expect("attached node").node;
        let namespace = namespace.into();
        if namespace.is_empty() {
            return Err(HyperError::Config(
                "Actr key namespace must not be empty".into(),
            ));
        }
        node.actr_key_namespace = Some(namespace);
        Ok(self)
    }

    /// Add a host-side observer to an already attached node.
    ///
    /// Package-backed nodes keep their guest hook observer installed; this
    /// method chains the supplied host observer after it so shells such as
    /// mobile bindings can watch signaling/WebRTC readiness without replacing
    /// package-delivered hooks.
    pub fn with_hook_observer<W: actr_framework::Workload>(mut self, observer: W) -> Self {
        let attachment = self
            .attachment
            .as_mut()
            .expect("Node<Attached> without attachment");
        let handle: Arc<dyn workload::LinkedWorkloadHandle> =
            workload::WorkloadAdapter::new(observer);
        let observer: Arc<dyn crate::lifecycle::hooks::WorkloadHookObserver> =
            Arc::new(crate::workload::LinkedHandleObserver { handle });
        attachment.node.hook_observer = crate::lifecycle::hooks::chain_observers(
            attachment.node.hook_observer.take(),
            Some(observer),
        );
        self
    }

    /// Install current-policy authorization for inbound delivery.
    ///
    /// Requests and tells run after ACL and before dedup, responses run before
    /// caller completion, and stream chunks run immediately before callback
    /// delivery. Exact session protocol methods belong to [`Self::with_session_registry`].
    pub fn with_incoming_guard(mut self, guard: Arc<dyn crate::lifecycle::IncomingGuard>) -> Self {
        self.attachment
            .as_mut()
            .expect("Node<Attached> without attachment")
            .node
            .set_incoming_guard(Some(guard));
        self
    }

    /// Install the exclusive handler for protocol-defined session methods.
    /// Without it, exact session routes fail closed instead of entering the workload.
    pub fn with_session_registry(
        mut self,
        registry: Arc<dyn crate::lifecycle::SessionRegistry>,
    ) -> Self {
        self.attachment
            .as_mut()
            .expect("Node<Attached> without attachment")
            .node
            .session_registry = Some(registry);
        self
    }

    /// Register with Issuer, obtain an AId credential, and inject it into this
    /// attached node. Consumes `Node<Attached>` and returns `Node<Registered>`.
    ///
    /// `realm`, `acl`, and `realm_client_key` come from the attached
    /// [`RuntimeConfig`]; `service_spec` is derived from the package's proto
    /// exports when a package-backed attach was used. Linked attachments
    /// register from the runtime config's actr metadata instead.
    ///
    /// A package registers with its signed manifest and signing key; Issuer
    /// decides from them whether it runs as its Publisher or as a development
    /// identity. No Publisher private key is involved.
    pub async fn register(self, issuer_endpoint: &str) -> HyperResult<Node<Registered>> {
        let service_spec = self.derived_service_spec()?;
        self.register_with_inner(issuer_endpoint, service_spec, false, false)
            .await
    }

    /// Register a package-backed Service declared by the Open Realm's Profile.
    pub async fn register_open_service(
        self,
        issuer_endpoint: &str,
    ) -> HyperResult<Node<Registered>> {
        let service_spec = self.derived_service_spec()?;
        self.register_with_inner(issuer_endpoint, service_spec, true, false)
            .await
    }

    /// Register a packaged workload and reuse its Actr ID after a transport
    /// failure or restart with the same Actr and Realm client keys.
    pub async fn register_managed(
        self,
        issuer_endpoint: &str,
        open_service: bool,
    ) -> HyperResult<Node<Registered>> {
        let mut service_spec = self.derived_service_spec()?;
        if let Some(spec) = service_spec.as_mut()
            && let Some(published_at) = spec.published_at
        {
            spec.published_at = Some(managed_service_published_at(
                &self.hyper.config.data_dir,
                published_at,
            )?);
        }
        self.register_with_inner(issuer_endpoint, service_spec, open_service, true)
            .await
    }

    /// Adopt an already-issued credential without registering a second time.
    /// Both package and linked attachments retain their registration inputs
    /// for subsequent credential recovery.
    #[cfg(feature = "test-utils")]
    pub fn with_preregistered_credential(
        self,
        register_ok: actr_protocol::register_response::RegisterOk,
    ) -> Node<Registered> {
        self.try_with_preregistered_credential(register_ok)
            .expect("failed to derive registration context")
    }

    /// Fallible pre-registration path, including package service-spec validation.
    #[cfg(feature = "test-utils")]
    pub fn try_with_preregistered_credential(
        self,
        register_ok: actr_protocol::register_response::RegisterOk,
    ) -> HyperResult<Node<Registered>> {
        let service_spec = self.derived_service_spec()?;
        let context = self.registration_context(service_spec, false)?;
        Ok(self.finish_registration(register_ok, context))
    }

    fn derived_service_spec(&self) -> HyperResult<Option<ServiceSpec>> {
        let attachment = self
            .attachment
            .as_ref()
            .expect("Node<Attached> without attachment");
        Ok(attachment.v2_service_spec.clone())
    }

    fn registration_context(
        &self,
        service_spec: Option<ServiceSpec>,
        open_service: bool,
    ) -> HyperResult<crate::lifecycle::credential_manager::RegistrationContext> {
        use crate::lifecycle::credential_manager::RegistrationContext;
        let attachment = self
            .attachment
            .as_ref()
            .expect("Node<Attached> without attachment");
        let config = &attachment.node.config;
        let actr_type = attachment
            .verified
            .as_ref()
            .map(|verified| verified.manifest.actr_type())
            .unwrap_or_else(|| config.actr_type().clone());
        let signer = crate::issuer_client::actr_signer_for_scoped(
            &self.hyper.config.storage_root,
            &config.realm,
            &actr_type,
            attachment.node.actr_key_namespace.as_deref(),
        )?;
        Ok(match attachment.verified.as_ref() {
            Some(verified) => RegistrationContext::Package {
                request: build_package_register_request(
                    verified,
                    &config.realm,
                    service_spec,
                    config.acl.clone(),
                    if open_service {
                        RegisterAuthMode::OpenService
                    } else {
                        RegisterAuthMode::Package
                    },
                    signer.as_ref(),
                )?,
                signer,
            },
            None if open_service => {
                return Err(HyperError::InvalidManifest(
                    "Open Service requires a signed package".into(),
                ));
            }
            None => RegistrationContext::Linked {
                request: build_linked_register_request(config, service_spec, signer.as_ref())?,
                signer,
            },
        })
    }

    fn finish_registration(
        mut self,
        register_ok: actr_protocol::register_response::RegisterOk,
        context: crate::lifecycle::credential_manager::RegistrationContext,
    ) -> Node<Registered> {
        let attachment = self
            .attachment
            .as_mut()
            .expect("Node<Attached> without attachment");
        attachment
            .node
            .set_preregistered_registration_context(context);
        attachment.node.set_preregistered_credential(register_ok);
        Node {
            hyper: self.hyper,
            attachment: self.attachment,
            pending_runtime_config: None,
            pending_linked_manifest: None,
            pending_conflict_keys: None,
            #[cfg(feature = "test-utils")]
            pending_test_faults: None,
            _state: std::marker::PhantomData,
        }
    }

    /// Register with Issuer using an explicit `service_spec`.
    /// The same spec is retained for credential recovery in both attachment modes.
    pub async fn register_with(
        self,
        issuer_endpoint: &str,
        service_spec: Option<ServiceSpec>,
    ) -> HyperResult<Node<Registered>> {
        if self
            .attachment
            .as_ref()
            .is_some_and(|attachment| attachment.verified.is_some())
            && service_spec != self.derived_service_spec()?
        {
            return Err(HyperError::InvalidManifest(
                "v2 ServiceSpec must come from the signed package contract".into(),
            ));
        }
        self.register_with_inner(issuer_endpoint, service_spec, false, false)
            .await
    }

    async fn register_with_inner(
        self,
        issuer_endpoint: &str,
        service_spec: Option<ServiceSpec>,
        open_service: bool,
        managed_registration: bool,
    ) -> HyperResult<Node<Registered>> {
        let context = self.registration_context(service_spec.clone(), open_service)?;
        let attachment = self
            .attachment
            .as_ref()
            .expect("Node<Attached> without attachment");
        let config = &attachment.node.config;
        let register_ok = if let Some(verified) = attachment.verified.as_ref() {
            bootstrap_credential_inner(
                &self.hyper,
                verified,
                CredentialBootstrapRequest {
                    issuer_endpoint,
                    realm: &config.realm,
                    service_spec,
                    acl: config.acl.clone(),
                    client_key: attachment.node.resolved_realm_client_key()?,
                    actr_key_namespace: attachment.node.actr_key_namespace.clone(),
                    open_service,
                    managed_registration,
                },
            )
            .await?
        } else {
            if managed_registration {
                return Err(HyperError::InvalidManifest(
                    "managed registration requires a package".into(),
                ));
            }
            bootstrap_linked_credential_inner(
                config,
                issuer_endpoint,
                service_spec,
                attachment.node.resolved_realm_client_key()?,
                attachment.node.actr_key_namespace.as_deref(),
            )
            .await?
        };
        Ok(self.finish_registration(register_ok, context))
    }

    /// Create a network event handle for platform callbacks. Must be called
    /// before [`Node::start`].
    pub fn create_network_event_handle(
        &mut self,
        debounce_ms: u64,
    ) -> crate::lifecycle::NetworkEventHandle {
        self.attachment
            .as_mut()
            .expect("Node<Attached> without attachment")
            .node
            .create_network_event_handle(debounce_ms)
    }

    /// Create a lifecycle-gated network event handle for mobile embeddings.
    /// The binding must inject an authoritative initial app phase before
    /// recovery work becomes eligible.
    pub fn create_gated_network_event_handle(
        &mut self,
        debounce_ms: u64,
    ) -> crate::lifecycle::NetworkEventHandle {
        self.attachment
            .as_mut()
            .expect("Node<Attached> without attachment")
            .node
            .create_gated_network_event_handle(debounce_ms)
    }

    /// Issuer endpoint URL resolved from the attached [`RuntimeConfig`].
    /// Convenience accessor for callers that just drove `from_config_file`
    /// + `attach` and need the endpoint to pass into `register`.
    pub fn issuer_endpoint(&self) -> &str {
        &self
            .attachment
            .as_ref()
            .expect("Node<Attached> without attachment")
            .node
            .config
            .issuer_endpoint
    }
}

// ── State transition: Registered → ActrRef ───────────────────────────────────

#[cfg(not(target_arch = "wasm32"))]
impl Node<Registered> {
    /// Enforce the verified Front package's route grants on an ordinary
    /// Service. This does not install an Attach registry or lease.
    pub fn with_ordinary_service_authorization(
        self,
        metadata: crate::actrium::FrontSessionMetadata,
    ) -> Self {
        let attachment = self
            .attachment
            .as_ref()
            .expect("Node<Registered> without attachment");
        let guard = crate::actrium::ordinary::OrdinaryServiceGuard::new(
            metadata,
            attachment.node.peer_types.clone(),
        );
        self.with_incoming_guard(Arc::new(guard))
    }

    /// Install or replace the inbound delivery guard before startup.
    pub fn with_incoming_guard(mut self, guard: Arc<dyn crate::lifecycle::IncomingGuard>) -> Self {
        self.attachment
            .as_mut()
            .expect("Node<Registered> without attachment")
            .node
            .set_incoming_guard(Some(guard));
        self
    }

    /// Install or replace the exclusive session protocol dispatcher before startup.
    pub fn with_session_registry(
        mut self,
        registry: Arc<dyn crate::lifecycle::SessionRegistry>,
    ) -> Self {
        self.attachment
            .as_mut()
            .expect("Node<Registered> without attachment")
            .node
            .session_registry = Some(registry);
        self
    }

    /// Actr identity assigned by the Issuer at registration.
    pub fn actr_id(&self) -> actr_protocol::ActrId {
        self.attachment
            .as_ref()
            .expect("Node<Registered> without attachment")
            .node
            .preregistered_credential
            .as_ref()
            .expect("a registered node holds its issued credential")
            .actr_id
            .clone()
    }

    /// Load the same long-term Actr key used for registration and channel
    /// authentication. This is a trusted-host bridge for Actrium setup; the key
    /// must never cross into Guest or foreign-language workload code.
    #[doc(hidden)]
    pub fn actrium_actr_signing_key(&self) -> HyperResult<ed25519_dalek::SigningKey> {
        let attachment = self
            .attachment
            .as_ref()
            .expect("Node<Registered> without attachment");
        let config = &attachment.node.config;
        let actr_type = attachment
            .verified
            .as_ref()
            .map(|verified| verified.manifest.actr_type())
            .unwrap_or_else(|| config.actr_type().clone());
        let signer = crate::issuer_client::actr_signer_for_scoped(
            &self.hyper.config.storage_root,
            &config.realm,
            &actr_type,
            attachment.node.actr_key_namespace.as_deref(),
        )?;
        Ok(ed25519_dalek::SigningKey::from_bytes(
            &signer.signing_key_bytes(),
        ))
    }

    /// Install the complete Actrium P2P session protocol on this node: the
    /// registry owns the exact `actrium.session.v1` system routes, the guard
    /// authorizes inbound business requests/tells/streams and signs responses,
    /// and the same shared state enables outbound Attach and response-proof
    /// verification. Session traffic requires the verified Actr channel.
    pub fn with_actrium_service(self, service: actrium_runtime::InMemorySessionService) -> Self {
        self.with_actrium_service_and_events(service, None)
    }

    /// Install Actrium on a host-rendered Front and admit only the event routes
    /// accepted by its authenticated Service event router.
    #[doc(hidden)]
    pub fn with_actrium_front(
        self,
        service: actrium_runtime::InMemorySessionService,
        events: FrontEventRouter,
    ) -> Self {
        self.with_actrium_service_and_events(service, Some(events))
    }

    fn with_actrium_service_and_events(
        mut self,
        service: actrium_runtime::InMemorySessionService,
        events: Option<FrontEventRouter>,
    ) -> Self {
        let shared = Arc::new(crate::actrium::service::Shared::default());
        let (registry, guard) =
            crate::actrium::ActriumServiceRegistry::new(service, shared.clone());
        let guard = match events {
            Some(events) => guard.with_front_events(events),
            None => guard,
        };
        let node = &mut self
            .attachment
            .as_mut()
            .expect("Node<Registered> without attachment")
            .node;
        node.actrium_peer = Some(shared);
        self.with_session_registry(Arc::new(registry))
            .with_incoming_guard(Arc::new(guard))
    }

    /// Start the attached, registered node and return the live [`ActrRef`].
    pub async fn start(self) -> actr_protocol::ActrResult<crate::actr_ref::ActrRef> {
        let Attachment {
            node,
            precheck,
            verified,
            ..
        } = self
            .attachment
            .expect("Node<Registered> without attachment");
        let binding = node.config.verifier.clone();
        let facts = precheck.or_else(|| {
            if binding.is_some() && verified.is_none() {
                return verifier::Snapshot::linked(&node.config.actr_type().version).ok();
            }
            None
        });
        let reference = node.start().await?;
        if let Some(binding) = binding {
            verifier::start(
                &reference,
                binding,
                facts,
                self.hyper.config.storage_root.clone(),
            );
        }
        Ok(reference)
    }

    /// Create a network event handle for platform callbacks. Must be called
    /// before [`Node::start`].
    pub fn create_network_event_handle(
        &mut self,
        debounce_ms: u64,
    ) -> crate::lifecycle::NetworkEventHandle {
        self.attachment
            .as_mut()
            .expect("Node<Registered> without attachment")
            .node
            .create_network_event_handle(debounce_ms)
    }

    /// Create a lifecycle-gated network event handle for mobile embeddings.
    /// The binding must inject an authoritative initial app phase before
    /// recovery work becomes eligible.
    pub fn create_gated_network_event_handle(
        &mut self,
        debounce_ms: u64,
    ) -> crate::lifecycle::NetworkEventHandle {
        self.attachment
            .as_mut()
            .expect("Node<Registered> without attachment")
            .node
            .create_gated_network_event_handle(debounce_ms)
    }
}

// ── Helpers available in all states ──────────────────────────────────────────

// ── Hyper common helpers (framework operations that don't require attachment) ─

#[cfg(not(target_arch = "wasm32"))]
impl Hyper {
    /// Resolve the storage namespace path for a verified manifest.
    ///
    /// The path is fixed here; all subsequent storage operations are isolated based on this path.
    pub fn resolve_storage_path(&self, manifest: &RuntimePackageManifest) -> HyperResult<PathBuf> {
        resolve_storage_path_for(&self.inner, manifest)
    }

    /// Bootstrap credential registration with Issuer.
    ///
    /// Hyper completes registration bootstrap on behalf of the Actr and returns the full Issuer
    /// registration payload.
    ///
    /// ## Registration Logic
    ///
    /// Package bootstrap always authenticates with the publisher-signed manifest.
    /// Credential renewal uses the renewal token returned by Issuer through
    /// `POST /issuer/renew`, not a follow-up `/register` call.
    ///
    /// ## Parameters
    ///
    /// - `verified`: verified package bundle (from `verify_package`) — carries
    ///   the parsed manifest plus the raw manifest bytes and signature needed
    ///   for phase-1 registration with Issuer.
    /// - `issuer_endpoint`: Issuer HTTP address, e.g. `"http://issuer.example.com:8080"`
    /// - `realm`: target Realm name `<realm_id>@<domain>`
    /// - `service_spec`: optional protobuf API metadata published to discovery
    /// - `acl`: optional access-control policy attached to the actr
    /// - `client_key`: the Realm client key that signs the request's client
    ///   proof
    pub async fn bootstrap_credential(
        &self,
        verified: &VerifiedRuntimePackage,
        issuer_endpoint: &str,
        realm: &str,
        service_spec: Option<ServiceSpec>,
        acl: Option<Acl>,
        client_key: Option<RealmClientKey>,
    ) -> HyperResult<register_response::RegisterOk> {
        bootstrap_credential_inner(
            &self.inner,
            verified,
            CredentialBootstrapRequest {
                issuer_endpoint,
                realm,
                service_spec,
                acl,
                client_key,
                actr_key_namespace: None,
                open_service: false,
                managed_registration: false,
            },
        )
        .await
    }

    /// Current instance_id
    pub fn instance_id(&self) -> &str {
        &self.inner.instance_id
    }

    /// Current configuration
    pub fn config(&self) -> &HyperConfig {
        &self.inner.config
    }
}

/// Derive the opaque storage namespace for a manifest's actr identity.
///
/// This is the trust-boundary check: it validates the identity against the
/// protocol rules (`ActrType::validate`) and hashes it, so the returned value is
/// the only thing ever used to locate storage — never the raw identity strings
/// (CWE-22 / CWE-73). Shared by the direct-filesystem branch
/// ([`ActrStore::open_under`]) and the platform branch (`secret_store`).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn storage_namespace_for(
    manifest: &RuntimePackageManifest,
) -> HyperResult<StorageNamespace> {
    let identity = ValidatedActrIdentity::from_actr_type(manifest.actr_type())
        .map_err(|error| HyperError::InvalidManifest(error.to_string()))?;
    Ok(StorageNamespace::actr_v1(
        identity.namespace_id().into_bytes(),
    ))
}

#[cfg(not(target_arch = "wasm32"))]
fn resolve_storage_path_for(
    inner: &HyperInner,
    manifest: &RuntimePackageManifest,
) -> HyperResult<PathBuf> {
    let namespace = storage_namespace_for(manifest)?;
    // Platform-backed nodes have no local SecureStorageRoot; this diagnostic
    // path only exists for the direct-filesystem branch.
    let root = inner.secure_storage_root.as_ref().ok_or_else(|| {
        HyperError::Config(
            "resolve_storage_path is only available for direct-filesystem storage".to_string(),
        )
    })?;
    root.path_for(&namespace)
}

/// Single internal entry that verifies a package AND enforces the identity
/// trust boundary, closing the hole where a custom [`TrustProvider`] returns a
/// [`VerifiedRuntimePackage`] whose manifest identity was never validated.
///
/// Both `Hyper::verify_package` and `load_workload_package_inner` must use this
/// so a malicious or buggy provider cannot smuggle an unsafe identity into
/// binary detection / workload loading / storage derivation (CWE-22 / CWE-73).
#[cfg(not(target_arch = "wasm32"))]
#[tracing::instrument(name = "hyper.verify_package", skip_all)]
async fn verify_package_for_hyper(
    inner: &HyperInner,
    bytes: &[u8],
) -> HyperResult<VerifiedRuntimePackage> {
    let max_entry_bytes = actr_pack::archive::addressable_limit();
    let verified = inner
        .config
        .trust_provider
        .verify_package_bounded(bytes, max_entry_bytes)
        .await?;

    ValidatedActrIdentity::from_actr_type(verified.manifest.actr_type())
        .map_err(|error| HyperError::InvalidManifest(error.to_string()))?;

    Ok(verified)
}

/// Free-function counterpart of [`Hyper::load_workload_package`] —
/// shared by both [`Hyper::attach`] and `Node<Init>::attach` without
/// needing a `Hyper` handle to own the call.
#[cfg(all(
    feature = "oci-engine",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
async fn load_oci_workload(
    inner: &HyperInner,
    config: actr_config::OciRuntimeConfig,
    verified: actr_pack::oci::VerifiedOciPackage,
    values: actr_config::WorkloadValues,
) -> HyperResult<LoadedWorkload> {
    let verified = Arc::new(verified);
    let manifest = verified.manifest();
    let host_platform = if cfg!(target_arch = "aarch64") {
        actr_pack::oci::OCI_ARM64_PLATFORM
    } else {
        actr_pack::oci::OCI_AMD64_PLATFORM
    };
    if !manifest
        .workload
        .oci
        .as_ref()
        .is_some_and(|oci| oci.platform == host_platform)
    {
        return Err(HyperError::InvalidManifest(format!(
            "OCI workload platform must match the native host ({host_platform})"
        )));
    }
    let lock = package_runtime::read_v2_lock_with(manifest, |path| {
        verified
            .read_metadata(path)
            .map_err(verify::pack_err_to_hyper)
    })?;
    let (v2_service_spec, routes) = service_spec::calculate_oci_service_spec(&verified)?;
    let workload = oci::OciWorkload::prepare(
        Arc::new(config),
        Arc::clone(&verified),
        lock.as_ref(),
        routes,
        inner.config.egress_policy.clone(),
        values,
    )
    .await
    .map_err(|error| HyperError::Runtime(error.to_string()))?;
    Ok(LoadedWorkload {
        verified: verified.verification().clone(),
        binary_kind: BinaryKind::Oci,
        scoped_egress: false,
        workload: crate::workload::Workload::Oci(workload),
        packaged_lock: lock,
        v2_service_spec,
    })
}

#[cfg(not(target_arch = "wasm32"))]
#[tracing::instrument(name = "hyper.load_package", skip_all)]
pub(crate) async fn load_workload_package_inner(
    inner: &HyperInner,
    package: &WorkloadPackage,
    configured_wasi_data: Option<config::WasiDataGrant<'_>>,
    values: actr_config::WorkloadValues,
) -> HyperResult<LoadedWorkload> {
    let bytes = package.bytes();
    let verified = verify_package_for_hyper(inner, bytes).await?;
    let max_bytes = inner.config.resolved_wasm_limits().max_component_bytes;
    let RuntimePackageManifest::V2(manifest) = &verified.manifest;
    let (binary_kind, has_scoped_egress, workload, packaged_lock, v2_service_spec) = {
        let privacy_contract = manifest
            .read_privacy_contract(bytes, max_bytes)
            .map_err(|error| HyperError::InvalidManifest(error.to_string()))?;
        let configured = actr_pack::deployment::resolve(
            manifest,
            privacy_contract.as_ref().map(|contract| &contract.egress),
            values.0,
        )
        .map_err(|error| HyperError::Config(error.to_string()))?;
        let inbound = manifest
            .host
            .required_capabilities
            .iter()
            .any(|capability| capability == "actr.receive");
        let scoped_egress = privacy_contract
            .as_ref()
            .filter(|contract| {
                (inbound || !contract.egress.is_empty()) && inner.config.has_egress_policy()
            })
            .map(|contract| &contract.egress);
        if privacy_contract
            .as_ref()
            .is_some_and(|contract| !contract.egress.is_empty())
            && scoped_egress.is_none()
        {
            return Err(HyperError::Config(
                "scoped egress requires a trusted Host policy".into(),
            ));
        }
        let native = manifest.workload.profile == "actr.native/1";
        let has_scoped_egress = !native && scoped_egress.is_some();
        let grants = if native {
            package_runtime::validate_native_host(manifest)?;
            None
        } else {
            package_runtime::resolve_component_host_grants(
                manifest,
                configured_wasi_data,
                scoped_egress,
            )?
        };
        let packaged_lock = package_runtime::read_v2_lock(bytes, manifest, max_bytes)?;
        let service_spec = service_spec::calculate_v2_service_spec(bytes, manifest, max_bytes)?;
        let actr_type = manifest.actr_type();
        let (binary_kind, workload) = if native {
            let binary = actr_pack::archive::stored_workload(bytes, manifest)
                .map_err(|e| HyperError::InvalidManifest(e.to_string()))?;
            (
                BinaryKind::DynClib,
                load_v2_dynclib(inner, binary, actr_type, configured.guest)?,
            )
        } else {
            // Keep the configured engine quota separate from the archive budget.
            let binary = manifest
                .read_declared_file(bytes, &manifest.workload.entry, max_bytes)
                .map_err(|e| HyperError::InvalidManifest(e.to_string()))?;
            #[cfg(feature = "wasm-engine")]
            let egress = privacy_contract
                .filter(|contract| inbound || !contract.egress.is_empty())
                .zip(inner.config.egress_policy.clone())
                .map(|(contract, policy)| {
                    use sha2::{Digest, Sha256};
                    Arc::new(
                        egress::EgressBroker::new(
                            policy,
                            hex::encode(Sha256::digest(bytes)),
                            contract,
                            packaged_lock.as_ref(),
                        )
                        .with_http(configured.http),
                    )
                });
            #[cfg(feature = "wasm-engine")]
            let limits = inner.config.wasm_limits_for_package(
                &actr_type,
                manifest
                    .workload
                    .wasm
                    .as_ref()
                    .map(|wasm| wasm.fuel_per_invocation),
            );
            (
                BinaryKind::Wasm,
                instantiate_wasm_component(
                    binary,
                    &manifest.workload.entry,
                    actr_type,
                    grants,
                    configured.guest,
                    #[cfg(feature = "wasm-engine")]
                    limits,
                    #[cfg(feature = "wasm-engine")]
                    egress,
                )
                .await?,
            )
        };
        (
            binary_kind,
            has_scoped_egress,
            workload,
            packaged_lock,
            service_spec,
        )
    };
    Ok(LoadedWorkload {
        verified,
        binary_kind,
        scoped_egress: has_scoped_egress,
        workload,
        packaged_lock,
        v2_service_spec,
    })
}

#[cfg(not(target_arch = "wasm32"))]
fn load_v2_dynclib(
    _inner: &HyperInner,
    binary: &[u8],
    actr_type: String,
    guest_config: std::collections::BTreeMap<String, toml::Value>,
) -> HyperResult<crate::workload::Workload> {
    #[cfg(feature = "dynclib-engine")]
    {
        use sha2::{Digest, Sha256};
        let hash: [u8; 32] = Sha256::digest(binary).into();
        let path = v2_dynclib_cache_path(&_inner.config.data_dir, &hash);
        ensure_v2_dynclib_cache_file(&path, binary)?;
        let workload_config = if guest_config.is_empty() {
            Vec::new()
        } else {
            serde_json::to_vec(&guest_config)
                .map_err(|_| HyperError::Config("serialize workload configuration".into()))?
        };
        let host = crate::dynclib::DynclibHost::load(&path)
            .map_err(|e| HyperError::Runtime(format!("failed to load native package: {e}")))?;
        instantiate_dynclib_workload(host, actr_type, workload_config)
    }
    #[cfg(not(feature = "dynclib-engine"))]
    {
        let _ = (binary, actr_type, guest_config);
        Err(HyperError::Runtime(
            "native package requires the `dynclib-engine` feature".into(),
        ))
    }
}

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
fn instantiate_dynclib_workload(
    host: crate::dynclib::DynclibHost,
    actr_type: String,
    workload_config: Vec<u8>,
) -> HyperResult<crate::workload::Workload> {
    let instance = host
        .instantiate(&actr_framework::guest::dynclib_abi::InitPayloadV1 {
            version: actr_framework::guest::dynclib_abi::version::V1,
            actr_type,
            credential: Vec::new(),
            actr_id: Vec::new(),
            realm: String::new(),
            workload_config,
        })
        .map_err(|e| HyperError::Runtime(format!("failed to initialize native package: {e}")))?;
    Ok(crate::workload::Workload::DynClib(
        crate::dynclib::DynClibWorkload::new(host, instance),
    ))
}

#[cfg(not(target_arch = "wasm32"))]
async fn instantiate_wasm_component(
    wasm_bytes: Vec<u8>,
    entry: &str,
    actr_type: String,
    wasi_data: Option<config::WasiDataGrant<'_>>,
    guest_config: std::collections::BTreeMap<String, toml::Value>,
    #[cfg(feature = "wasm-engine")] limits: config::WasmRuntimeLimits,
    #[cfg(feature = "wasm-engine")] egress: Option<Arc<egress::EgressBroker>>,
) -> HyperResult<crate::workload::Workload> {
    #[cfg(feature = "wasm-engine")]
    {
        limits.validate()?;
        // issue #346: resource limits (fuel/epoch/memory/aggregate) drive the
        // engine config + per-store limiter + per-entry re-seed; the byte cap
        // also rejects oversized components before compilation.
        let host = tokio::task::spawn_blocking(move || {
            crate::wasm::WasmHost::compile_with_limits(&wasm_bytes, &limits)
        })
        .await
        .map_err(|e| HyperError::Runtime(format!("WASM compiler task failed for `{entry}`: {e}")))?
        .map_err(|e| {
            HyperError::Runtime(format!("failed to compile WASM component `{entry}`: {e}"))
        })?;
        let guest_config = serde_json::to_vec(&guest_config)
            .map_err(|_| HyperError::Config("serialize workload configuration".into()))?;
        let mut instance = host
            .instantiate_configured(wasi_data, egress, guest_config.into())
            .await
            .map_err(|e| {
                HyperError::Runtime(format!(
                    "failed to instantiate WASM component `{entry}`: {e}"
                ))
            })?;
        instance
            .init(&actr_framework::guest::dynclib_abi::InitPayloadV1 {
                version: actr_framework::guest::dynclib_abi::version::V1,
                actr_type,
                credential: Vec::new(),
                actr_id: Vec::new(),
                realm: String::new(),
                workload_config: Vec::new(),
            })
            .map_err(|e| {
                HyperError::Runtime(format!(
                    "failed to initialize WASM component `{entry}`: {e}"
                ))
            })?;
        Ok(crate::workload::Workload::Wasm(instance))
    }

    #[cfg(not(feature = "wasm-engine"))]
    {
        let _ = (wasm_bytes, entry, actr_type, wasi_data, guest_config);
        Err(HyperError::Runtime(
            "package target requires the `wasm-engine` feature, but it is not enabled".to_string(),
        ))
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct CredentialBootstrapRequest<'a> {
    issuer_endpoint: &'a str,
    realm: &'a str,
    service_spec: Option<ServiceSpec>,
    acl: Option<Acl>,
    client_key: Option<RealmClientKey>,
    actr_key_namespace: Option<String>,
    open_service: bool,
    managed_registration: bool,
}

#[cfg(not(target_arch = "wasm32"))]
#[tracing::instrument(
    name = "auth.bootstrap_credential",
    skip_all,
    fields(
        realm = %request.realm,
        issuer_endpoint = %request.issuer_endpoint,
        actr_type = %verified.manifest.actr_type().to_program_identity()
    )
)]
async fn bootstrap_credential_inner(
    inner: &HyperInner,
    verified: &VerifiedRuntimePackage,
    request: CredentialBootstrapRequest<'_>,
) -> HyperResult<register_response::RegisterOk> {
    let CredentialBootstrapRequest {
        issuer_endpoint,
        realm,
        service_spec,
        acl,
        client_key,
        actr_key_namespace,
        open_service,
        managed_registration,
    } = request;
    let manifest = &verified.manifest;
    let actr_type = manifest.actr_type();
    let actr_type_repr = actr_type.to_program_identity();
    info!(
        actr_type = actr_type_repr,
        issuer_endpoint, realm, "starting credential bootstrap with Issuer"
    );

    // 1. Derive and validate the opaque namespace (pure; no I/O, no database).
    // The raw identity never becomes a path component. The store is opened only
    // AFTER the Issuer registration succeeds, so a rejected identity leaves no
    // database behind (issue #350 acceptance; repeated rejected identities must
    // not accumulate empty databases).
    let namespace = storage_namespace_for(manifest)?;

    // 2. Build RegisterRequest and send to Issuer.
    // Package bootstrap always authenticates with manifest + publisher signature.
    // (Legacy PSK renewal path removed — credential renewal now goes through
    // the Credential Manager via POST /issuer/renew.)
    let mut issuer = IssuerClient::new(issuer_endpoint);
    if managed_registration {
        issuer = issuer.managed_registration();
    }
    if let Some(key) = client_key {
        issuer = issuer.with_client_key(key);
    }

    info!(
        actr_type = actr_type_repr,
        "registering with Issuer using publisher manifest"
    );

    let signer = crate::issuer_client::actr_signer_for_scoped(
        &inner.config.storage_root,
        realm,
        &actr_type,
        actr_key_namespace.as_deref(),
    )?;
    let auth_mode = if open_service {
        RegisterAuthMode::OpenService
    } else {
        RegisterAuthMode::Package
    };
    let req = build_package_register_request(
        verified,
        realm,
        service_spec,
        acl,
        auth_mode,
        signer.as_ref(),
    )?;
    let response = issuer.register_with_manifest(req).await?;

    // 3. Process Issuer response
    let ok = match response.result {
        Some(register_response::Result::Success(ok)) => ok,
        Some(register_response::Result::Error(e)) => {
            error!(
                actr_type = actr_type_repr,
                error_code = e.code,
                error_message = %e.message,
                "Issuer registration returned error"
            );
            return Err(HyperError::IssuerBootstrapFailed(format!(
                "Issuer rejected registration (code={}): {}",
                e.code, e.message
            )));
        }
        None => {
            error!(
                actr_type = actr_type_repr,
                "Issuer response missing result field"
            );
            return Err(HyperError::IssuerBootstrapFailed(
                "Issuer response missing result field".to_string(),
            ));
        }
    };

    // 4. Registration succeeded — only now open the actr's secret store, so a
    // rejected registration never creates a database.
    let store: Arc<dyn KvStore> = if let Some(ref platform) = inner.platform {
        platform
            .secret_store(&namespace)
            .await
            .map_err(|e| HyperError::Storage(format!("failed to open secret store: {e}")))?
    } else {
        let root = inner.secure_storage_root.as_ref().ok_or_else(|| {
            HyperError::Storage(
                "no secure storage root available for direct-filesystem branch".to_string(),
            )
        })?;
        Arc::new(ActrStore::open_under(root, &namespace).await?)
    };

    // 5. Store signing_pubkey + signing_key_id (for IssuerKeyCache use)
    let pubkey_bytes = ok.signing_pubkey.to_vec();
    let key_id_bytes = ok.signing_key_id.to_le_bytes().to_vec();
    store
        .batch(vec![
            KvOp::Set {
                key: "hyper:issuer:signing_pubkey".to_string(),
                value: pubkey_bytes,
            },
            KvOp::Set {
                key: "hyper:issuer:signing_key_id".to_string(),
                value: key_id_bytes,
            },
        ])
        .await
        .map_err(|e| HyperError::Storage(format!("failed to store signing key: {e}")))?;
    debug!(
        actr_type = actr_type_repr,
        signing_key_id = ok.signing_key_id,
        "Issuer signing public key persisted to ActrStore"
    );

    info!(
        actr_type = actr_type_repr,
        credential_len = ok.credential.encode_to_vec().len(),
        "Issuer credential bootstrap succeeded"
    );

    Ok(ok)
}

#[cfg(not(target_arch = "wasm32"))]
async fn bootstrap_linked_credential_inner(
    config: &actr_config::RuntimeConfig,
    issuer_endpoint: &str,
    service_spec: Option<ServiceSpec>,
    client_key: Option<RealmClientKey>,
    actr_key_namespace: Option<&str>,
) -> HyperResult<register_response::RegisterOk> {
    let mut issuer = IssuerClient::new(issuer_endpoint);
    if let Some(key) = client_key {
        issuer = issuer.with_client_key(key);
    }

    let storage_root = config
        .storage_root
        .clone()
        .unwrap_or_else(|| config.config_dir.join("storage"));
    let signer = crate::issuer_client::actr_signer_for_scoped(
        &storage_root,
        &config.realm,
        config.actr_type(),
        actr_key_namespace,
    )?;
    let req = build_linked_register_request(config, service_spec, signer.as_ref())?;
    let response = issuer.register_linked(req).await?;
    match response.result {
        Some(register_response::Result::Success(ok)) => Ok(ok),
        Some(register_response::Result::Error(e)) => {
            Err(HyperError::IssuerBootstrapFailed(format!(
                "Issuer rejected registration (code={}): {}",
                e.code, e.message
            )))
        }
        None => Err(HyperError::IssuerBootstrapFailed(
            "Issuer response missing result field".to_string(),
        )),
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn build_package_register_request(
    verified: &VerifiedRuntimePackage,
    realm: &str,
    service_spec: Option<ServiceSpec>,
    acl: Option<Acl>,
    auth_mode: RegisterAuthMode,
    signer: &dyn crate::issuer_client::ActrKeySigner,
) -> HyperResult<RegisterRequest> {
    let request = RegisterRequest {
        actr_type: verified.manifest.actr_type(),
        realm: realm.to_string(),
        service_spec,
        acl,
        service: None,
        ws_address: None,
        manifest_raw: Some(verified.manifest_raw.clone().into()),
        publisher_signature: Some(verified.sig_raw.clone().into()),
        auth_mode: Some(auth_mode as i32),
        signing_public_key: Some(verified.signing_public_key.to_vec().into()),
        ..Default::default()
    };
    crate::issuer_client::sign_actr_request(
        request,
        signer,
        actr_protocol::actr_key_proof::ActrKeyProofOperation::Register,
    )
}

#[cfg(not(target_arch = "wasm32"))]
fn build_linked_register_request(
    config: &actr_config::RuntimeConfig,
    service_spec: Option<ServiceSpec>,
    signer: &dyn crate::issuer_client::ActrKeySigner,
) -> HyperResult<RegisterRequest> {
    let request = RegisterRequest {
        actr_type: config.actr_type().clone(),
        realm: config.realm.clone(),
        service_spec,
        acl: config.acl.clone(),
        service: None,
        ws_address: None,
        auth_mode: Some(RegisterAuthMode::Linked as i32),
        ..Default::default()
    };
    crate::issuer_client::sign_actr_request(
        request,
        signer,
        actr_protocol::actr_key_proof::ActrKeyProofOperation::Register,
    )
}

// ─── Helper functions (native-only) ──────────────────────────────────────────

#[cfg(not(target_arch = "wasm32"))]
#[cfg(all(
    not(target_arch = "wasm32"),
    feature = "dynclib-engine",
    target_os = "macos"
))]
fn dynclib_tempfile_suffix() -> &'static str {
    ".dylib"
}

#[cfg(all(
    not(target_arch = "wasm32"),
    feature = "dynclib-engine",
    target_os = "linux"
))]
fn dynclib_tempfile_suffix() -> &'static str {
    ".so"
}

#[cfg(all(
    not(target_arch = "wasm32"),
    feature = "dynclib-engine",
    target_os = "windows"
))]
fn dynclib_tempfile_suffix() -> &'static str {
    ".dll"
}

#[cfg(all(
    not(target_arch = "wasm32"),
    feature = "dynclib-engine",
    not(any(target_os = "macos", target_os = "linux", target_os = "windows"))
))]
fn dynclib_tempfile_suffix() -> &'static str {
    ".dynlib"
}

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
const DYNCLIB_CACHE_DIR: &str = "dynclib-cache";

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
fn dynclib_cache_dir(data_dir: &Path) -> PathBuf {
    data_dir.join(DYNCLIB_CACHE_DIR)
}

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
fn v2_dynclib_cache_path(data_dir: &Path, binary_hash: &[u8; 32]) -> PathBuf {
    dynclib_cache_dir(data_dir).join("v2").join(format!(
        "{}{}",
        hex::encode(binary_hash),
        dynclib_tempfile_suffix()
    ))
}

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
fn stage_dynclib_cache_file(
    cache_path: &Path,
    binary_bytes: &[u8],
) -> HyperResult<tempfile::NamedTempFile> {
    let cache_dir = cache_path.parent().ok_or_else(|| {
        HyperError::Runtime("dynclib cache path has no parent directory".to_string())
    })?;
    std::fs::create_dir_all(cache_dir).map_err(|e| {
        HyperError::Runtime(format!(
            "failed to create dynclib cache directory `{}`: {e}",
            cache_dir.display()
        ))
    })?;

    let mut temp_file = tempfile::Builder::new()
        .prefix("actr-dynclib-")
        .tempfile_in(cache_dir)
        .map_err(|e| {
            HyperError::Runtime(format!(
                "failed to allocate dynclib cache temp file in `{}`: {e}",
                cache_dir.display()
            ))
        })?;

    temp_file.write_all(binary_bytes).map_err(|e| {
        HyperError::Runtime(format!(
            "failed to write dynclib cache temp file `{}`: {e}",
            temp_file.path().display()
        ))
    })?;
    temp_file.flush().map_err(|e| {
        HyperError::Runtime(format!(
            "failed to flush dynclib cache temp file `{}`: {e}",
            temp_file.path().display()
        ))
    })?;
    Ok(temp_file)
}

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
fn v2_dynclib_cache_matches(path: &Path, binary: &[u8]) -> bool {
    use std::io::Read;

    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if !metadata.is_file() || metadata.len() != binary.len() as u64 {
        return false;
    }
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut offset = 0;
    let mut buffer = [0u8; 8192];
    while offset < binary.len() {
        let Ok(count) = file.read(&mut buffer) else {
            return false;
        };
        if count == 0
            || count > binary.len() - offset
            || buffer[..count] != binary[offset..offset + count]
        {
            return false;
        }
        offset += count;
    }
    matches!(file.read(&mut buffer[..1]), Ok(0))
}

#[cfg(all(not(target_arch = "wasm32"), feature = "dynclib-engine"))]
fn ensure_v2_dynclib_cache_file(path: &Path, binary: &[u8]) -> HyperResult<()> {
    if v2_dynclib_cache_matches(path, binary) {
        return Ok(());
    }

    // Replace the directory entry atomically so concurrent loaders can keep opening it.
    let persisted = stage_dynclib_cache_file(path, binary)?
        .into_temp_path()
        .persist(path);
    // A concurrent repair may already have published the verified bytes, even if
    // replacement failed (for example, when Windows has the repaired library open).
    if v2_dynclib_cache_matches(path, binary) {
        return Ok(());
    }
    persisted.map_err(|err| {
        HyperError::Runtime(format!(
            "failed to persist native cache file `{}`: {}",
            path.display(),
            err.error
        ))
    })?;
    Err(HyperError::Runtime(
        "native cache does not match the verified package".into(),
    ))
}

#[cfg(not(target_arch = "wasm32"))]
fn managed_service_published_at(data_dir: &std::path::Path, initial: i64) -> HyperResult<i64> {
    use std::io::Write;

    // The Issuer's managed receipt binds the registration body, including
    // ServiceSpec. Reuse the first publication time on transport retries and
    // across process restarts.
    let path = data_dir.join("managed-service-published-at");
    let resolve = || -> std::io::Result<i64> {
        if !path.try_exists()? {
            let mut staged = tempfile::NamedTempFile::new_in(data_dir)?;
            writeln!(staged, "{initial}")?;
            staged.as_file().sync_all()?;
            match staged.persist_noclobber(&path) {
                Ok(_) => {
                    #[cfg(unix)]
                    std::fs::File::open(data_dir)?.sync_all()?;
                }
                Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.error),
            }
        }
        std::fs::read_to_string(&path)?
            .trim()
            .parse()
            .map_err(std::io::Error::other)
    };
    resolve().map_err(|error| {
        HyperError::Storage(format!(
            "invalid managed Service publication time at {}: {error}",
            path.display()
        ))
    })
}

#[cfg(not(target_arch = "wasm32"))]
/// Load an existing `instance_uid` or generate and persist a new one.
///
/// Used only when no `PlatformProvider` is injected; otherwise the provider's
/// `instance_uid()` is the source of truth.
async fn load_or_create_instance_uid_local(data_dir: &std::path::Path) -> HyperResult<String> {
    let id_file = data_dir.join(".hyper-instance-uid");

    if id_file.exists() {
        let id = tokio::fs::read_to_string(&id_file)
            .await
            .map_err(|e| HyperError::Storage(format!("failed to read instance_uid file: {e}")))?;
        let id = id.trim().to_string();
        if !id.is_empty() {
            return Ok(id);
        }
        warn!("instance_uid file is empty; generating a new one");
    }

    let new_id = Uuid::new_v4().to_string();
    tokio::fs::write(&id_file, &new_id)
        .await
        .map_err(|e| HyperError::Storage(format!("failed to write instance_uid file: {e}")))?;
    info!(instance_uid = %new_id, "generated a new Hyper instance_uid");
    Ok(new_id)
}

#[cfg(all(not(target_arch = "wasm32"), test))]
#[path = "lib_tests.rs"]
mod tests;

#[cfg(all(not(target_arch = "wasm32"), test))]
mod storage_root_resolution_tests {
    use super::*;

    struct StorageTestWorkload;

    #[async_trait::async_trait]
    impl crate::workload::LinkedWorkloadHandle for StorageTestWorkload {}

    #[tokio::test]
    async fn from_hyper_makes_resolved_storage_root_authoritative() {
        for use_custom_root in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let data_dir = root.path().join("hyper-data");
            let config_dir = root.path().join("config");
            let signing_key = ed25519_dalek::SigningKey::from_bytes(&[19; 32]);
            let trust = Arc::new(
                crate::verify::StaticTrust::new(signing_key.verifying_key().to_bytes()).unwrap(),
            );
            let mut hyper_config = HyperConfig::new(&data_dir, trust);
            if use_custom_root {
                hyper_config = hyper_config.with_storage_root(data_dir.join("resolved-storage"));
            }
            let expected = hyper_config.storage_root.clone();
            let hyper = Hyper::new(hyper_config).await.unwrap();
            let raw: actr_config::RuntimeRawConfig = toml::from_str(
                r#"
[signaling]
url = "ws://localhost:8081/signaling/ws"
[issuer_endpoint]
url = "http://localhost:8081/issuer"
[deployment]
realm = "test7@example.com"
"#,
            )
            .unwrap();
            let package = actr_config::PackageInfo {
                name: "storage-test".into(),
                actr_type: ActrType {
                    publisher: "example.com".into(),
                    name: "storage-test".into(),
                    version: "1.0.0".into(),
                },
                description: None,
                authors: Vec::new(),
                license: None,
            };
            let mut runtime = actr_config::ConfigParser::parse_runtime(
                raw,
                config_dir.join("actr.toml"),
                package,
            )
            .unwrap();
            if use_custom_root {
                runtime.storage_root = Some(config_dir.join("wrong-storage"));
            }
            assert_ne!(runtime.storage_root.as_deref(), Some(expected.as_path()));
            let node = Node::from_hyper(hyper, runtime);
            assert_eq!(
                node.runtime_config().storage_root.as_deref(),
                Some(expected.as_path())
            );

            let node = node
                .link_handle(Arc::new(StorageTestWorkload))
                .await
                .unwrap();
            let recovery = node.registration_context(None, false).unwrap();
            let config = &node.attachment.as_ref().unwrap().node.config;
            let initial_signer = crate::issuer_client::actr_signer_for_scoped(
                config.storage_root.as_deref().unwrap(),
                &config.realm,
                config.actr_type(),
                None,
            )
            .unwrap();
            let initial =
                build_linked_register_request(config, None, initial_signer.as_ref()).unwrap();
            let crate::lifecycle::credential_manager::RegistrationContext::Linked {
                request: recovery,
                ..
            } = recovery
            else {
                panic!("linked node recovered a package registration context");
            };
            assert_eq!(initial, recovery);
            assert!(expected.join("actr-keys").is_dir());
            let divergent_root = if use_custom_root {
                config_dir.join("wrong-storage")
            } else {
                config_dir.join("storage")
            };
            assert!(!divergent_root.join("actr-keys").exists());
        }
    }
}

// The connection-governance suites exercise private production seams (for
// example, physical-session retirement) and therefore run as in-crate tests.
// Keeping their sources under `tests/support` avoids exposing those controls
// through the feature-selectable `test_support` module.
#[cfg(all(not(target_arch = "wasm32"), test, feature = "test-utils"))]
extern crate self as actr_hyper;

#[cfg(all(not(target_arch = "wasm32"), test, feature = "test-utils"))]
#[path = "../tests/support/governance.rs"]
mod connection_governance_support;

#[cfg(all(not(target_arch = "wasm32"), test, feature = "test-utils"))]
#[path = "../tests/support/connection_governance_matrix.rs"]
mod connection_governance_matrix;

#[cfg(all(not(target_arch = "wasm32"), test, feature = "test-utils"))]
#[path = "../tests/support/connection_governance_production.rs"]
mod connection_governance_production;

#[cfg(all(not(target_arch = "wasm32"), test, feature = "test-utils"))]
#[path = "../tests/support/connection_governance_inflight.rs"]
mod connection_governance_inflight;
