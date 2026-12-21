//! Runtime wrappers for UniFFI export

use crate::error::{ActrError, ActrResult, run_on_tokio_runtime};
use crate::session::{
    ActrPeerSessionWrapper, ActriumAttachParams, ActriumServiceConfig, ActriumServicePolicies,
    actr_ref_attach_actrium, actrium_service_for_node,
};
use crate::types::{
    ActrId, ActrType, AppLifecycleState, CleanupReason, NetworkEventResult, NetworkSnapshot,
    PayloadType, ReconnectReason,
};
use crate::workload::{DynamicWorkload, RuntimeObservers, WebRtcPeerStateBridge};
use actr_framework::{Bytes, Context as _, Dest};
use actr_hyper::{ActrRef, NetworkEventHandle, Node, Registered, WorkloadPackage};
use parking_lot::Mutex;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

/// Verify the Front before rendering and return the Service type from the accepted App Profile.
#[uniffi::export]
pub fn verify_realm_front(
    front_archive: Vec<u8>,
    trusted_public_key: Vec<u8>,
    front_type: String,
    service_type: String,
) -> ActrResult<ActrType> {
    let invalid = |msg| ActrError::Config { msg };
    let key_bytes = trusted_public_key
        .as_slice()
        .try_into()
        .map_err(|_| invalid("Invalid Front Publisher public key length".into()))?;
    let key = ed25519_dalek::VerifyingKey::from_bytes(key_bytes)
        .map_err(|error| invalid(error.to_string()))?;
    let verified = actr_pack::verify_actr_package(&front_archive, &key)
        .map_err(|error| invalid(error.to_string()))?;
    if verified.manifest.actr_type() != front_type {
        return Err(invalid(
            "The Front does not match the Actr type in the Realm profile.".into(),
        ));
    }
    let service_type = actr_protocol::ActrType::from_string_repr(&service_type)
        .map_err(|error| invalid(error.to_string()))?;
    actr_hyper::validate_realm_front_dependency(
        &front_archive,
        &verified.manifest,
        &service_type,
        actr_pack::DEFAULT_MAX_VERIFIED_ENTRY_BYTES,
    )
    .map_err(|error| invalid(error.to_string()))?;
    Ok(service_type.into())
}

/// Resolve a dependency's ActrType from a manifest.toml file.
///
/// Parses the manifest, looks up the dependency by alias, and returns its
/// `actr_type` field as a structured `ActrType` record. This is the canonical
/// way for linked-runtime hosts (iOS, Android) to discover which remote actr
/// type a dependency resolves to, without hardcoding `"publisher/program@version"`
/// strings in application code.
#[uniffi::export]
pub fn resolve_manifest_dependency(
    manifest_path: String,
    dependency_alias: String,
) -> ActrResult<ActrType> {
    let manifest = actr_config::ConfigParser::from_manifest_file(&manifest_path).map_err(|e| {
        ActrError::Config {
            msg: format!("Failed to parse manifest '{}': {}", manifest_path, e),
        }
    })?;

    let dep = manifest
        .get_dependency(&dependency_alias)
        .ok_or_else(|| ActrError::Config {
            msg: format!(
                "Dependency '{}' not found in manifest '{}'",
                dependency_alias, manifest_path
            ),
        })?;

    let proto_type = dep.actr_type.as_ref().ok_or_else(|| ActrError::Config {
        msg: format!(
            "Dependency '{}' in manifest '{}' has no actr_type",
            dependency_alias, manifest_path
        ),
    })?;

    Ok(ActrType {
        publisher: proto_type.publisher.clone(),
        name: proto_type.name.clone(),
        version: proto_type.version.clone(),
    })
}

/// Resolve the package's own ActrType from a manifest.toml file.
///
/// Parses the manifest and returns the `[package]` block's actr_type fields
/// as a structured `ActrType` record. Linked-runtime hosts (iOS, Android) use
/// this to determine their own actr type without hardcoding
/// `"publisher/program@version"` strings.
#[uniffi::export]
pub fn resolve_manifest_package_actr_type(manifest_path: String) -> ActrResult<ActrType> {
    let manifest = actr_config::ConfigParser::from_manifest_file(&manifest_path).map_err(|e| {
        ActrError::Config {
            msg: format!("Failed to parse manifest '{}': {}", manifest_path, e),
        }
    })?;

    let proto_type = &manifest.package.actr_type;
    Ok(ActrType {
        publisher: proto_type.publisher.clone(),
        name: proto_type.name.clone(),
        version: proto_type.version.clone(),
    })
}

/// List all dependency aliases from a manifest.toml file.
///
/// Parses the manifest and returns the alias of every `[[dependency]]` entry.
/// Linked-runtime hosts (iOS, Android) use this to discover which dependencies
/// are declared in the manifest without hardcoding alias strings.
#[uniffi::export]
pub fn resolve_manifest_dependency_alias_list(manifest_path: String) -> ActrResult<Vec<String>> {
    let manifest = actr_config::ConfigParser::from_manifest_file(&manifest_path).map_err(|e| {
        ActrError::Config {
            msg: format!("Failed to parse manifest '{}': {}", manifest_path, e),
        }
    })?;

    Ok(manifest
        .dependencies
        .iter()
        .map(|d| d.alias.clone())
        .collect())
}

/// Wrapper for a package-backed runtime before startup.
#[derive(uniffi::Object)]
pub struct ActrNode {
    inner: Mutex<Option<Node<Registered>>>,
    network_event_handle: Mutex<Option<NetworkEventHandle>>,
    front_event_router: Option<actr_hyper::FrontEventRouter>,
}

#[uniffi::export]
impl ActrNode {
    /// Create a new runtime wrapper from config and a verified `.actr` package file.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_package_file(
        config_path: String,
        package_path: String,
        actr_key_namespace: Option<String>,
    ) -> ActrResult<Arc<Self>> {
        new_from_package_file_inner(config_path, package_path, None, None, actr_key_namespace).await
    }

    /// Create a package-backed runtime and install host-side observers.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_package_file_with_observers(
        config_path: String,
        package_path: String,
        observers: Arc<RuntimeObservers>,
        actr_key_namespace: Option<String>,
    ) -> ActrResult<Arc<Self>> {
        new_from_package_file_inner(
            config_path,
            package_path,
            Some(observers),
            None,
            actr_key_namespace,
        )
        .await
    }

    /// Create a linked/static runtime from a foreign-language workload.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_linked_workload(
        config_path: String,
        actr_type: ActrType,
        workload: Arc<DynamicWorkload>,
        actr_key_namespace: Option<String>,
    ) -> ActrResult<Arc<Self>> {
        let actr_type: actr_protocol::ActrType = actr_type.into();
        let init = load_linked_init(&config_path, &actr_type).await?;
        let attached = init
            .with_actr_type(actr_type.clone())
            .link(workload.as_ref().clone())
            .await
            .map_err(|e| ActrError::Internal {
                msg: format!("Failed to link foreign workload: {e}"),
            })?;
        register_linked_node(attached, actr_key_namespace).await
    }

    /// Create a package-backed runtime using an OS-managed Realm identity.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_package_file_with_membership(
        config_path: String,
        package_path: String,
        membership: Arc<crate::RealmMembership>,
        observers: Option<Arc<RuntimeObservers>>,
        actr_key_namespace: Option<String>,
    ) -> ActrResult<Arc<Self>> {
        run_on_tokio_runtime("package membership bootstrap", async move {
            new_from_package_file_inner(
                config_path,
                package_path,
                observers,
                Some(membership),
                actr_key_namespace,
            )
            .await
        })
        .await
    }

    /// Create a Realm Front runtime from a verified Front archive and an
    /// OS-managed Realm identity.
    ///
    /// The Guest is rendered by the platform Host; this node owns only the
    /// Front Actr identity, the network side, and the Actrium session client.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_front_with_membership(
        config_path: String,
        front_archive: Vec<u8>,
        service_type: ActrType,
        membership: Arc<crate::RealmMembership>,
        actr_key_namespace: Option<String>,
    ) -> ActrResult<Arc<Self>> {
        new_from_front_inner(
            config_path,
            front_archive,
            service_type,
            membership,
            actr_key_namespace,
            None,
        )
        .await
    }

    /// Start a Realm Front and deliver declared Service business events to the
    /// host. No Service peer is trusted until `set_service_event_peer` is called
    /// with the ActrId returned by discovery.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_front_with_membership_and_events(
        config_path: String,
        front_archive: Vec<u8>,
        service_type: ActrType,
        membership: Arc<crate::RealmMembership>,
        events: Vec<String>,
        listener: Box<dyn ServiceEventListener>,
    ) -> ActrResult<Arc<Self>> {
        let listener: Arc<dyn ServiceEventListener> = Arc::from(listener);
        let adapter = Arc::new(FrontEventListenerAdapter { listener });
        let router = actr_hyper::FrontEventRouter::new(events, adapter);
        new_from_front_inner(
            config_path,
            front_archive,
            service_type,
            membership,
            None,
            Some(router),
        )
        .await
    }

    /// Linked workloads use the same platform signer for their full credential lifecycle.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn new_from_linked_workload_with_membership(
        config_path: String,
        actr_type: ActrType,
        workload: Arc<DynamicWorkload>,
        membership: Arc<crate::RealmMembership>,
        actr_key_namespace: Option<String>,
    ) -> ActrResult<Arc<Self>> {
        // UniFFI's Tokio compatibility enters the runtime but still polls on
        // the foreign executor. Keep native bootstrap and signing callbacks
        // on a Tokio worker, with the existing cancellation-on-drop boundary.
        run_on_tokio_runtime("linked membership bootstrap", async move {
            let actr_type: actr_protocol::ActrType = actr_type.into();
            let init = load_linked_init(&config_path, &actr_type).await?;
            let attached = init
                .with_actr_type(actr_type)
                .link(workload.as_ref().clone())
                .await
                .map_err(|_| ActrError::Internal {
                    msg: "failed to link foreign workload".into(),
                })?;
            register_linked_node(membership.bind(attached)?, actr_key_namespace).await
        })
        .await
    }

    /// Create a lifecycle-gated network event handle for platform callbacks.
    ///
    /// This must be called before `start()`. Swift/Kotlin adapters must inject
    /// their authoritative initial foreground/background state; until then,
    /// active recovery remains gated.
    pub fn create_network_event_handle(&self) -> ActrResult<Arc<NetworkEventHandleWrapper>> {
        let mut handle_guard = self.network_event_handle.lock();
        if let Some(handle) = handle_guard.as_ref() {
            info!(
                api = "create_network_event_handle",
                reused_channel = true,
                new_monitor_incarnation = true,
                "network_event.ffi.handle_created"
            );
            return Ok(Arc::new(NetworkEventHandleWrapper {
                inner: handle.new_monitor_incarnation(),
            }));
        }

        let mut node_guard = self.inner.lock();
        let node = node_guard.as_mut().ok_or_else(|| ActrError::Internal {
            msg: "runtime node is no longer available".to_string(),
        })?;

        let handle = node.create_gated_network_event_handle(0);
        *handle_guard = Some(handle.clone());

        info!(
            api = "create_network_event_handle",
            reused_channel = false,
            new_monitor_incarnation = true,
            debounce_ms = 0_u64,
            lifecycle_profile = "gated",
            "network_event.ffi.handle_created"
        );

        Ok(Arc::new(NetworkEventHandleWrapper { inner: handle }))
    }

    /// Install an Actrium Service registry on this node. In the P2P model every
    /// participating node is a Service; the same configuration also enables
    /// outbound `attachActrium` calls to other peers.
    pub fn with_actrium_service(
        self: Arc<Self>,
        config: ActriumServiceConfig,
        policies: Arc<ActriumServicePolicies>,
    ) -> ActrResult<Arc<Self>> {
        let this = self.clone();
        let mut node_guard = this.inner.lock();
        let service = {
            let node = node_guard.as_ref().ok_or_else(|| ActrError::Internal {
                msg: "runtime node is no longer available".to_string(),
            })?;
            actrium_service_for_node(node, config, policies)?
        };
        // Every fallible step above runs while the node is still owned by the
        // guard. Installing the prepared service is infallible, so a config
        // error cannot consume the node or prevent a corrected retry.
        let node = node_guard.take().ok_or_else(|| ActrError::Internal {
            msg: "runtime node is no longer available".to_string(),
        })?;
        *node_guard = Some(match self.front_event_router.clone() {
            Some(events) => node.with_actrium_front(service, events),
            None => node.with_actrium_service(service),
        });
        Ok(self)
    }
}

async fn new_from_package_file_inner(
    config_path: String,
    package_path: String,
    observers: Option<Arc<RuntimeObservers>>,
    membership: Option<Arc<crate::RealmMembership>>,
    actr_key_namespace: Option<String>,
) -> ActrResult<Arc<ActrNode>> {
    let package_bytes = std::fs::read(&package_path).map_err(|e| {
        error!("Failed to read package at {}: {}", package_path, e);
        ActrError::Config {
            msg: format!("Failed to read package at {}: {}", package_path, e),
        }
    })?;
    let package = WorkloadPackage::new(package_bytes);

    // Node::from_config_file owns config parsing, [hyper] section
    // parsing (data_dir / trust), and Hyper construction — the shell
    // only composes observability + attach + register + start on top
    // of the returned Node<Init>.
    let init = Node::from_config_file(&config_path).await.map_err(|e| {
        error!("Failed to load runtime config: {}", e);
        ActrError::Config {
            msg: format!("Failed to load runtime config `{}`: {}", config_path, e),
        }
    })?;
    crate::logger::init_observability(init.runtime_config().observability.clone());

    info!(
        config_path = %config_path,
        package_path = %package_path,
        "Creating package-backed runtime wrapper",
    );

    let mut attached = init.attach(&package).await.map_err(|e| {
        error!("Failed to attach package-backed node: {}", e);
        ActrError::Internal {
            msg: format!("Failed to attach package-backed node: {e}"),
        }
    })?;
    if let Some(namespace) = actr_key_namespace {
        attached =
            attached
                .with_actr_key_namespace(namespace)
                .map_err(|e| ActrError::Internal {
                    msg: format!("Failed to set Actr key namespace: {e}"),
                })?;
    }
    if let Some(observers) = observers {
        attached = attached.with_hook_observer(observers.as_ref().clone());
    }
    if let Some(membership) = membership {
        attached = membership.bind(attached)?;
    }
    let issuer_endpoint = attached.issuer_endpoint().to_string();
    let registered = attached.register(&issuer_endpoint).await.map_err(|e| {
        error!("Issuer registration failed: {}", e);
        ActrError::Internal {
            msg: format!("Issuer registration failed: {e}"),
        }
    })?;

    Ok(Arc::new(ActrNode {
        inner: Mutex::new(Some(registered)),
        network_event_handle: Mutex::new(None),
        front_event_router: None,
    }))
}

#[uniffi::export(async_runtime = "tokio")]
impl ActrNode {
    /// Start the package-backed node and return a running actr reference.
    pub async fn start(self: Arc<Self>) -> ActrResult<Arc<ActrRefWrapper>> {
        let front_event_router = self.front_event_router.clone();
        let hyper = self
            .inner
            .lock()
            .take()
            .ok_or_else(|| ActrError::Internal {
                msg: "ActrNode already started".to_string(),
            })?;

        // UniFFI polls exported futures on the foreign executor. Run node startup
        // on Tokio's runtime thread so deep network handshakes do not use the
        // smaller Swift cooperative-executor stack.
        let actr_ref =
            run_on_tokio_runtime("runtime startup", async move { hyper.start().await }).await?;

        Ok(Arc::new(ActrRefWrapper {
            inner: actr_ref,
            front_event_router,
        }))
    }
}

/// Wrapper for `NetworkEventHandle` - network lifecycle callbacks.
#[derive(uniffi::Object)]
pub struct NetworkEventHandleWrapper {
    inner: NetworkEventHandle,
}

#[uniffi::export(async_runtime = "tokio")]
impl NetworkEventHandleWrapper {
    /// Handle a full network path change.
    pub async fn handle_network_path_changed(
        &self,
        snapshot: NetworkSnapshot,
    ) -> ActrResult<NetworkEventResult> {
        info!(
            api = "handle_network_path_changed",
            snapshot = ?snapshot,
            "network_event.ffi.event_received"
        );

        let result = self
            .inner
            .handle_network_path_changed(snapshot.into())
            .await
            .map_err(|e| {
                warn!(
                    api = "handle_network_path_changed",
                    error = %e,
                    "network_event.ffi.event_failed"
                );
                ActrError::Internal { msg: e }
            })?;
        let result = result.into();
        log_network_event_result("handle_network_path_changed", &result);
        Ok(result)
    }

    /// Handle an app lifecycle change.
    pub async fn handle_app_lifecycle_changed(
        &self,
        state: AppLifecycleState,
    ) -> ActrResult<NetworkEventResult> {
        info!(
            api = "handle_app_lifecycle_changed",
            state = ?state,
            "network_event.ffi.event_received"
        );

        let result = self
            .inner
            .handle_app_lifecycle_changed(state.into())
            .await
            .map_err(|e| {
                warn!(
                    api = "handle_app_lifecycle_changed",
                    error = %e,
                    "network_event.ffi.event_failed"
                );
                ActrError::Internal { msg: e }
            })?;
        let result = result.into();
        log_network_event_result("handle_app_lifecycle_changed", &result);
        Ok(result)
    }

    /// Cleanup all connections without reconnecting.
    pub async fn cleanup_connections(
        &self,
        reason: CleanupReason,
    ) -> ActrResult<NetworkEventResult> {
        info!(
            api = "cleanup_connections",
            reason = ?reason,
            "network_event.ffi.event_received"
        );

        let result = self
            .inner
            .cleanup_connections(reason.into())
            .await
            .map_err(|e| {
                warn!(
                    api = "cleanup_connections",
                    error = %e,
                    "network_event.ffi.event_failed"
                );
                ActrError::Internal { msg: e }
            })?;
        let result = result.into();
        log_network_event_result("cleanup_connections", &result);
        Ok(result)
    }

    /// Force cleanup and reconnect.
    pub async fn force_reconnect(&self, reason: ReconnectReason) -> ActrResult<NetworkEventResult> {
        info!(
            api = "force_reconnect",
            reason = ?reason,
            "network_event.ffi.event_received"
        );

        let result = self
            .inner
            .force_reconnect(reason.into())
            .await
            .map_err(|e| {
                warn!(
                    api = "force_reconnect",
                    error = %e,
                    "network_event.ffi.event_failed"
                );
                ActrError::Internal { msg: e }
            })?;
        let result = result.into();
        log_network_event_result("force_reconnect", &result);
        Ok(result)
    }
}

fn log_network_event_result(api: &'static str, result: &NetworkEventResult) {
    if result.success {
        info!(
            api,
            event = ?result.event,
            duration_ms = result.duration_ms,
            "network_event.ffi.event_completed"
        );
    } else {
        warn!(
            api,
            event = ?result.event,
            duration_ms = result.duration_ms,
            error = ?result.error,
            "network_event.ffi.event_completed"
        );
    }
}

/// Service business event delivered to a Realm Front.
#[derive(uniffi::Record, Clone, Debug, PartialEq, Eq)]
pub struct ServiceEventBridge {
    pub event: String,
    pub payload: Vec<u8>,
}

/// Host callback for authenticated, manifest-allowed Service events.
/// Synchronous so the host can snapshot subscription ownership before this
/// event crosses any executor or main-thread hop.
#[uniffi::export(callback_interface)]
pub trait ServiceEventListener: Send + Sync + 'static {
    fn on_event(&self, event: ServiceEventBridge);
}

struct FrontEventListenerAdapter {
    listener: Arc<dyn ServiceEventListener>,
}

impl actr_hyper::FrontEventListener for FrontEventListenerAdapter {
    fn on_event(&self, event: actr_hyper::FrontServiceEvent) {
        self.listener.on_event(ServiceEventBridge {
            event: event.event,
            payload: event.payload.to_vec(),
        });
    }
}

/// One Host-owned selection shared only by the runtime and Discovery for this tab.
#[derive(uniffi::Object)]
pub struct ActrTabTopology {
    inner: Arc<actr_hyper::topology::TabTopology>,
}

#[uniffi::export]
impl ActrTabTopology {
    #[uniffi::constructor]
    pub fn new(packages_json: String) -> ActrResult<Arc<Self>> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Package {
            reference: String,
            actr_type: String,
            dependencies: Vec<Dependency>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Dependency {
            target_package: String,
        }

        let invalid = || ActrError::InvalidArgument {
            msg: "Invalid application topology".into(),
        };
        let packages: Vec<Package> = serde_json::from_str(&packages_json).map_err(|_| invalid())?;
        let mut types = std::collections::HashMap::new();
        for package in &packages {
            let kind = actr_protocol::ActrType::from_program_identity(&package.actr_type)
                .map_err(|_| invalid())?;
            types.insert(&package.reference, kind);
        }
        let mut edges = Vec::new();
        for package in &packages {
            for dep in &package.dependencies {
                let target = types.get(&dep.target_package).ok_or_else(invalid)?;
                edges.push((types[&package.reference].clone(), target.clone()));
            }
        }
        Ok(Arc::new(Self {
            inner: Arc::new(actr_hyper::topology::TabTopology::new(edges)),
        }))
    }

    pub fn set_active_topology(&self, edges_json: String) -> ActrResult<()> {
        let edges = serde_json::from_str(&edges_json).map_err(|_| ActrError::InvalidArgument {
            msg: "Expected directed pairs of publisher/name".into(),
        })?;
        Ok(self.inner.select(edges)?)
    }

    pub fn active_edges(&self) -> String {
        serde_json::to_string(&self.inner.edges()).unwrap()
    }
}

/// Wrapper for a running actr reference.
#[derive(uniffi::Object)]
pub struct ActrRefWrapper {
    inner: ActrRef,
    front_event_router: Option<actr_hyper::FrontEventRouter>,
}

/// Verified data or a stable status code from a trusted Verifier request.
#[derive(Debug, Clone, uniffi::Record)]
pub struct VerifierResponse {
    pub value_json: Option<String>,
    pub unavailable_code: Option<String>,
}

impl VerifierResponse {
    fn from_result(
        value: Result<impl serde::Serialize, actr_hyper::verifier::VerifierError>,
    ) -> Self {
        match value {
            Ok(value) => match serde_json::to_string(&value) {
                Ok(json) => Self {
                    value_json: Some(json),
                    unavailable_code: None,
                },
                Err(_) => Self {
                    value_json: None,
                    unavailable_code: Some("ASSURANCE_INVALID".into()),
                },
            },
            Err(error) => Self {
                value_json: None,
                unavailable_code: Some(error.code().into()),
            },
        }
    }
}

/// Listener for per-peer WebRTC state updates.
#[uniffi::export(callback_interface)]
#[async_trait::async_trait]
pub trait RtcPeerStateListener: Send + Sync + 'static {
    /// Called with the peer's current state on subscribe (initial replay) and
    /// on every subsequent state revision.
    async fn on_state(&self, state: WebRtcPeerStateBridge);
}

/// A live WebRTC peer-status subscription. Dropping
/// it aborts the delivery task.
#[derive(uniffi::Object)]
pub struct RtcPeerStateSubscription {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for RtcPeerStateSubscription {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl ActrRefWrapper {
    pub fn bind_tab_topology(&self, topology: Arc<ActrTabTopology>) -> ActrResult<()> {
        Ok(self.inner.bind_tab_topology(topology.inner.clone())?)
    }

    /// Get the actr's ID.
    pub fn actr_id(&self) -> ActrId {
        self.inner.actr_id().clone().into()
    }

    /// Query and verify Application Assurance for the system discovery view.
    pub async fn get_application_assurance(
        &self,
        front_id: String,
        service_id: Option<String>,
        dependency_ids: Vec<String>,
    ) -> VerifierResponse {
        VerifierResponse::from_result(
            self.inner
                .application_assurance(&front_id, service_id, dependency_ids)
                .await,
        )
    }

    /// Query the signed current state that matches a previously verified digest.
    pub async fn get_actr_assurance_detail(
        &self,
        front_id: String,
        actr_id: String,
        expected_state_digest: String,
    ) -> VerifierResponse {
        VerifierResponse::from_result(
            self.inner
                .actr_assurance_detail(&front_id, &actr_id, &expected_state_digest)
                .await,
        )
    }

    /// Resolve a dependency alias to its declared `ActrType`.
    ///
    /// App-side convenience wrapper around `app_context().resolve_dependency(alias)`.
    /// Used by generated remote-route dispatch arms to resolve their declared
    /// dependency alias before route discovery.
    pub async fn resolve_dependency(&self, alias: String) -> ActrResult<crate::types::ActrType> {
        let ctx = self.inner.app_context().await;
        let actr_type = ctx
            .resolve_dependency(&alias)
            .await
            .map_err(crate::error::ActrError::from)?;
        Ok(actr_type.into())
    }

    /// Discover actrs of the specified type.
    pub async fn discover(&self, target_type: ActrType, count: u32) -> ActrResult<Vec<ActrId>> {
        let proto_type: actr_protocol::ActrType = target_type.into();
        info!(
            "discover: looking for {} (count={count})",
            proto_type.to_string_repr(),
        );

        match self
            .inner
            .discover_route_candidates(&proto_type, count as usize)
            .await
        {
            Ok(ids) => {
                info!("discover: found {} candidates", ids.len());
                for id in &ids {
                    debug!("candidate: {}", id.to_string_repr());
                }
                Ok(ids.into_iter().map(Into::into).collect())
            }
            Err(e) => {
                error!("discover failed: {}", e);
                Err(ActrError::from(e))
            }
        }
    }

    /// Read ACL-filtered candidates for an App Profile type from the host view.
    pub async fn discover_profile_candidates(
        &self,
        target_type: ActrType,
        count: u32,
    ) -> ActrResult<Vec<ActrId>> {
        self.inner
            .discover_profile_candidates(&target_type.into(), count)
            .await
            .map(|ids| ids.into_iter().map(Into::into).collect())
            .map_err(ActrError::from)
    }

    /// Attach to a peer Service over the verified Actr channel.
    pub async fn attach_actrium(
        &self,
        service: ActrId,
        params: ActriumAttachParams,
    ) -> ActrResult<Arc<ActrPeerSessionWrapper>> {
        actr_ref_attach_actrium(&self.inner, service, params).await
    }

    /// Discover the unique Service of the specified type in this Realm.
    /// Unlike `discover`, this rejects both zero and ambiguous candidates.
    pub async fn discover_service(&self, service_type: ActrType) -> ActrResult<ActrId> {
        let proto_type: actr_protocol::ActrType = service_type.into();
        self.inner
            .discover_service(&proto_type)
            .await
            .map(Into::into)
            .map_err(ActrError::from)
    }

    /// Discover Service instances with one signaling request, including an empty result.
    pub async fn discover_service_candidates(
        &self,
        service_type: ActrType,
        count: u32,
    ) -> ActrResult<Vec<ActrId>> {
        let proto_type: actr_protocol::ActrType = service_type.into();
        self.inner
            .app_context()
            .await
            .discover_service_candidates(&proto_type, count)
            .await
            .map(|ids| ids.into_iter().map(Into::into).collect())
            .map_err(ActrError::from)
    }

    /// Prepare a reliable RPC channel without invoking a business operation.
    pub async fn prepare_peer_rpc(&self, target: ActrId, timeout_ms: i64) -> ActrResult<()> {
        self.inner
            .prepare_peer_rpc(&target.into(), timeout_ms)
            .await
            .map_err(ActrError::from)
    }

    /// Trigger shutdown.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Wait for shutdown to complete.
    pub async fn wait_for_shutdown(&self) {
        self.inner.wait_for_shutdown().await;
    }

    /// Check if shutdown is already in progress.
    pub fn is_shutting_down(&self) -> bool {
        self.inner.is_shutting_down()
    }

    /// Query one peer's current WebRTC state. Returns `None`
    /// when the peer has no controller or RTC has not been initialized.
    pub async fn get_rtc_peer_status(&self, peer: ActrId) -> Option<WebRtcPeerStateBridge> {
        let peer: actr_protocol::ActrId = peer.into();
        self.inner.get_rtc_peer_status(&peer).await.map(Into::into)
    }

    /// List every current peer's WebRTC state; empty when no peers are registered.
    pub async fn list_rtc_peer_statuses(&self) -> Vec<WebRtcPeerStateBridge> {
        self.inner
            .list_rtc_peer_statuses()
            .await
            .into_iter()
            .map(Into::into)
            .collect()
    }

    /// Subscribe to one peer's WebRTC state changes. The
    /// listener immediately receives the current state (initial replay).
    /// Dropping the returned subscription stops delivery. Returns `None` when
    /// the peer has no controller or RTC has not been initialized.
    pub async fn subscribe_rtc_peer_status(
        &self,
        peer: ActrId,
        listener: Box<dyn RtcPeerStateListener>,
    ) -> Option<Arc<RtcPeerStateSubscription>> {
        let peer: actr_protocol::ActrId = peer.into();
        let mut rx = self.inner.subscribe_rtc_peer_status(&peer).await?;
        let listener: Arc<dyn RtcPeerStateListener> = Arc::from(listener);
        let task = tokio::spawn(async move {
            // Initial replay: deliver the current state immediately.
            // Bind before the await so the watch guard is not held across
            // it (the borrow guard is not Send).
            let initial: WebRtcPeerStateBridge = rx.borrow().clone().into();
            listener.on_state(initial).await;
            loop {
                if rx.changed().await.is_err() {
                    break;
                }
                let state: WebRtcPeerStateBridge = rx.borrow_and_update().clone().into();
                listener.on_state(state).await;
            }
        });
        Some(Arc::new(RtcPeerStateSubscription { task }))
    }

    /// Select the discovered Service allowed to publish business events to a
    /// Realm Front. Pass `None` when the last event subscription is removed.
    pub fn set_service_event_peer(&self, peer: Option<ActrId>) -> ActrResult<()> {
        let router =
            self.front_event_router
                .as_ref()
                .ok_or_else(|| ActrError::InvalidArgument {
                    msg: "This actr was not created with a Front event router".into(),
                })?;
        router.set_service(peer.map(Into::into));
        Ok(())
    }

    /// Call the local guest workload via RPC.
    pub async fn call(
        &self,
        route_key: String,
        payload_type: PayloadType,
        request_payload: Vec<u8>,
        timeout_ms: i64,
    ) -> ActrResult<Vec<u8>> {
        let proto_payload_type: actr_protocol::PayloadType = payload_type.into();
        let ctx = self.inner.app_context().await;

        let response_bytes = ctx
            .call_raw(
                &Dest::Workload,
                route_key,
                proto_payload_type,
                Bytes::from(request_payload),
                timeout_ms,
            )
            .await?;

        tracing::info!(response_bytes = response_bytes.len(), "ffi.call.completed");
        Ok(response_bytes.to_vec())
    }

    /// Call a discovered remote actr using this node's authenticated identity.
    pub async fn call_peer(
        &self,
        target: ActrId,
        route_key: String,
        request_payload: Vec<u8>,
        timeout_ms: i64,
    ) -> ActrResult<Vec<u8>> {
        let response = self
            .inner
            .app_context()
            .await
            .call_raw(
                &Dest::Peer(target.into()),
                route_key,
                actr_protocol::PayloadType::RpcReliable,
                Bytes::from(request_payload),
                timeout_ms,
            )
            .await?;
        Ok(response.to_vec())
    }

    /// Send a DataChunk to a discovered remote actr.
    pub async fn send_data_chunk(
        &self,
        target: ActrId,
        chunk: crate::types::DataChunk,
        payload_type: PayloadType,
    ) -> ActrResult<()> {
        self.inner
            .app_context()
            .await
            .send_data_chunk(
                &Dest::Peer(target.into()),
                chunk.into(),
                payload_type.into(),
            )
            .await?;
        Ok(())
    }

    /// Register a DataChunk callback for a stream ID.
    pub async fn register_stream(
        &self,
        stream_id: String,
        callback: Box<dyn crate::context::DataChunkCallback>,
    ) -> ActrResult<()> {
        self.inner
            .app_context()
            .await
            .register_stream(
                stream_id,
                crate::context::bridge_data_chunk_callback(callback),
            )
            .await?;
        Ok(())
    }

    /// Register a Host-owned reply stream for one authenticated Realm Service.
    pub async fn register_service_stream(
        &self,
        stream_id: String,
        service: ActrId,
        callback: Box<dyn crate::context::ServiceReplyStreamCallback>,
    ) -> ActrResult<()> {
        let chunks: Arc<dyn crate::context::ServiceReplyStreamCallback> = Arc::from(callback);
        let failure = Arc::clone(&chunks);
        self.inner.app_context().await.register_peer_stream(
            stream_id,
            service.into(),
            move |chunk, sender| {
                let chunks = Arc::clone(&chunks);
                Box::pin(async move {
                    chunks
                        .on_stream(chunk.into(), sender.into())
                        .await
                        .map_err(actr_protocol::ActrError::from)
                })
            },
            move || {
                let failure = Arc::clone(&failure);
                Box::pin(async move { failure.on_history_full().await })
            },
        )?;
        Ok(())
    }

    /// Release a Host-owned Service reply registration.
    pub async fn unregister_service_stream(&self, stream_id: String) -> ActrResult<()> {
        self.inner
            .app_context()
            .await
            .unregister_peer_stream(&stream_id)?;
        Ok(())
    }

    /// Unregister a DataChunk callback for a stream ID.
    pub async fn unregister_stream(&self, stream_id: String) -> ActrResult<()> {
        self.inner.unregister_stream(&stream_id).await?;
        Ok(())
    }

    /// Send a one-way message to the local guest workload.
    pub async fn tell(
        &self,
        route_key: String,
        payload_type: PayloadType,
        message_payload: Vec<u8>,
    ) -> ActrResult<()> {
        let proto_payload_type: actr_protocol::PayloadType = payload_type.into();
        let ctx = self.inner.app_context().await;

        ctx.tell_raw(
            &Dest::Workload,
            route_key,
            proto_payload_type,
            Bytes::from(message_payload),
        )
        .await?;

        Ok(())
    }
}

#[cfg(test)]
impl ActrRefWrapper {
    pub(crate) async fn app_context_for_test(&self) -> actr_hyper::context::RuntimeContext {
        self.inner.app_context().await
    }
}

async fn load_linked_init(
    config_path: &str,
    actr_type: &actr_protocol::ActrType,
) -> ActrResult<Node<actr_hyper::Init>> {
    // The Swift/Kotlin public APIs document `manifest.toml` as a valid
    // `config_path` for linked runtimes (dependency aliases are resolved from
    // it), so a manifest must not be parsed as node config. Load it as a
    // manifest, verify its identity matches the requested actr type, and
    // resolve the real node config from the manifest's config dir.
    let path = std::path::Path::new(config_path);
    let init = if path.file_name().is_some_and(|name| name == "manifest.toml") {
        let manifest = actr_config::ConfigParser::from_manifest_file(path).map_err(|error| {
            ActrError::Config {
                msg: format!("Failed to load linked manifest `{config_path}`: {error}"),
            }
        })?;
        if manifest.package.actr_type != *actr_type {
            return Err(ActrError::Config {
                msg: format!(
                    "Linked manifest identity {} does not match requested actr type {}",
                    manifest.package.actr_type.to_string_repr(),
                    actr_type.to_string_repr()
                ),
            });
        }
        let runtime_path = manifest.config_dir.join("actr.toml");
        Node::from_config_with_manifest(&runtime_path, manifest).await
    } else {
        Node::from_config_file(config_path).await
    }
    .map_err(|e| {
        error!("Failed to load runtime config: {}", e);
        ActrError::Config {
            msg: format!("Failed to load runtime config `{}`: {}", config_path, e),
        }
    })?;
    crate::logger::init_observability(init.runtime_config().observability.clone());
    info!(config_path = %config_path, "Creating linked runtime wrapper");
    Ok(init)
}

async fn new_from_front_inner(
    config_path: String,
    front_archive: Vec<u8>,
    service_type: ActrType,
    membership: Arc<crate::RealmMembership>,
    actr_key_namespace: Option<String>,
    event_router: Option<actr_hyper::FrontEventRouter>,
) -> ActrResult<Arc<ActrNode>> {
    run_on_tokio_runtime("Front membership bootstrap", async move {
        // Keep the spawned task small enough to transfer from Swift's executor.
        let init = Box::pin(Node::from_config_file(&config_path))
            .await
            .map_err(|e| ActrError::Config { msg: e.to_string() })?;
        crate::logger::init_observability(init.runtime_config().observability.clone());
        let attached = Box::pin(init.attach_front_with_events(
            &WorkloadPackage::new(front_archive),
            &service_type.into(),
            event_router.clone(),
        ))
        .await
        .map_err(|e| ActrError::Config { msg: e.to_string() })?;
        Box::pin(register_linked_node_with_router(
            membership.bind(attached)?,
            actr_key_namespace,
            event_router,
        ))
        .await
    })
    .await
}

async fn register_linked_node(
    attached: Node<actr_hyper::Attached>,
    actr_key_namespace: Option<String>,
) -> ActrResult<Arc<ActrNode>> {
    register_linked_node_with_router(attached, actr_key_namespace, None).await
}

async fn register_linked_node_with_router(
    mut attached: Node<actr_hyper::Attached>,
    actr_key_namespace: Option<String>,
    front_event_router: Option<actr_hyper::FrontEventRouter>,
) -> ActrResult<Arc<ActrNode>> {
    if let Some(namespace) = actr_key_namespace {
        attached =
            attached
                .with_actr_key_namespace(namespace)
                .map_err(|e| ActrError::Internal {
                    msg: format!("Failed to set Actr key namespace: {e}"),
                })?;
    }
    let issuer_endpoint = attached.issuer_endpoint().to_string();
    let registered = attached.register(&issuer_endpoint).await.map_err(|e| {
        error!("Issuer registration failed: {}", e);
        ActrError::Internal {
            msg: format!("Issuer registration failed: {e}"),
        }
    })?;

    Ok(Arc::new(ActrNode {
        inner: Mutex::new(Some(registered)),
        network_event_handle: Mutex::new(None),
        front_event_router,
    }))
}

#[test]
fn topology_uses_profile_dependencies_and_rejects_non_edges_atomically() {
    let tab = ActrTabTopology::new(r#"[
        {"reference":"a","actrType":"example.com/A@1.0.0","dependencies":[{"alias":"service","targetPackage":"b"}]},
        {"reference":"b","actrType":"example.com/B@2.0.0","dependencies":[{"alias":"search","targetPackage":"c"}]},
        {"reference":"c","actrType":"example.com/C@1.0.0","dependencies":[]}
    ]"#.into()).unwrap();
    assert_eq!(
        tab.active_edges(),
        r#"[["example.com/A","example.com/B"],["example.com/B","example.com/C"]]"#
    );
    tab.set_active_topology("[]".into()).unwrap();
    assert!(
        tab.set_active_topology(r#"[["example.com/A","example.com/C"]]"#.into())
            .is_err()
    );
    assert_eq!(tab.active_edges(), "[]");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::ContextBridge;
    use crate::workload::{ErrorEventBridge, RpcEnvelopeBridge, WorkloadLifecycleBridge};
    use actr_mock_loran::MockLoranServer;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    #[derive(Default)]
    struct TestLifecycleBridge {
        starts: AtomicUsize,
    }

    struct TestDataChunkCallback;

    #[async_trait::async_trait]
    impl crate::context::DataChunkCallback for TestDataChunkCallback {
        async fn on_stream(
            &self,
            _chunk: crate::types::DataChunk,
            _sender: ActrId,
        ) -> ActrResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl WorkloadLifecycleBridge for TestLifecycleBridge {
        async fn on_start(&self, _ctx: Arc<ContextBridge>) -> ActrResult<()> {
            self.starts.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn on_ready(&self, _ctx: Arc<ContextBridge>) -> ActrResult<()> {
            Ok(())
        }

        async fn on_stop(&self, _ctx: Arc<ContextBridge>) -> ActrResult<()> {
            Ok(())
        }

        async fn on_error(
            &self,
            _ctx: Arc<ContextBridge>,
            _event: ErrorEventBridge,
        ) -> ActrResult<()> {
            Ok(())
        }

        async fn dispatch(
            &self,
            _ctx: Arc<ContextBridge>,
            _envelope: RpcEnvelopeBridge,
        ) -> ActrResult<Vec<u8>> {
            Ok(Vec::new())
        }
    }

    fn consumed_node_wrapper_for_test() -> Arc<ActrNode> {
        Arc::new(ActrNode {
            inner: Mutex::new(None),
            network_event_handle: Mutex::new(None),
            front_event_router: None,
        })
    }

    fn write_test_config(dir: &std::path::Path, server: &MockLoranServer) -> std::path::PathBuf {
        let config_path = dir.join("actr.toml");
        let data_dir = dir.display().to_string().replace('\\', "/");
        std::fs::write(
            &config_path,
            format!(
                "edition = 1\n\
                 [signaling]\n\
                 url = \"{}\"\n\
                 [issuer_endpoint]\n\
                 url = \"{}/issuer\"\n\
                 [deployment]\n\
                 realm = \"test@example.com\"\n\
                 [hyper]\n\
                 data_dir = \"{}\"\n\
                 [hyper.trust]\n\
                 kind = \"dev_only\"\n",
                server.ws_url(),
                server.http_url(),
                data_dir,
            ),
        )
        .expect("write actr.toml");
        config_path
    }

    fn write_test_manifest(dir: &std::path::Path) -> std::path::PathBuf {
        let manifest_path = dir.join("manifest.toml");
        std::fs::write(
            &manifest_path,
            r#"edition = 1

[package]
name = "LinkedProbe"
publisher = "acme"
version = "0.1.0"

[dependencies]
echo = { actr_type = "acme/EchoService@1.0.0" }
"#,
        )
        .expect("write manifest.toml");
        manifest_path
    }

    #[tokio::test]
    async fn linked_manifest_constructor_enforces_manifest_identity() {
        let mut server = MockLoranServer::start()
            .await
            .expect("mock loran server should start");
        let temp = tempdir().expect("temp dir");
        write_test_config(temp.path(), &server);
        let manifest_path = write_test_manifest(temp.path());
        let manifest_type = actr_protocol::ActrType::from_string_repr("acme/LinkedProbe@0.1.0")
            .expect("manifest actr type");

        let init = load_linked_init(manifest_path.to_str().unwrap(), &manifest_type)
            .await
            .expect("load manifest-backed linked node");
        assert_eq!(init.runtime_config().actr_type(), &manifest_type);

        let workload = DynamicWorkload::new(
            Box::new(TestLifecycleBridge::default()),
            None,
            None,
            None,
            None,
            None,
        );
        let attached = init
            .with_actr_type(manifest_type.clone())
            .link(workload.as_ref().clone())
            .await
            .expect("link manifest-backed workload");
        let node = register_linked_node(attached, None)
            .await
            .expect("register manifest-backed linked node");
        let actr_ref = node
            .start()
            .await
            .expect("start manifest-backed linked node");
        let resolved = actr_ref
            .resolve_dependency("echo".to_string())
            .await
            .expect("resolve dependency supplied by linked manifest");
        assert_eq!(
            resolved,
            crate::types::ActrType {
                publisher: "acme".to_string(),
                name: "EchoService".to_string(),
                version: "1.0.0".to_string(),
            }
        );
        let candidates = actr_ref
            .discover_service_candidates(resolved, 64)
            .await
            .expect("a Service with no live instances returns an empty candidate list");
        assert!(candidates.is_empty());

        let wrong_type = actr_protocol::ActrType::from_string_repr("other/Override@9.9.9").unwrap();
        let error = match load_linked_init(manifest_path.to_str().unwrap(), &wrong_type).await {
            Ok(_) => panic!("mismatching linked identity should fail"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("does not match requested actr type")
        );
        server.shutdown().await;
    }

    async fn linked_node_for_test(config_path: &std::path::Path) -> ActrResult<Arc<ActrNode>> {
        let workload = DynamicWorkload::new(
            Box::new(TestLifecycleBridge::default()),
            None,
            None,
            None,
            None,
            None,
        );

        ActrNode::new_from_linked_workload(
            config_path.display().to_string(),
            ActrType {
                publisher: "acme".to_string(),
                name: "RuntimeNetworkEventProbe".to_string(),
                version: "0.1.0".to_string(),
            },
            workload,
            None,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn event_only_actrium_peer_starts_with_empty_routes() {
        let mut server = MockLoranServer::start()
            .await
            .expect("mock loran server should start");
        let temp = tempdir().expect("temp dir");
        let config_path = write_test_config(temp.path(), &server);
        let node = linked_node_for_test(&config_path)
            .await
            .expect("linked workload node should be created");
        let mut config = crate::session::tests::service_config_for_test();
        config.service_actr_id.clear();
        config.program_capabilities = vec!["service".into()];
        config.routes.clear();

        node.clone()
            .with_actrium_service(config, ActriumServicePolicies::allow_all())
            .expect("an event-only peer accepts an empty deny-all RPC table");
        let actr_ref = node
            .start()
            .await
            .expect("the event-only peer starts with subscriptions and no business RPCs");
        actr_ref.shutdown();
        actr_ref.wait_for_shutdown().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalid_actrium_service_config_allows_a_corrected_retry() {
        let mut server = MockLoranServer::start()
            .await
            .expect("mock loran server should start");
        let temp = tempdir().expect("temp dir");
        let config_path = write_test_config(temp.path(), &server);
        let node = linked_node_for_test(&config_path)
            .await
            .expect("linked workload node should be created");
        let mut config = crate::session::tests::service_config_for_test();
        // Hosts cannot read the pre-start Node identity through FFI. An empty
        // Service ActrId therefore selects the registered Node's own identity.
        config.service_actr_id.clear();
        config.package_digest.clear();

        let error = match node
            .clone()
            .with_actrium_service(config.clone(), ActriumServicePolicies::allow_all())
        {
            Ok(_) => panic!("an invalid package digest must be rejected"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("invalid service config"),
            "unexpected validation error: {error}"
        );

        config.package_digest = crate::session::tests::service_config_for_test().package_digest;
        node.clone()
            .with_actrium_service(config, ActriumServicePolicies::allow_all())
            .expect("the same node accepts a corrected config");
        let actr_ref = node
            .start()
            .await
            .expect("a failed first attempt must not consume the node");
        actr_ref.shutdown();
        actr_ref.wait_for_shutdown().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn start_after_node_consumed_fails_fast() {
        let node = consumed_node_wrapper_for_test();

        let err = match node.start().await {
            Ok(_) => panic!("second start should fail"),
            Err(err) => err,
        };
        match err {
            ActrError::Internal { msg } => {
                assert!(
                    msg.contains("already started"),
                    "unexpected start error: {msg}"
                );
            }
            other => panic!("unexpected start error variant: {other:?}"),
        }
    }

    #[test]
    fn create_network_event_handle_after_node_consumed_fails_fast() {
        let node = consumed_node_wrapper_for_test();

        let err = match node.create_network_event_handle() {
            Ok(_) => panic!("old node should not create a new network event handle"),
            Err(err) => err,
        };
        match err {
            ActrError::Internal { msg } => {
                assert!(
                    msg.contains("no longer available"),
                    "unexpected handle error: {msg}"
                );
            }
            other => panic!("unexpected handle error variant: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_create_network_event_handle_and_start_is_bounded() {
        let mut server = MockLoranServer::start()
            .await
            .expect("mock loran server should start");
        let temp = tempdir().expect("temp dir");
        let config_path = write_test_config(temp.path(), &server);
        let node = linked_node_for_test(&config_path)
            .await
            .expect("linked workload node should be created");

        let create_node = node.clone();
        let create_task =
            tokio::task::spawn_blocking(move || create_node.create_network_event_handle());
        let start_task = tokio::spawn(node.clone().start());

        let (create_result, start_result) =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(create_task, start_task)
            })
            .await
            .expect("concurrent create/start should not hang");

        let create_result = create_result.expect("create task should not panic");
        let actr_ref = start_result
            .expect("start task should not panic")
            .expect("start should succeed");

        match create_result {
            Ok(_) => {}
            Err(ActrError::Internal { msg }) => {
                assert!(
                    msg.contains("no longer available"),
                    "unexpected create/start race error: {msg}"
                );
            }
            Err(other) => panic!("unexpected create/start race error: {other:?}"),
        }

        actr_ref.shutdown();
        actr_ref.wait_for_shutdown().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeated_create_network_event_handle_reuses_channel_with_fresh_incarnations() {
        let mut server = MockLoranServer::start()
            .await
            .expect("mock loran server should start");
        let temp = tempdir().expect("temp dir");
        let config_path = write_test_config(temp.path(), &server);
        let node = linked_node_for_test(&config_path)
            .await
            .expect("linked workload node should be created");

        let mut create_tasks = Vec::new();
        for _ in 0..8 {
            let node = node.clone();
            create_tasks.push(tokio::task::spawn_blocking(move || {
                node.create_network_event_handle()
            }));
        }

        let mut handles = Vec::new();
        for task in create_tasks {
            handles.push(
                task.await
                    .expect("create task should not panic")
                    .expect("repeated create should reuse cached handle"),
            );
        }
        let incarnation_epochs = handles
            .iter()
            .map(|handle| handle.inner.source_epoch())
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(
            incarnation_epochs.len(),
            handles.len(),
            "every FFI monitor attachment must receive a fresh source epoch"
        );

        let actr_ref = node
            .start()
            .await
            .expect("node should start after handle reuse");

        let mut event_tasks = Vec::new();
        for (idx, handle) in handles.into_iter().enumerate() {
            event_tasks.push(tokio::spawn(async move {
                handle
                    .handle_network_path_changed(NetworkSnapshot {
                        sequence: idx as u64 + 1,
                        availability: crate::types::NetworkAvailability::Available,
                        transport: crate::types::NetworkTransportFlags {
                            wifi: true,
                            cellular: false,
                            ethernet: false,
                            vpn: false,
                            other: false,
                        },
                        is_expensive: false,
                        is_constrained: false,
                    })
                    .await
            }));
        }

        for task in event_tasks {
            let result = task
                .await
                .expect("event task should not panic")
                .expect("cached handle event should complete after start");
            assert!(result.success, "event failed: {:?}", result.error);
        }

        actr_ref.shutdown();
        actr_ref.wait_for_shutdown().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actr_ref_stream_methods_delegate_to_runtime_context() {
        let mut server = MockLoranServer::start()
            .await
            .expect("mock loran server should start");
        let temp = tempdir().expect("temp dir");
        let config_path = write_test_config(temp.path(), &server);
        let node = linked_node_for_test(&config_path)
            .await
            .expect("linked workload node should be created");
        let actr_ref = node.start().await.expect("node should start");
        let target = actr_ref.actr_id();

        actr_ref
            .register_stream("ffi-result".to_string(), Box::new(TestDataChunkCallback))
            .await
            .expect("register_stream should delegate to the runtime registry");
        actr_ref
            .unregister_stream("ffi-result".to_string())
            .await
            .expect("unregister_stream should delegate to the runtime registry");
        actr_ref
            .unregister_stream("ffi-result".to_string())
            .await
            .expect("unregister_stream should preserve idempotent registry semantics");

        actr_ref.shutdown();
        actr_ref.wait_for_shutdown().await;
        let chunk = crate::types::DataChunk {
            stream_id: "ffi-upload".to_string(),
            sequence: 1,
            payload: b"chunk".to_vec(),
            metadata: Vec::new(),
            timestamp_ms: None,
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            actr_ref.send_data_chunk(target, chunk, PayloadType::StreamReliable),
        )
        .await
        .expect("send_data_chunk should not hang after shutdown");
        assert!(
            result.is_err(),
            "send_data_chunk should propagate runtime transport errors"
        );
        server.shutdown().await;
    }
}
