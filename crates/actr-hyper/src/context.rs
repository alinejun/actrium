//! Runtime Context Implementation
//!
//! Implements the Context trait defined in actr-framework.

use crate::inbound::{DataChunkRegistry, MediaFrameRegistry};
use crate::lifecycle::session_state::{SessionPhase, SessionState};
use crate::outbound::Gate;
use crate::request_scope::RequestScope;
use crate::service_lookup::{SERVICE_CANDIDATE_COUNT, select_service};
use crate::wire::webrtc::SignalingClient;
#[cfg(feature = "opentelemetry")]
use crate::wire::webrtc::trace::inject_span_context_to_rpc;
use actr_config::lock::LockFile;
use actr_framework::{
    Bytes, Context, DataChunk, Dest, MaybeSendBoxFuture, MaybeSendSync, MediaSample,
};
use actr_protocol::{
    AIdCredential, ActrError, ActrId, ActrResult, ActrType, ConnectionNotReadyInfo, Direction,
    PayloadType, RouteCandidatesRequest, RpcEnvelope, RpcRequest, route_candidates_request,
};
use async_trait::async_trait;
use futures_util::future::BoxFuture;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

/// RuntimeContext - Runtime's implementation of Context trait
///
/// # Design Features
///
/// - **Zero vtable**: internally uses Gate enum dispatch (not dyn)
/// - **Smart routing**: automatically selects Host or Peer based on Dest
/// - **Full implementation**: contains complete call/tell logic (encode, send, decode)
/// - **Type safety**: generic methods provide compile-time type checking
///
/// # Performance
///
/// - Gate is an enum, uses static dispatch
/// - Compiler can fully inline the entire call chain
/// - Zero virtual function call overhead
#[derive(Clone)]
pub struct RuntimeContext {
    pub(crate) topology: Option<Arc<crate::topology::Graph>>,
    pub(crate) topology_request: bool,
    self_id: ActrId,
    caller_id: Option<ActrId>,
    request_id: String,
    inproc_gate: Gate,          // Shell/Local calls - immediately available
    outproc_gate: Option<Gate>, // Remote Actr calls - lazily initialized
    data_chunk_registry: Arc<DataChunkRegistry>, // DataChunk callback registry
    media_frame_registry: Arc<MediaFrameRegistry>, // MediaTrack callback registry
    signaling_client: Arc<dyn SignalingClient>,
    credential: AIdCredential,
    actr_lock: Option<Arc<LockFile>>, // packaged manifest.lock.toml for fingerprint lookups
    /// `alias -> ActrType` map built once from the runtime's dependency source.
    /// Package workloads use their authenticated lock; linked workloads use
    /// their dynamic manifest. Every context shares this map by `Arc`.
    alias_map: Arc<HashMap<String, ActrType>>,
    /// Strict service fingerprints keyed by complete dependency ActrType.
    dependency_fingerprints: Arc<HashMap<ActrType, String>>,
    /// Session state handle — when set, outbound sends dynamically read the
    /// current credential from the snapshot (soft renew propagates automatically).
    /// `None` during transition; will become required.
    pub(crate) session_state: Option<SessionState>,
    /// Generation captured at context creation time. After a hard rebind,
    /// outbound sends from old-generation contexts return `ConnectionNotReady`.
    pub(crate) context_generation: u64,

    /// Reply-delivery handle for `ReplyMode::Explicit` methods (RFC-0323).
    ///
    /// `None` for RETURN routes (the vast majority) and for contexts that do
    /// not host EXPLICIT dispatch. Set per-request by `admit_incoming` when
    /// `reply_mode_for_route` returns `Explicit`. The generated EXPLICIT
    /// dispatch arm reads this via [`Context::reply_deliver`]; if `None` it
    /// fails the dispatch with `Internal` (reject-don't-degrade).
    reply_deliver: Option<Arc<dyn actr_framework::Deliver>>,

    /// Whether the caller is waiting for a RESPONSE (`call`) or not (`tell`).
    /// Set per-request from the inbound envelope direction. Used by the
    /// EXPLICIT dispatch arm to build the `Reply<T>` with the right
    /// `emit_response` flag.
    expects_response: bool,

    /// Caller deadline for an EXPLICIT reply (RFC-0323): arrival time plus
    /// `envelope.timeout_ms`. `None` for a TELL or a route with no timeout.
    /// Set per-request by `admit_incoming` alongside `reply_deliver`; read
    /// by the generated EXPLICIT dispatch arm via [`Context::reply_deadline`].
    reply_deadline: Option<actr_framework::ReplyDeadline>,

    /// Set only by a generated EXPLICIT dispatch arm before it hands a reply
    /// handle to user code. The host uses this to distinguish a deferred reply
    /// from a valid zero-byte dispatch return.
    reply_claimed: Option<Arc<AtomicBool>>,

    /// Per-request cancellation scope (#390). `None` on shell contexts (a
    /// `call_raw` from them starts a root scope) and on scopes inbound from
    /// peers; set from a claimed handoff marker for locally dispatched
    /// guest work, whose nested calls then derive child scopes.
    pub(crate) scope: Option<Arc<crate::request_scope::RequestScope>>,
}

impl RuntimeContext {
    /// Create a new `RuntimeContext`.
    ///
    /// # Parameters
    ///
    /// - `self_id`: ID of the current actr
    /// - `caller_id`: optional caller actr ID
    /// - `request_id`: unique ID for the current request
    /// - `inproc_gate`: in-process gate, immediately available
    /// - `outproc_gate`: cross-process gate, possibly `None` until WebRTC initialization completes
    /// - `data_chunk_registry`: callback registry for `DataChunk`
    /// - `media_frame_registry`: callback registry for `MediaTrack`
    /// - `signaling_client`: signaling client used for route discovery
    /// - `credential`: credentials used when calling signaling interfaces
    /// - `actr_lock`: shared packaged `manifest.lock.toml` used for fingerprint lookup (wrapped in `Arc` so context clones stay cheap)
    #[cfg(any(test, feature = "test-utils"))]
    #[allow(clippy::too_many_arguments)] // Internal API - all parameters are required
    pub(crate) fn new(
        self_id: ActrId,
        caller_id: Option<ActrId>,
        request_id: String,
        inproc_gate: Gate,
        outproc_gate: Option<Gate>,
        data_chunk_registry: Arc<DataChunkRegistry>,
        media_frame_registry: Arc<MediaFrameRegistry>,
        signaling_client: Arc<dyn SignalingClient>,
        credential: AIdCredential,
        actr_lock: Option<Arc<LockFile>>,
        session_state: Option<SessionState>,
        context_generation: u64,
    ) -> Self {
        let alias_map = Arc::new(
            actr_lock
                .as_deref()
                .map(build_alias_map)
                .unwrap_or_default(),
        );
        let dependency_fingerprints = Arc::new(
            actr_lock
                .as_deref()
                .map(build_dependency_fingerprints)
                .unwrap_or_default(),
        );
        Self::new_with_alias_map(
            self_id,
            caller_id,
            request_id,
            inproc_gate,
            outproc_gate,
            data_chunk_registry,
            media_frame_registry,
            signaling_client,
            credential,
            actr_lock,
            alias_map,
            dependency_fingerprints,
            session_state,
            context_generation,
        )
    }

    /// Create a context with the dependency map already materialized by the
    /// owning node.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_alias_map(
        self_id: ActrId,
        caller_id: Option<ActrId>,
        request_id: String,
        inproc_gate: Gate,
        outproc_gate: Option<Gate>,
        data_chunk_registry: Arc<DataChunkRegistry>,
        media_frame_registry: Arc<MediaFrameRegistry>,
        signaling_client: Arc<dyn SignalingClient>,
        credential: AIdCredential,
        actr_lock: Option<Arc<LockFile>>,
        alias_map: Arc<HashMap<String, ActrType>>,
        dependency_fingerprints: Arc<HashMap<ActrType, String>>,
        session_state: Option<SessionState>,
        context_generation: u64,
    ) -> Self {
        Self {
            topology: None,
            topology_request: false,
            self_id,
            caller_id,
            request_id,
            inproc_gate,
            outproc_gate,
            data_chunk_registry,
            media_frame_registry,
            signaling_client,
            credential,
            actr_lock,
            alias_map,
            dependency_fingerprints,
            session_state,
            context_generation,
            reply_deliver: None,
            expects_response: true,
            reply_deadline: None,
            reply_claimed: None,
            scope: None,
        }
    }

    /// Register an exclusive callback for a Host-owned Service reply stream.
    ///
    /// A fragmented sequence history can exhaust the replay budget. The
    /// failure callback is then called once and delivery stops for this registration.
    pub fn register_peer_stream<F, G>(
        &self,
        stream_id: String,
        peer: ActrId,
        callback: F,
        on_history_full: G,
    ) -> ActrResult<()>
    where
        F: Fn(DataChunk, ActrId) -> MaybeSendBoxFuture<'static, ActrResult<()>>
            + MaybeSendSync
            + 'static,
        G: Fn() -> MaybeSendBoxFuture<'static, ()> + MaybeSendSync + 'static,
    {
        self.data_chunk_registry.register_peer_stream(
            stream_id,
            peer,
            Arc::new(callback),
            Some(Arc::new(on_history_full)),
        )
    }

    /// Release a Host-owned reply callback and invalidate its queued frames.
    pub fn unregister_peer_stream(&self, stream_id: &str) -> ActrResult<()> {
        self.data_chunk_registry.unregister_reply_stream(stream_id)
    }

    /// Attach a claimed request scope (#390). Called by workload intake
    /// before dispatch so nested guest calls inherit root cancellation and
    /// the absolute deadline.
    pub(crate) fn with_scope(mut self, scope: Arc<crate::request_scope::RequestScope>) -> Self {
        self.scope = Some(scope);
        self
    }

    /// Set the reply-delivery handle, `expects_response` flag, and caller
    /// deadline for an `ReplyMode::Explicit` route (RFC-0323). Called by
    /// `admit_incoming` before the dispatch continuation runs so the
    /// generated EXPLICIT arm can read them off the context.
    pub(crate) fn set_explicit_reply(
        &mut self,
        deliver: Arc<dyn actr_framework::Deliver>,
        expects_response: bool,
        reply_deadline: Option<actr_framework::ReplyDeadline>,
        reply_claimed: Arc<AtomicBool>,
    ) {
        self.reply_deliver = Some(deliver);
        self.expects_response = expects_response;
        self.reply_deadline = reply_deadline;
        self.reply_claimed = Some(reply_claimed);
    }

    pub(crate) fn without_explicit_reply(mut self) -> Self {
        self.reply_deliver = None;
        self.reply_deadline = None;
        self.reply_claimed = None;
        self.expects_response = true;
        self
    }

    /// Mark this inbound invocation as intentionally deferred. This is used
    /// by foreign generated EXPLICIT dispatchers before user code receives a
    /// movable reply handle.
    pub fn claim_reply(&self) -> bool {
        let Some(claimed) = &self.reply_claimed else {
            return false;
        };
        claimed.store(true, Ordering::Release);
        true
    }

    #[cfg(any(feature = "wasm-engine", feature = "dynclib-engine"))]
    pub(crate) fn reply_claimed_marker(&self) -> Option<Arc<AtomicBool>> {
        self.reply_claimed.clone()
    }

    #[cfg(feature = "wasm-engine")]
    pub(crate) fn wasm_reply_deadline(&self) -> Option<tokio::time::Instant> {
        let deadline = self.reply_deadline?;
        if let Some(scope) = &self.scope {
            return Some(scope.deadline());
        }
        let now = tokio::time::Instant::now();
        Some(now + crate::lifecycle::dedup::remaining_reply_budget(deadline))
    }

    #[cfg(test)]
    pub(crate) fn data_chunk_registry_for_test(&self) -> Arc<DataChunkRegistry> {
        self.data_chunk_registry.clone()
    }

    /// Read-only test handle to the `alias -> ActrType` map.
    #[cfg(test)]
    pub(crate) fn alias_map(&self) -> &HashMap<String, ActrType> {
        &self.alias_map
    }

    #[cfg(test)]
    pub(crate) fn alias_map_for_test(&self) -> Arc<HashMap<String, ActrType>> {
        self.alias_map.clone()
    }

    pub(crate) fn invocation_graph(&self) -> Option<crate::topology::InvocationScope> {
        self.data_chunk_registry
            .topology
            .invocation(self.topology.clone())
    }

    /// Resolve the topology snapshot carried by this context for an attached
    /// peer session belonging to the same node.
    pub(crate) fn session_graph_for(
        &self,
        target: &Arc<crate::topology::Topology>,
    ) -> ActrResult<Option<Arc<crate::topology::Graph>>> {
        if !Arc::ptr_eq(&self.data_chunk_registry.topology, target) {
            return target.resolve_session_graph();
        }
        match self.data_chunk_registry.topology.scoped() {
            Some(graph) => Ok(graph),
            None => {
                if let Some(graph) = self.topology.clone() {
                    return Ok(Some(graph));
                }
                if let Some(graph) = target.current() {
                    return Ok(Some(graph));
                }
                if self.caller_id.is_some() || !target.is_constrained() {
                    return Ok(None);
                }
                Err(crate::topology::denied())
            }
        }
    }

    // Package callbacks send their host ABI closure through the runner queue.
    // Capture the worker's pinned graph here, before leaving its task scope.
    pub(crate) fn stream_callback_context(&self) -> Self {
        let mut ctx = self.clone();
        if let Some(graph) = self.data_chunk_registry.topology.scoped() {
            ctx.topology = graph;
        }
        ctx
    }

    fn graph(&self, target: &Dest) -> Option<Arc<crate::topology::Graph>> {
        match target {
            Dest::Peer(peer) => self
                .data_chunk_registry
                .topology
                .outbound(peer, self.topology.as_ref()),
            _ => self
                .data_chunk_registry
                .topology
                .inherited()
                .or_else(|| self.topology.clone())
                .or_else(|| self.data_chunk_registry.topology.current()),
        }
    }

    fn rpc_metadata(graph: Option<&crate::topology::Graph>) -> Vec<actr_protocol::MetadataEntry> {
        let mut metadata = Vec::new();
        crate::topology::stamp(&mut metadata, graph, None);
        metadata
    }

    fn stream_reply(&self, target: &Dest) -> Option<&str> {
        (self.topology_request
            && matches!(target, Dest::Peer(peer) if Some(peer) == self.caller_id.as_ref()))
        .then_some(self.request_id.as_str())
    }

    fn wire_track(&self, target: &Dest, id: &str) -> String {
        crate::topology::track_id(id, self.graph(target).as_deref(), self.stream_reply(target))
    }

    /// Select the appropriate gate based on `Dest`.
    ///
    /// - `Dest::Host` -> `inproc_gate`
    /// - `Dest::Workload` -> `inproc_gate`
    /// - `Dest::Peer(_)` -> `outproc_gate`, which must already be initialized
    #[inline]
    fn select_gate(&self, dest: &Dest) -> ActrResult<&Gate> {
        match dest {
            Dest::Host | Dest::Workload => Ok(&self.inproc_gate),
            Dest::Peer(_) => self.outproc_gate.as_ref().ok_or_else(|| {
                ActrError::Internal(
                    "PeerGate not initialized yet (WebRTC setup in progress)".to_string(),
                )
            }),
        }
    }

    /// Extract the target `ActrId` from `Dest`.
    ///
    /// - `Dest::Host` -> `self_id` for reverse Workload-to-App calls
    /// - `Dest::Workload` -> `self_id` for local workload calls
    /// - `Dest::Peer(id)` -> remote actr ID
    #[inline]
    fn extract_target_id<'a>(&'a self, dest: &'a Dest) -> &'a ActrId {
        match dest {
            Dest::Host | Dest::Workload => &self.self_id,
            Dest::Peer(id) => id,
        }
    }

    /// Terminal permission error for a realm-denied session, shared by every
    /// readiness entry point so identical sessions surface one error class
    /// regardless of which path checked readiness.
    fn realm_unavailable_error() -> ActrError {
        ActrError::PermissionDenied(
            "realm unavailable: membership denied for this session".to_string(),
        )
    }

    async fn ensure_session_ready(&self) -> ActrResult<()> {
        let Some(session_state) = &self.session_state else {
            return Ok(());
        };

        if !session_state
            .is_current_generation(self.context_generation)
            .await
        {
            return Err(ActrError::ConnectionNotReady(
                ConnectionNotReadyInfo::without_retry_hint(),
            ));
        }

        // Same phase contract as `ensure_session_ready_until`: a realm-denied
        // session is terminal and must surface `PermissionDenied`, never a
        // retryable `ConnectionNotReady`.
        match session_state.phase().await {
            SessionPhase::Active => Ok(()),
            SessionPhase::RealmUnavailable => Err(Self::realm_unavailable_error()),
            SessionPhase::Rebinding => Err(ActrError::ConnectionNotReady(
                ConnectionNotReadyInfo::without_retry_hint(),
            )),
        }
    }

    /// Wait for the context's session generation to become active under the
    /// operation's already-created absolute deadline.  A hard rebind gates
    /// new outbound work while the replacement credentials and signaling
    /// projections are installed; callers must wait for that transition
    /// rather than exposing the transient `Rebinding` phase as an immediate
    /// `ConnectionNotReady` error.
    ///
    /// A context from an older generation is never revived.  Once the shared
    /// session publishes a different generation, the context remains stale
    /// and returns `ConnectionNotReady` immediately.
    async fn ensure_session_ready_until(
        &self,
        definition: crate::timer::TimerDefinition,
        deadline: crate::transport::RpcDeadline,
    ) -> ActrResult<()> {
        let Some(session_state) = &self.session_state else {
            return Ok(());
        };

        let context_generation = self.context_generation;
        let mut readiness = session_state.subscribe_readiness();
        match crate::timer::timeout_at(definition, deadline.instant(), async move {
            loop {
                let current = *readiness.borrow();

                if current.generation != context_generation {
                    return Err(ActrError::ConnectionNotReady(
                        ConnectionNotReadyInfo::without_retry_hint(),
                    ));
                }

                match current.phase {
                    SessionPhase::Active => return Ok(()),
                    // RealmUnavailable is terminal for this session: the realm
                    // denied membership (403) and no renewal is attempted.
                    // Surface the terminal permission failure so retry-keyed
                    // callers stop instead of polling a phase that cannot
                    // transition back to Active automatically.
                    SessionPhase::RealmUnavailable => {
                        return Err(Self::realm_unavailable_error());
                    }
                    SessionPhase::Rebinding => {}
                }

                if readiness.changed().await.is_err() {
                    return Err(ActrError::ConnectionNotReady(
                        ConnectionNotReadyInfo::without_retry_hint(),
                    ));
                }
            }
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ActrError::TimedOut),
        }
    }

    /// Execute a non-generic RPC request call (useful for language bindings).
    #[cfg_attr(
        feature = "opentelemetry",
        tracing::instrument(
            skip_all,
            name = "RuntimeContext.call_raw",
            fields(
                actr_id = %self.self_id,
                route_key = %route_key,
            )
        )
    )]
    pub async fn call_raw(
        &self,
        target: &Dest,
        route_key: String,
        payload_type: PayloadType,
        payload: Bytes,
        timeout_ms: i64,
    ) -> ActrResult<Bytes> {
        // Sender-side argument validation and the single absolute deadline
        // for this operation. Receivers stay permissive.
        let started = tokio::time::Instant::now();
        let metric_route = route_key.clone();
        let deadline = crate::transport::RpcDeadline::from_timeout_ms(timeout_ms)?;
        let result = self
            .call_raw_with_deadline(target, route_key, payload_type, payload, deadline, None)
            .await;
        crate::observability::record_rpc_call(
            &metric_route,
            started.elapsed().as_secs_f64() * 1000.0,
            if result.is_ok() { "ok" } else { "error" },
        );
        result
    }

    pub(crate) async fn prepare_peer_rpc(&self, peer: &ActrId, timeout_ms: i64) -> ActrResult<()> {
        let deadline = crate::transport::RpcDeadline::from_timeout_ms(timeout_ms)?;
        self.ensure_session_ready_until(crate::timer::ids::RUNTIME_CALL_PREFLIGHT, deadline)
            .await?;
        let Gate::Peer(gate) = self.select_gate(&Dest::Peer(peer.clone()))? else {
            return Err(ActrError::Unavailable("Peer gate is unavailable".into()));
        };
        gate.prepare_rpc_peer(peer, deadline).await
    }

    pub(crate) async fn call_raw_with_deadline(
        &self,
        target: &Dest,
        route_key: String,
        payload_type: PayloadType,
        payload: Bytes,
        deadline: crate::transport::RpcDeadline,
        scoped_dispatch_id: Option<&OnceLock<String>>,
    ) -> ActrResult<Bytes> {
        crate::outbound::ensure_rpc_payload_type(payload_type)?;

        // Per-hop cancellation scope (#390). A context without a scope is a
        // root call (shell or an inbound remote request); a guest context
        // inherits its root's token and the earlier absolute deadline. An
        // already-cancelled or expired inherited scope fails fast instead of
        // admitting more work.
        let scope = match &self.scope {
            Some(parent) => parent.child_at(deadline.instant()),
            None => crate::request_scope::RequestScope::root_at(deadline.instant()),
        };
        if !scope.is_active() {
            return Err(ActrError::TimedOut);
        }
        let guard = scope.guard();
        let deadline = crate::transport::RpcDeadline::at(scope.deadline());
        let graph = self.graph(target);

        self.ensure_session_ready_until(crate::timer::ids::RUNTIME_CALL_PREFLIGHT, deadline)
            .await?;
        deadline.ensure_remaining()?;

        #[cfg(feature = "opentelemetry")]
        use crate::wire::webrtc::trace::inject_span_context_to_rpc;

        let mut envelope = RpcEnvelope {
            route_key,
            payload: Some(payload),
            error: None,
            direction: Some(Direction::Request as i32),
            traceparent: None,
            tracestate: None,
            request_id: uuid::Uuid::new_v4().to_string(),
            metadata: Self::rpc_metadata(graph.as_deref()),
            // Every stage receives the remaining absolute budget; no hop
            // starts a fresh full timeout (#390).
            timeout_ms: scope.remaining_ms().ok_or(ActrError::TimedOut)?,
        };
        #[cfg(feature = "opentelemetry")]
        inject_span_context_to_rpc(&tracing::Span::current(), &mut envelope);
        if scoped_dispatch_id.is_some() {
            crate::request_scope::attach_egress_deadline(&mut envelope, scope.deadline())?;
        }

        // In-process hops carry the handoff marker so workload intake can
        // claim the scope (or observe an abandoned root and drop before
        // admission). Only `Dest::Workload` has a request intake that claims
        // the marker (the Shell→Guest loop only completes RESPONSEs), and
        // peer transports never see the marker.
        let _handoff = if matches!(target, Dest::Workload) {
            self.inproc_gate.inproc_scope_registry().map(|registry| {
                crate::request_scope::attach_scope_marker(&mut envelope, registry, &scope)
            })
        } else {
            None
        };

        let gate = self.select_gate(target)?;
        let target_id = self.extract_target_id(target);
        let request_id = envelope.request_id.clone();
        if let Dest::Peer(peer) = target {
            self.data_chunk_registry.topology.remember_call(
                peer,
                &request_id,
                graph,
                deadline.instant(),
            );
        }
        let mut send_started = false;
        let send = async {
            deadline.ensure_remaining()?;
            send_started = true;
            if let Some(dispatch_id) = scoped_dispatch_id {
                // From this point the transport may deliver the RPC.
                let _ = dispatch_id.set(request_id.clone());
            }
            gate.send_request_with_type(target_id, payload_type, envelope, deadline)
                .await
        };
        // A cancelled scope cannot prove that an already-polled dispatch did
        // not execute. Only cancellation before dispatch remains retryable.
        let result = tokio::select! {
            biased;
            _ = scope.token().cancelled() => None,
            response = send => Some(response),
        };
        let result = result.filter(|result| result.is_err() || scope.is_active());
        let result = result.unwrap_or_else(|| {
            if send_started {
                Err(ActrError::DeliveryUncertain {
                    operation_id: request_id,
                    cause: "Call scope ended after dispatch may have started".into(),
                })
            } else {
                Err(ActrError::TimedOut)
            }
        });
        match result {
            Ok(bytes) => {
                guard.disarm();
                Ok(bytes)
            }
            Err(error) if matches!(error, ActrError::TimedOut) || scope.deadline_passed() => {
                guard.cancel_with(crate::request_scope::CancelReason::DeadlineExpired);
                Err(error)
            }
            // Any other exit (send failure, transport error, future drop)
            // cancels the scope via the guard's Drop as `CallerDropped`.
            Err(error) => Err(error),
        }
    }

    /// Execute a non-generic RPC message call (fire-and-forget, useful for language bindings).
    #[cfg_attr(
        feature = "opentelemetry",
        tracing::instrument(
            skip_all,
            name = "RuntimeContext.tell_raw",
            fields(
                actr_id = %self.self_id,
                route_key = %route_key,
            )
        )
    )]
    pub async fn tell_raw(
        &self,
        target: &Dest,
        route_key: String,
        payload_type: PayloadType,
        payload: Bytes,
    ) -> ActrResult<()> {
        let deadline =
            crate::transport::RpcDeadline::from_duration(crate::transport::TELL_SEND_TIMEOUT);
        self.tell_raw_with_deadline(target, route_key, payload_type, payload, deadline, None)
            .await
    }

    pub(crate) async fn tell_raw_with_deadline(
        &self,
        target: &Dest,
        route_key: String,
        payload_type: PayloadType,
        payload: Bytes,
        deadline: crate::transport::RpcDeadline,
        scoped_dispatch_id: Option<&OnceLock<String>>,
    ) -> ActrResult<()> {
        crate::outbound::ensure_rpc_payload_type(payload_type)?;
        let graph = self.graph(target);
        self.ensure_session_ready_until(crate::timer::ids::RUNTIME_TELL_PREFLIGHT, deadline)
            .await?;
        deadline.ensure_remaining()?;

        #[cfg(feature = "opentelemetry")]
        use crate::wire::webrtc::trace::inject_span_context_to_rpc;

        #[cfg_attr(not(feature = "opentelemetry"), allow(unused_mut))]
        let mut envelope = RpcEnvelope {
            route_key,
            payload: Some(payload),
            error: None,
            direction: Some(Direction::Tell as i32),
            traceparent: None,
            tracestate: None,
            request_id: uuid::Uuid::new_v4().to_string(),
            metadata: Self::rpc_metadata(graph.as_deref()),
            // Documented filler for TELL: receivers MUST NOT read timeout_ms
            // as a fire-and-forget marker — Direction::Tell is the label.
            timeout_ms: 0,
        };
        #[cfg(feature = "opentelemetry")]
        inject_span_context_to_rpc(&tracing::Span::current(), &mut envelope);

        let gate = self.select_gate(target)?;
        let target_id = self.extract_target_id(target);
        gate.send_message_with_type(
            target_id,
            payload_type,
            envelope,
            deadline,
            scoped_dispatch_id,
        )
        .await
    }

    #[cfg(all(target_os = "linux", feature = "oci-engine"))]
    pub(crate) fn stream_registry(&self) -> Arc<DataChunkRegistry> {
        Arc::clone(&self.data_chunk_registry)
    }

    /// Send DataChunk with an explicit payload type (lane selection).
    ///
    /// Convenience wrapper for language bindings that prefer positional `payload_type`
    /// before `chunk`. Equivalent to calling `Context::send_data_chunk` directly.
    pub async fn send_data_chunk_with_type(
        &self,
        target: &Dest,
        payload_type: actr_protocol::PayloadType,
        chunk: DataChunk,
    ) -> ActrResult<()> {
        self.send_data_chunk_scoped(target, chunk, payload_type, None)
            .await
    }

    pub(crate) async fn send_data_chunk_scoped(
        &self,
        target: &Dest,
        mut chunk: DataChunk,
        payload_type: PayloadType,
        scope: Option<&RequestScope>,
    ) -> ActrResult<()> {
        let deadline =
            crate::transport::RpcDeadline::from_duration(crate::transport::DATA_CHUNK_SEND_TIMEOUT);
        let deadline = scope.map_or(deadline, |scope| {
            crate::transport::RpcDeadline::at(deadline.instant().min(scope.deadline()))
        });
        let prepare = async {
            self.ensure_session_ready_until(
                crate::timer::ids::RUNTIME_DATA_CHUNK_PREFLIGHT,
                deadline,
            )
            .await?;
            deadline.ensure_remaining()?;

            let gate = self.select_gate(target)?;
            let target_id = self.extract_target_id(target);
            crate::topology::stamp(
                &mut chunk.metadata,
                self.graph(target).as_deref(),
                self.stream_reply(target),
            );
            self.data_chunk_registry
                .authenticate_outgoing_chunk(target_id, &mut chunk)
                .await?;
            Ok::<_, ActrError>((gate, target_id))
        };
        let (gate, target_id) = tokio::select! {
            biased;
            _ = RequestScope::wait_cancelled(scope) => return Err(ActrError::TimedOut),
            result = prepare => result?,
        };

        use actr_protocol::prost::Message as ProstMessage;
        let payload = chunk.encode_to_vec();
        let stream_id = chunk.stream_id.as_str();
        let operation_id = crate::outbound::data_chunk_operation_id(stream_id, chunk.sequence);

        tracing::debug!(
            "📤 Sending DataChunk: stream_id={}, sequence={}, size={} bytes",
            stream_id,
            chunk.sequence,
            payload.len()
        );

        gate.send_data_chunk(
            target_id,
            payload_type,
            stream_id,
            bytes::Bytes::from(payload),
            deadline,
            &operation_id,
            scope,
        )
        .await
    }

    /// Get dependency fingerprint from the packaged manifest.lock.toml
    fn get_dependency_fingerprint(&self, target_type: &ActrType) -> Option<String> {
        self.dependency_fingerprints.get(target_type).cloned()
    }

    /// Discover up to `candidate_count` route candidates for `target_type`.
    ///
    /// With `require_dependency`, a loaded manifest.lock.toml must declare
    /// `target_type`; otherwise its fingerprint is only used when present.
    pub(crate) async fn discover_candidates(
        &self,
        target_type: &ActrType,
        candidate_count: u32,
        require_dependency: bool,
    ) -> ActrResult<Vec<ActrId>> {
        self.ensure_session_ready().await?;

        if !self.signaling_client.is_connected() {
            return Err(ActrError::Unavailable(
                "Signaling client is not connected.".to_string(),
            ));
        }

        let service_name = format!("{}/{}", target_type.publisher, target_type.name);

        // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        // Step 1: Get fingerprint from manifest.lock.toml (when available)
        // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        let client_fingerprint = match self.get_dependency_fingerprint(target_type) {
            Some(fingerprint) => fingerprint,
            None => {
                if self.actr_lock.is_none() || !require_dependency {
                    tracing::debug!(
                        "no dependency fingerprint; sending discovery without fingerprint for '{}'",
                        service_name
                    );
                    String::new()
                } else {
                    tracing::error!(
                        severity = 10,
                        error_category = "dependency_missing",
                        "❌ DEPENDENCY NOT FOUND: Service '{}' is not declared in manifest.lock.toml.\n\
                         Please run 'actr deps install' to generate the lock file with all dependencies.",
                        service_name
                    );
                    return Err(ActrError::DependencyNotFound {
                        service_name: service_name.clone(),
                        message: format!(
                            "Dependency '{}' not found in manifest.lock.toml. Run 'actr deps install' to resolve dependencies.",
                            service_name
                        ),
                    });
                }
            }
        };

        if !client_fingerprint.is_empty() {
            tracing::debug!(
                "📋 Found dependency fingerprint for '{}': {}",
                service_name,
                &client_fingerprint[..20.min(client_fingerprint.len())]
            );
        }

        // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        // Step 2: Send discovery request to signaling server
        // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        let result = self
            .send_discovery_request(target_type, candidate_count, client_fingerprint)
            .await?;

        tracing::info!(
            "Discovery result [{}]: {} candidates, {} ws_address entries",
            service_name,
            result.candidates.len(),
            result.ws_address_map.len(),
        );

        Ok(result.candidates)
    }

    /// Find the Service for `package_type`: the only Actr in this Realm whose
    /// Actr type equals the package type. Zero or more than one candidate
    /// fails with `SERVICE_NOT_FOUND`.
    pub async fn discover_service(&self, package_type: &ActrType) -> ActrResult<ActrId> {
        let candidates = self
            .discover_service_candidates(package_type, SERVICE_CANDIDATE_COUNT)
            .await?;
        let realm = match &self.session_state {
            Some(session_state) => session_state.actr_id().await.realm,
            None => self.self_id.realm.clone(),
        };
        Ok(select_service(package_type, &realm, candidates)?)
    }

    /// Discover up to `count` Service instances in one signaling response.
    pub async fn discover_service_candidates(
        &self,
        package_type: &ActrType,
        count: u32,
    ) -> ActrResult<Vec<ActrId>> {
        self.discover_candidates(package_type, count, false).await
    }

    /// Internal: Send discovery request to signaling server
    async fn send_discovery_request(
        &self,
        target_type: &ActrType,
        candidate_count: u32,
        client_fingerprint: String,
    ) -> ActrResult<InternalDiscoveryResult> {
        let criteria = route_candidates_request::NodeSelectionCriteria {
            candidate_count,
            ranking_factors: (!client_fingerprint.is_empty())
                .then_some(
                    route_candidates_request::node_selection_criteria::NodeRankingFactor::ExactMatchFirst
                        as i32,
                )
                .into_iter()
                .collect(),
            minimal_dependency_requirement: None,
            minimal_health_requirement: None,
        };

        let request = RouteCandidatesRequest {
            target_type: target_type.clone(),
            criteria: Some(criteria),
            client_location: None,
            client_fingerprint,
        };

        let (source_id, credential) = if let Some(session_state) = &self.session_state {
            (
                session_state.actr_id().await,
                session_state.credential().await,
            )
        } else {
            (self.self_id.clone(), self.credential.clone())
        };

        let response = self
            .signaling_client
            .send_route_candidates_request(source_id, credential, request)
            .await
            .map_err(|e| ActrError::Unavailable(format!("Route candidates request failed: {e}")))?;

        match response.result {
            Some(actr_protocol::route_candidates_response::Result::Success(success)) => {
                Ok(InternalDiscoveryResult {
                    candidates: success.candidates,
                    ws_address_map: success.ws_address_map,
                })
            }
            Some(actr_protocol::route_candidates_response::Result::Error(err)) => {
                Err(ActrError::Unavailable(format!(
                    "Route candidates error {}: {}",
                    err.code, err.message
                )))
            }
            None => Err(ActrError::Unavailable(
                "Invalid route candidates response: missing result".to_string(),
            )),
        }
    }
}

/// Internal discovery result structure
struct InternalDiscoveryResult {
    candidates: Vec<ActrId>,
    /// Direct-connect WebSocket URLs returned alongside candidates.
    ws_address_map: Vec<actr_protocol::WsAddressEntry>,
}

/// Build the `alias -> ActrType` map from a packaged `manifest.lock.toml`.
///
/// Each `[[dependency]]` entry contributes its explicit v2 `alias`; `name` is
/// metadata and is never used as an identity fallback.
pub(crate) fn build_alias_map(lock: &LockFile) -> HashMap<String, ActrType> {
    if lock.format_version() != actr_config::lock::LOCK_FILE_VERSION {
        return HashMap::new();
    }

    let mut map = HashMap::with_capacity(lock.dependencies.len());
    for dep in &lock.dependencies {
        let alias = dep.alias.trim();
        if alias.is_empty() {
            continue;
        }
        match ActrType::from_string_repr(&dep.actr_type) {
            Ok(actr_type) => {
                map.insert(alias.to_string(), actr_type);
            }
            Err(_) => {
                tracing::warn!(
                    alias,
                    actr_type = %dep.actr_type,
                    "skipping lock dependency with unparseable actr_type during alias map build"
                );
            }
        }
    }
    map
}

pub(crate) fn build_dependency_fingerprints(lock: &LockFile) -> HashMap<ActrType, String> {
    if lock.format_version() != actr_config::lock::LOCK_FILE_VERSION {
        return HashMap::new();
    }
    lock.dependencies
        .iter()
        .filter_map(|dependency| {
            ActrType::from_string_repr(&dependency.actr_type)
                .ok()
                .map(|actr_type| (actr_type, dependency.fingerprint.clone()))
        })
        .collect()
}

/// Template used to materialize `RuntimeContext` instances for lifecycle
/// bootstrap / observation paths (on_start / on_stop, signaling hooks, WebRTC
/// hooks, ActrRef::app_context, ...).
///
/// Unlike the per-request dispatch path, which constructs `RuntimeContext`
/// directly from `Inner`, this builder is a **detachable snapshot** of the
/// handles needed to build a context. It is cloned into long-lived hook
/// closures and into `ActrRefShared` so those paths don't need to retain a
/// reference back to `Inner`.
///
/// # Fields
///
/// Mirrors `RuntimeContext`'s non-per-request state. `outproc_gate` is
/// `Option` because hook builders can be captured *before* WebRTC
/// initialization finishes; such snapshots will simply emit contexts with
/// `outproc_gate = None`, matching the pre-existing semantics.
#[derive(Clone)]
pub(crate) struct BootstrapContextBuilder {
    inproc_gate: Gate,
    outproc_gate: Option<Gate>,
    pub(crate) data_chunk_registry: Arc<DataChunkRegistry>,
    media_frame_registry: Arc<MediaFrameRegistry>,
    signaling_client: Arc<dyn SignalingClient>,
    actr_lock: Option<Arc<LockFile>>,
    alias_map: Arc<HashMap<String, ActrType>>,
    dependency_fingerprints: Arc<HashMap<ActrType, String>>,
    /// Session state handle — when set, built contexts will read credentials
    /// dynamically from the snapshot.
    session_state: Option<SessionState>,
    /// Generation number for stale-context detection after hard rebind.
    generation: u64,
}

impl BootstrapContextBuilder {
    /// Assemble a new builder from the runtime handles. All parameters are
    /// snapshotted by clone; later mutations on the origin (e.g. the node's
    /// own `actr_lock`) are intentionally not observed — callers that need
    /// a fresh snapshot must re-build.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        inproc_gate: Gate,
        outproc_gate: Option<Gate>,
        data_chunk_registry: Arc<DataChunkRegistry>,
        media_frame_registry: Arc<MediaFrameRegistry>,
        signaling_client: Arc<dyn SignalingClient>,
        actr_lock: Option<Arc<LockFile>>,
        alias_map: Arc<HashMap<String, ActrType>>,
        dependency_fingerprints: Arc<HashMap<ActrType, String>>,
        session_state: Option<SessionState>,
        generation: u64,
    ) -> Self {
        Self {
            inproc_gate,
            outproc_gate,
            data_chunk_registry,
            media_frame_registry,
            signaling_client,
            actr_lock,
            alias_map,
            dependency_fingerprints,
            session_state,
            generation,
        }
    }

    /// Set or replace the session state handle after builder construction.
    pub(crate) fn set_session_state(&mut self, ss: Option<SessionState>) {
        self.session_state = ss;
    }

    /// Update the generation (called after hard rebind).
    pub(crate) fn set_generation(&mut self, generation: u64) {
        self.generation = generation;
    }

    /// Force-close registered stream callbacks during node teardown.
    ///
    /// The builder is owned by `ActrRefShared`, so it remains available even
    /// when background tasks holding `Inner` cannot be joined synchronously.
    pub(crate) fn clear_data_chunk_callbacks(&self) {
        self.data_chunk_registry.clear();
    }

    /// Materialize a bootstrap `RuntimeContext` for lifecycle hooks.
    ///
    /// The produced context has no caller (`caller_id = None`) and a freshly
    /// generated `request_id`; it is intended for on_start / on_stop /
    /// transport-event observation where no inbound envelope drives the
    /// request identity.
    pub(crate) fn build_bootstrap(
        &self,
        self_id: &ActrId,
        credential: &AIdCredential,
    ) -> RuntimeContext {
        let generation = self
            .session_state
            .as_ref()
            .and_then(SessionState::generation_sync)
            .unwrap_or(self.generation);

        RuntimeContext::new_with_alias_map(
            self_id.clone(),
            None,
            uuid::Uuid::new_v4().to_string(),
            self.inproc_gate.clone(),
            self.outproc_gate.clone(),
            self.data_chunk_registry.clone(),
            self.media_frame_registry.clone(),
            self.signaling_client.clone(),
            credential.clone(),
            self.actr_lock.clone(),
            self.alias_map.clone(),
            self.dependency_fingerprints.clone(),
            self.session_state.clone(),
            generation,
        )
    }
}

#[async_trait]
impl Context for RuntimeContext {
    // ========== Data Access Methods ==========

    fn self_id(&self) -> &ActrId {
        &self.self_id
    }

    fn caller_id(&self) -> Option<&ActrId> {
        self.caller_id.as_ref()
    }

    fn request_id(&self) -> &str {
        &self.request_id
    }

    fn claim_reply(&self) -> bool {
        RuntimeContext::claim_reply(self)
    }

    fn expects_response(&self) -> bool {
        self.expects_response
    }

    fn reply_deliver(&self) -> Option<Arc<dyn actr_framework::Deliver>> {
        self.reply_deliver.clone()
    }

    fn reply_deadline(&self) -> Option<actr_framework::ReplyDeadline> {
        self.reply_deadline
    }

    // ========== Communication Methods ==========
    #[cfg_attr(
        feature = "opentelemetry",
        tracing::instrument(
            skip_all,
            name = "RuntimeContext.call",
            fields(actr_id = %self.self_id)
        )
    )]
    async fn call<R: RpcRequest>(
        &self,
        target: &Dest,
        request: R,
        timeout_ms: i64,
    ) -> ActrResult<R::Response> {
        use actr_protocol::prost::Message as ProstMessage;

        let payload: Bytes = request.encode_to_vec().into();
        let response_bytes = RuntimeContext::call_raw(
            self,
            target,
            R::route_key().to_string(),
            R::payload_type(),
            payload,
            timeout_ms,
        )
        .await?;

        R::Response::decode(&*response_bytes).map_err(|e| {
            ActrError::DecodeFailure(format!(
                "Failed to decode {}: {}",
                std::any::type_name::<R::Response>(),
                e
            ))
        })
    }

    #[cfg_attr(
        feature = "opentelemetry",
        tracing::instrument(
            skip_all,
            name = "RuntimeContext.tell",
            fields(actr_id = %self.self_id)
        )
    )]
    async fn tell<R: RpcRequest>(&self, target: &Dest, message: R) -> ActrResult<()> {
        crate::outbound::ensure_rpc_payload_type(R::payload_type())?;

        let deadline =
            crate::transport::RpcDeadline::from_duration(crate::transport::TELL_SEND_TIMEOUT);
        let graph = self.graph(target);
        self.ensure_session_ready_until(crate::timer::ids::RUNTIME_TELL_PREFLIGHT, deadline)
            .await?;
        deadline.ensure_remaining()?;

        // 1. Encode the message.
        let payload: Bytes = message.encode_to_vec().into();

        // 2. Get the route key.
        let route_key = R::route_key().to_string();

        // 3. Build the RpcEnvelope for fire-and-forget delivery.
        #[cfg_attr(not(feature = "opentelemetry"), allow(unused_mut))]
        let mut envelope = RpcEnvelope {
            route_key,
            payload: Some(payload),
            error: None,
            direction: Some(Direction::Tell as i32),
            traceparent: None,
            tracestate: None,
            request_id: uuid::Uuid::new_v4().to_string(),
            metadata: Self::rpc_metadata(graph.as_deref()),
            // Documented filler for TELL: the Direction::Tell label — not a
            // zero timeout — is what marks this envelope fire-and-forget.
            timeout_ms: 0,
        };
        // Inject tracing context from current span
        #[cfg(feature = "opentelemetry")]
        inject_span_context_to_rpc(&tracing::Span::current(), &mut envelope);

        // 4. Select a gate from Dest and extract the target ActrId.
        let gate = self.select_gate(target)?;
        let target_id = self.extract_target_id(target);

        // 5. Dispatch through the Gate enum while preserving payload type.
        gate.send_message_with_type(target_id, R::payload_type(), envelope, deadline, None)
            .await
    }

    // ========== Fast Path: DataChunk Methods ==========

    async fn register_stream<F>(&self, stream_id: String, callback: F) -> ActrResult<()>
    where
        F: Fn(DataChunk, ActrId) -> MaybeSendBoxFuture<'static, ActrResult<()>>
            + MaybeSendSync
            + 'static,
    {
        tracing::debug!(
            "📊 Registering DataChunk callback for stream_id: {}",
            stream_id
        );
        self.data_chunk_registry.register_for_caller(
            stream_id,
            Arc::new(callback),
            self.caller_id.as_ref(),
        )
    }

    async fn unregister_stream(&self, stream_id: &str) -> ActrResult<()> {
        tracing::debug!(
            "🚫 Unregistering DataChunk callback for stream_id: {}",
            stream_id
        );
        self.data_chunk_registry
            .unregister_for_caller(stream_id, self.caller_id.as_ref())
    }

    async fn send_data_chunk(
        &self,
        target: &Dest,
        chunk: DataChunk,
        payload_type: actr_protocol::PayloadType,
    ) -> ActrResult<()> {
        self.send_data_chunk_with_type(target, payload_type, chunk)
            .await
    }

    #[cfg_attr(
        feature = "opentelemetry",
        tracing::instrument(
            skip_all,
            name = "RuntimeContext.discover_route_candidate",
            fields(
                actr_id = %self.self_id,
                target_type = %target_type,
            )
        )
    )]
    async fn discover_route_candidate(&self, target_type: &ActrType) -> ActrResult<ActrId> {
        self.discover_candidates(target_type, 1, true)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| {
                ActrError::NotFound(format!(
                    "No route candidates for type {}/{}",
                    target_type.publisher, target_type.name
                ))
            })
    }

    async fn resolve_dependency(&self, alias: &str) -> ActrResult<ActrType> {
        if let Some(actr_type) = self.alias_map.get(alias) {
            return Ok(actr_type.clone());
        }
        Err(ActrError::DependencyNotFound {
            service_name: alias.to_string(),
            message: format!(
                "dependency alias `{alias}` is not declared in the workload dependency metadata"
            ),
        })
    }

    async fn call_raw(
        &self,
        target: &ActrId,
        route_key: &str,
        payload: Bytes,
        timeout_ms: i64,
    ) -> ActrResult<Bytes> {
        RuntimeContext::call_raw(
            self,
            &Dest::Peer(target.clone()),
            route_key.to_string(),
            PayloadType::RpcReliable,
            payload,
            timeout_ms,
        )
        .await
    }

    async fn call_raw_with_payload_type(
        &self,
        target: &ActrId,
        route_key: &str,
        payload_type: PayloadType,
        payload: Bytes,
        timeout_ms: i64,
    ) -> ActrResult<Bytes> {
        RuntimeContext::call_raw(
            self,
            &Dest::Peer(target.clone()),
            route_key.to_string(),
            payload_type,
            payload,
            timeout_ms,
        )
        .await
    }

    // ========== Fast Path: MediaTrack Methods ==========

    async fn register_media_track<F>(&self, track_id: String, callback: F) -> ActrResult<()>
    where
        F: Fn(MediaSample, ActrId) -> BoxFuture<'static, ActrResult<()>> + Send + Sync + 'static,
    {
        tracing::debug!(
            "📹 Registering MediaTrack callback for track_id: {}",
            track_id
        );
        self.media_frame_registry
            .register(track_id, Arc::new(callback));
        Ok(())
    }

    async fn unregister_media_track(&self, track_id: &str) -> ActrResult<()> {
        tracing::debug!(
            "📹 Unregistering MediaTrack callback for track_id: {}",
            track_id
        );
        self.media_frame_registry.unregister(track_id);
        Ok(())
    }

    async fn send_media_sample(
        &self,
        target: &Dest,
        track_id: &str,
        sample: MediaSample,
    ) -> ActrResult<()> {
        // 1. Select appropriate gate based on Dest
        let gate = self.select_gate(target)?;

        // 2. Extract target ActrId
        let target_id = self.extract_target_id(target);

        // 3. Send via Gate (delegates to WebRTC Track)
        let wire = self
            .media_frame_registry
            .topology
            .tracks
            .lock()
            .unwrap()
            .get(&(target_id.clone(), track_id.into()))
            .cloned();
        gate.send_media_sample(target_id, wire.as_deref().unwrap_or(track_id), sample)
            .await
    }

    async fn add_media_track(
        &self,
        target: &Dest,
        track_id: &str,
        codec: &str,
        media_type: &str,
    ) -> ActrResult<()> {
        let gate = self.select_gate(target)?;
        let target_id = self.extract_target_id(target);
        let wire = self.wire_track(target, track_id);
        gate.add_media_track(target_id, &wire, codec, media_type)
            .await?;
        if wire != track_id {
            self.media_frame_registry
                .topology
                .tracks
                .lock()
                .unwrap()
                .insert((target_id.clone(), track_id.into()), wire);
        }
        Ok(())
    }

    async fn remove_media_track(&self, target: &Dest, track_id: &str) -> ActrResult<()> {
        let gate = self.select_gate(target)?;
        let target_id = self.extract_target_id(target);
        let key = (target_id.clone(), track_id.into());
        let tracks = &self.media_frame_registry.topology.tracks;
        let wire = tracks.lock().unwrap().get(&key).cloned();
        gate.remove_media_track(target_id, wire.as_deref().unwrap_or(track_id))
            .await?;
        tracks.lock().unwrap().remove(&key);
        Ok(())
    }
}

#[cfg(test)]
#[path = "context_tests.rs"]
mod tests;
