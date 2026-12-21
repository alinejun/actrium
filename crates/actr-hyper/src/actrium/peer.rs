//! Peer-side Actrium session client: connect over the verified Actr
//! channel, Attach, sign business calls, and maintain the lease.
//!
//! In the P2P model every node that participates in Actrium sessions also
//! hosts an `InMemorySessionService`; any such node can initiate an Attach to
//! another peer and become a caller. [`ActrRef::attach_actrium`] performs the
//! Attach exchange and returns an [`ActriumPeerSession`] whose calls carry
//! session metadata and HMAC proofs. Responses are verified by the shared
//! inbound guard before the pending caller is woken.
//!
//! v1 scope: a peer is both a Service (it receives Attach and runs a Guard)
//! and a caller (it can Attach to other peers). Service-originated business
//! calls and streams toward a caller are handled by the Service side, not
//! this module.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use actr_framework::{Context as _, Dest};
use actr_protocol::{
    ActrError, ActrId, ActrResult, DataChunk, Direction, MetadataEntry, PayloadType, RpcEnvelope,
    prost::Message as _,
};
use actrium_runtime::{
    AttachRequest, AttachResponse, BusinessRequest, DetachRequest, HeartbeatOutcome,
    HeartbeatRequest, LeaseMode, MessageKind, ProgramRelease, ResumeRequest, SessionSecret,
    TakeoverRequest, attach_request_digest, resume_digest, resume_proof, sign_attach_request,
    takeover_signing_bytes, verify_attach_response,
};
use bytes::Bytes;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::metadata;
use super::service::{PendingCall, PendingCallGuard, Shared as PeerShared, TakeoverPayload};
use crate::actr_ref::ActrRef;
use crate::outbound::PeerGate;
use crate::transport::{ConnType, PeerTransport, RpcDeadline, VerifiedPeerContext};

const SESSION_RPC_TIMEOUT_MS: i64 = 30_000;
/// Resume runs before the next business request, which may race the verified
/// channel rebuild after a reconnect. Wait for that rebuild instead of failing
/// the request the moment the old channel disappears.
const CHANNEL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);
const CHANNEL_RECOVERY_POLL: Duration = Duration::from_millis(200);
/// Open the lease-migration window this far ahead of the lease deadline. RTC
/// rotation starts 60 seconds before the channel credential expires, so the
/// window has to open earlier for the replacement to be authenticated when we
/// look for it.
const LEASE_MIGRATION_LEAD_SECS: u64 = 90;
/// Re-check for the authenticated replacement inside the migration window.
const LEASE_MIGRATION_POLL: Duration = Duration::from_secs(1);

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Everything the attaching peer declares for one Attach attempt.
/// Authority-bearing identity fields come from the verified channel and the
/// node's own Actr key, never from the Guest.
#[derive(Clone)]
pub struct ActriumAttachParams {
    pub program: ProgramRelease,
    pub package_digest: Vec<u8>,
    pub guest_digest: Vec<u8>,
    pub protocol_fingerprint: Vec<u8>,
    pub runtime: actrium_runtime::Runtime,
    pub requested_capabilities: Vec<String>,
}

/// Handles to the running node's outbound path plus the shared peer state.
pub(crate) struct PeerRuntime {
    gate: Arc<PeerGate>,
    transport: Arc<PeerTransport>,
    shared: Arc<PeerShared>,
}

impl PeerRuntime {
    pub(crate) fn new(
        gate: Arc<PeerGate>,
        transport: Arc<PeerTransport>,
        shared: Arc<PeerShared>,
    ) -> Self {
        Self {
            gate,
            transport,
            shared,
        }
    }

    /// Connect to the peer and return its verified channel context.
    async fn verified_context(
        &self,
        service: &ActrId,
        required: Option<ConnType>,
    ) -> ActrResult<(ConnType, Arc<VerifiedPeerContext>)> {
        let transport = self
            .transport
            .get_or_create_transport(&Dest::Peer(service.clone()))
            .await
            .map_err(|error| {
                ActrError::Unavailable(format!("Actrium peer connection failed: {error}"))
            })?;
        transport.verified_peer_context(required).await.ok_or_else(|| {
            ActrError::PermissionDenied(
                "the peer has no verified Actr channel; Actrium Attach requires mutual authentication"
                    .to_string(),
            )
        })
    }

    /// A rebuilt peer transport becomes usable asynchronously. Resume waits
    /// for that verified channel (bounded) so the request that triggered
    /// recovery is not rejected by the handshake still being in flight.
    async fn wait_for_verified_context(
        &self,
        service: &ActrId,
        required: Option<ConnType>,
    ) -> ActrResult<(ConnType, Arc<VerifiedPeerContext>)> {
        let deadline = tokio::time::Instant::now() + CHANNEL_RECOVERY_TIMEOUT;
        loop {
            match self.verified_context(service, required).await {
                Ok(channel) => return Ok(channel),
                Err(error)
                    if Self::channel_is_recovering(&error)
                        && tokio::time::Instant::now() < deadline =>
                {
                    crate::timer::sleep(
                        crate::timer::ids::ACTRIUM_SESSION_CHANNEL_RECOVERY,
                        CHANNEL_RECOVERY_POLL,
                    )
                    .await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn channel_is_recovering(error: &ActrError) -> bool {
        match error {
            ActrError::Unavailable(_) => true,
            ActrError::PermissionDenied(message) => message.contains("no verified Actr channel"),
            _ => false,
        }
    }
}

#[derive(Clone)]
struct SessionState {
    session_id: String,
    lease_epoch: u64,
    secret: SessionSecret,
    channel: Arc<VerifiedPeerContext>,
    expires_at_epoch_secs: u64,
    recovery_required: bool,
}

/// One attached peer session. Clones share the same session state.
/// Dropping the last handle stops the heartbeat; the Service reclaims the
/// lease when it expires. Call [`ActriumPeerSession::detach`] to release it
/// immediately.
pub struct ActriumPeerSession {
    topology: Arc<crate::topology::Topology>,
    runtime: Arc<PeerRuntime>,
    service: ActrId,
    front_actr_id: String,
    service_actr_id: String,
    params: ActriumAttachParams,
    actr_signing_key: ed25519_dalek::SigningKey,
    state: Mutex<SessionState>,
    session_transport: ConnType,
    lease_transition: Mutex<()>,
    heartbeat: Mutex<Option<JoinHandle<()>>>,
    lease_migration: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Clone)]
enum SessionGraph {
    Graph(Arc<crate::topology::Graph>),
    Standalone,
    MissingContext,
}

impl SessionGraph {
    fn from_result(result: ActrResult<Option<Arc<crate::topology::Graph>>>) -> Self {
        match result {
            Ok(Some(graph)) => Self::Graph(graph),
            Ok(None) => Self::Standalone,
            Err(_) => Self::MissingContext,
        }
    }

    fn resolve(&self) -> ActrResult<Option<Arc<crate::topology::Graph>>> {
        match self {
            Self::Graph(graph) => Ok(Some(graph.clone())),
            Self::Standalone => Ok(None),
            Self::MissingContext => Err(crate::topology::denied()),
        }
    }
}

/// Explicit forwarding handle that pins one originating topology snapshot to
/// an [`ActriumPeerSession`].
///
/// Moving or cloning this handle across `tokio::spawn`, queues, or deferred
/// reply tasks preserves the bound request or stream topology even when the
/// child task does not inherit task-local dispatch state. Standalone callers
/// outside any active invocation bind `Standalone` on unconstrained nodes (or
/// the local Front tab's current selection); unbound handles created on a
/// topology-constrained node fail closed with `PermissionDenied`.
#[derive(Clone)]
pub struct ScopedActriumPeerSession {
    session: Arc<ActriumPeerSession>,
    graph: SessionGraph,
}

impl ScopedActriumPeerSession {
    /// Underlying peer session handle.
    pub fn session(&self) -> &Arc<ActriumPeerSession> {
        &self.session
    }

    /// Run `fut` under this handle's pinned topology scope so nested calls on
    /// the underlying [`ActriumPeerSession`] inherit it across `tokio::spawn`.
    pub fn scope<F: std::future::Future>(
        &self,
        fut: F,
    ) -> impl std::future::Future<Output = F::Output> + use<F> {
        let binding = match &self.graph {
            SessionGraph::Graph(graph) => self.session.topology.invocation(Some(graph.clone())),
            SessionGraph::Standalone => self.session.topology.invocation(None),
            SessionGraph::MissingContext => None,
        };
        crate::topology::INVOCATION_GRAPH.scope(binding, fut)
    }

    /// Make a session-signed request carrying the explicitly bound topology.
    pub async fn call(
        &self,
        route: &str,
        capability: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> ActrResult<Vec<u8>> {
        let graph = self.graph.resolve()?;
        self.session
            .call_with_graph(route, capability, payload, timeout, graph)
            .await
    }

    /// Fire-and-forget tell carrying the explicitly bound topology.
    pub async fn tell(&self, route: &str, capability: &str, payload: Vec<u8>) -> ActrResult<()> {
        let graph = self.graph.resolve()?;
        self.session
            .tell_with_graph(route, capability, payload, graph)
            .await
    }

    /// Send a session stream chunk carrying the explicitly bound topology.
    pub async fn send_data_chunk(
        &self,
        route: &str,
        capability: &str,
        chunk: DataChunk,
        payload_type: PayloadType,
        timeout: Duration,
    ) -> ActrResult<()> {
        let graph = self.graph.resolve()?;
        self.session
            .send_data_chunk_with_graph(route, capability, chunk, payload_type, timeout, graph)
            .await
    }
}

impl ActriumPeerSession {
    /// Bind this session explicitly to the topology snapshot carried by `ctx`.
    ///
    /// Use this when forwarding across `tokio::spawn`, queues, or deferred
    /// replies where task-local dispatch state is not inherited. Contexts
    /// belonging to a different node cannot supply a topology or standalone
    /// exemption and fail closed when this node is topology-constrained.
    pub fn for_context<C: actr_framework::Context>(
        self: &Arc<Self>,
        ctx: &C,
    ) -> ScopedActriumPeerSession {
        let result =
            match (ctx as &dyn std::any::Any).downcast_ref::<crate::context::RuntimeContext>() {
                Some(runtime_ctx) => runtime_ctx.session_graph_for(&self.topology),
                None => self.topology.resolve_session_graph(),
            };
        ScopedActriumPeerSession {
            session: Arc::clone(self),
            graph: SessionGraph::from_result(result),
        }
    }

    /// Capture the active invocation's topology snapshot into an explicit
    /// forwarding handle that can cross `tokio::spawn` or queues.
    ///
    /// Standalone callers on unconstrained nodes capture standalone semantics
    /// (or the local Front tab's current selection if bound). Calling this
    /// outside an invocation on a topology-constrained node fails closed with
    /// `PermissionDenied` when an operation is executed.
    pub fn for_invocation(self: &Arc<Self>) -> ScopedActriumPeerSession {
        ScopedActriumPeerSession {
            session: Arc::clone(self),
            graph: SessionGraph::from_result(self.topology.resolve_session_graph()),
        }
    }

    pub async fn session_id(&self) -> String {
        self.state.lock().await.session_id.clone()
    }

    pub async fn lease_epoch(&self) -> u64 {
        self.state.lock().await.lease_epoch
    }

    #[cfg(feature = "test-utils")]
    pub async fn lease_expiry_for_test(&self) -> u64 {
        self.state.lock().await.expires_at_epoch_secs
    }

    fn envelope(method: &str, payload: Vec<u8>) -> ActrResult<RpcEnvelope> {
        Ok(RpcEnvelope {
            request_id: Uuid::new_v4().to_string(),
            route_key: format!("actrium.session.v1.SessionRegistry.{method}"),
            direction: Some(Direction::Request as i32),
            payload: Some(Bytes::from(payload)),
            timeout_ms: SESSION_RPC_TIMEOUT_MS,
            ..Default::default()
        })
    }

    async fn session_rpc<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        request: &Req,
        channel: &Arc<VerifiedPeerContext>,
    ) -> ActrResult<Resp> {
        let payload = serde_json::to_vec(request)
            .map_err(|error| ActrError::Internal(format!("session encoding failed: {error}")))?;
        let response = self.session_rpc_bytes(method, payload, channel).await?;
        serde_json::from_slice(&response)
            .map_err(|error| ActrError::Internal(format!("invalid session response: {error}")))
    }

    async fn session_rpc_bytes(
        &self,
        method: &str,
        payload: Vec<u8>,
        channel: &Arc<VerifiedPeerContext>,
    ) -> ActrResult<Bytes> {
        let mut envelope = Self::envelope(method, payload)?;
        envelope.metadata.push(MetadataEntry {
            key: metadata::CHANNEL_ID.into(),
            value: channel.channel_id.clone(),
        });
        let deadline = RpcDeadline::from_timeout_ms(envelope.timeout_ms)?;
        self.runtime
            .gate
            .send_request_on_verified_channel(&self.service, envelope, deadline, channel.clone())
            .await
    }

    fn attach_request(&self, channel: &VerifiedPeerContext) -> AttachRequest {
        AttachRequest {
            attach_id: Uuid::new_v4().to_string(),
            front_actr_id: self.front_actr_id.clone(),
            service_actr_id: self.service_actr_id.clone(),
            channel_id: channel.channel_id.clone(),
            channel_transcript_digest: channel.transcript_digest.clone(),
            program: self.params.program.clone(),
            package_digest: self.params.package_digest.clone(),
            guest_digest: self.params.guest_digest.clone(),
            runtime: self.params.runtime.clone(),
            protocol_fingerprint: self.params.protocol_fingerprint.clone(),
            tab_session_nonce: rand::random::<[u8; 32]>().to_vec(),
            requested_lease: LeaseMode::Exclusive,
            requested_capabilities: self.params.requested_capabilities.clone(),
            challenge_response: Vec::new(),
        }
    }

    fn verify_response(
        &self,
        response: &AttachResponse,
        request_digest: &[u8],
        channel: &VerifiedPeerContext,
    ) -> ActrResult<SessionSecret> {
        verify_attach_response(response, request_digest, &channel.peer_actr_public_key)
            .map_err(|error| ActrError::PermissionDenied(error.to_string()))?;
        if response.service.actr_id != self.service_actr_id {
            return Err(ActrError::PermissionDenied(
                "AttachResponse names a different Service".to_string(),
            ));
        }
        let secret: [u8; 32] = response.session_secret.as_slice().try_into().map_err(|_| {
            ActrError::PermissionDenied("AttachResponse carries no valid session secret".into())
        })?;
        Ok(SessionSecret::from_bytes(secret))
    }

    fn response_expiry(response: &AttachResponse, channel: &VerifiedPeerContext) -> u64 {
        response
            .lease
            .expires_at_epoch_secs
            .min(response.privacy.expires_at_epoch_secs)
            .min(channel.peer_credential_expires_at_epoch_secs)
    }

    fn expired_session_error() -> ActrError {
        ActrError::PermissionDenied(
            "actrium.session/v1:SessionExpired:the local session requires a fresh Attach"
                .to_string(),
        )
    }

    fn ensure_usable(state: &SessionState, now: u64) -> ActrResult<()> {
        if state.recovery_required || now >= state.expires_at_epoch_secs {
            Err(Self::expired_session_error())
        } else {
            Ok(())
        }
    }

    async fn start_heartbeat(self: &Arc<Self>, interval_ms: u32) {
        let interval = Duration::from_millis(u64::from(interval_ms.max(1)));
        let weak = Arc::downgrade(self);
        let handle = tokio::spawn(async move {
            let mut interval =
                crate::timer::interval(crate::timer::ids::ACTRIUM_SESSION_HEARTBEAT, interval);
            // The first tick fires immediately; skip it so the lease is
            // renewed on the Service-granted cadence, not at Attach time.
            interval.tick().await;
            loop {
                interval.tick().await;
                let Some(session) = weak.upgrade() else {
                    break;
                };
                let (request, channel) = {
                    let state = session.state.lock().await;
                    (
                        HeartbeatRequest {
                            session_id: state.session_id.clone(),
                            lease_epoch: state.lease_epoch,
                        },
                        state.channel.clone(),
                    )
                };
                match session
                    .session_rpc::<_, HeartbeatOutcome>("Heartbeat", &request, &channel)
                    .await
                {
                    Ok(outcome) => {
                        let mut state = session.state.lock().await;
                        if state.session_id == request.session_id
                            && state.lease_epoch == outcome.lease_epoch
                        {
                            state.expires_at_epoch_secs = outcome
                                .lease_expires_at_epoch_secs
                                .min(outcome.credential_expires_at_epoch_secs);
                        }
                    }
                    Err(error) => {
                        let message = error.to_string();
                        tracing::warn!(error = %message, "Actrium session heartbeat failed");
                        if message.contains("ChannelExpired") {
                            match session.resume().await {
                                Ok(()) => continue,
                                Err(error) => {
                                    tracing::warn!(error = %error, "Actrium session rollover failed");
                                }
                            }
                        }
                        if message.contains("SessionExpired")
                            || message.contains("SessionEpochMismatch")
                            || message.contains("ChannelExpired")
                        {
                            let mut state = session.state.lock().await;
                            if state.session_id == request.session_id
                                && state.lease_epoch == request.lease_epoch
                            {
                                state.recovery_required = true;
                            }
                            break;
                        }
                    }
                }
            }
        });
        *self.heartbeat.lock().await = Some(handle);
    }

    async fn business_envelope_with_graph(
        &self,
        route: &str,
        capability: &str,
        kind: MessageKind,
        payload: Vec<u8>,
        timeout: Duration,
        graph: Option<Arc<crate::topology::Graph>>,
    ) -> ActrResult<(RpcEnvelope, PendingCall, Arc<VerifiedPeerContext>)> {
        let state = self.state.lock().await.clone();
        let now = now_secs();
        Self::ensure_usable(&state, now)?;
        let mut request = BusinessRequest {
            session_id: state.session_id,
            lease_epoch: state.lease_epoch,
            service_actr_id: self.service_actr_id.clone(),
            channel_id: state.channel.channel_id.clone(),
            route: route.to_string(),
            capability: capability.to_string(),
            request_id: Uuid::new_v4().to_string(),
            issued_at: now,
            deadline: now.saturating_add(timeout.as_secs().max(1)),
            kind,
            idempotency_key: None,
            payload: payload.clone(),
            proof: Vec::new(),
        };
        request.sign(&state.secret);
        let mut metadata = business_metadata(&request);
        crate::topology::stamp(&mut metadata, graph.as_deref(), None);
        if matches!(kind, MessageKind::Request) {
            self.topology.remember_call(
                &self.service,
                &request.request_id,
                graph,
                RpcDeadline::from_timeout_ms(timeout.as_millis().min(i64::MAX as u128) as i64)?
                    .instant(),
            );
        }
        let pending = PendingCall {
            request: request.clone(),
            secret: state.secret,
        };
        Ok((
            RpcEnvelope {
                request_id: request.request_id,
                route_key: route.to_string(),
                direction: Some(match kind {
                    MessageKind::Request => Direction::Request as i32,
                    MessageKind::Tell => Direction::Tell as i32,
                    _ => unreachable!("only Request and Tell use business_envelope"),
                }),
                payload: Some(Bytes::from(payload)),
                timeout_ms: match kind {
                    MessageKind::Request => timeout.as_millis().min(i64::MAX as u128) as i64,
                    _ => 0,
                },
                metadata,
                ..Default::default()
            },
            pending,
            state.channel,
        ))
    }

    async fn call_with_graph(
        self: &Arc<Self>,
        route: &str,
        capability: &str,
        payload: Vec<u8>,
        timeout: Duration,
        graph: Option<Arc<crate::topology::Graph>>,
    ) -> ActrResult<Vec<u8>> {
        let (envelope, pending, channel) = self
            .business_envelope_with_graph(
                route,
                capability,
                MessageKind::Request,
                payload,
                timeout,
                graph,
            )
            .await?;
        let request_id = envelope.request_id.clone();
        let deadline = RpcDeadline::from_timeout_ms(envelope.timeout_ms)?;
        let _pending = PendingCallGuard::new(self.runtime.shared.clone(), request_id, pending);
        self.runtime
            .gate
            .send_request_on_verified_channel(&self.service, envelope, deadline, channel)
            .await
            .map(|bytes| bytes.to_vec())
    }

    async fn tell_with_graph(
        &self,
        route: &str,
        capability: &str,
        payload: Vec<u8>,
        graph: Option<Arc<crate::topology::Graph>>,
    ) -> ActrResult<()> {
        let (envelope, _pending, _) = self
            .business_envelope_with_graph(
                route,
                capability,
                MessageKind::Tell,
                payload,
                Duration::from_secs(1),
                graph,
            )
            .await?;
        self.runtime
            .gate
            .send_tell_with_type_until(
                &self.service,
                PayloadType::RpcReliable,
                envelope,
                RpcDeadline::from_duration(Duration::from_secs(30)),
            )
            .await
    }

    async fn send_data_chunk_with_graph(
        &self,
        route: &str,
        capability: &str,
        mut chunk: DataChunk,
        payload_type: PayloadType,
        timeout: Duration,
        graph: Option<Arc<crate::topology::Graph>>,
    ) -> ActrResult<()> {
        let state = self.state.lock().await.clone();
        let now = now_secs();
        Self::ensure_usable(&state, now)?;
        let request_id = format!("{}:{}", chunk.stream_id, chunk.sequence);
        let mut request = BusinessRequest {
            session_id: state.session_id,
            lease_epoch: state.lease_epoch,
            service_actr_id: self.service_actr_id.clone(),
            channel_id: state.channel.channel_id.clone(),
            route: route.to_string(),
            capability: capability.to_string(),
            request_id,
            issued_at: now,
            deadline: now.saturating_add(timeout.as_secs().max(1)),
            kind: MessageKind::StreamChunk,
            idempotency_key: None,
            payload: chunk.payload.to_vec(),
            proof: Vec::new(),
        };
        request.sign(&state.secret);

        chunk.metadata.retain(|entry| {
            !matches!(
                entry.key.as_str(),
                metadata::SESSION_ID
                    | metadata::LEASE_EPOCH
                    | metadata::SERVICE_ACTR_ID
                    | metadata::CHANNEL_ID
                    | metadata::CAPABILITY
                    | metadata::ROUTE
                    | metadata::ISSUED_AT
                    | metadata::DEADLINE
                    | metadata::IDEMPOTENCY_KEY
                    | metadata::PROOF
            )
        });
        crate::topology::stamp(&mut chunk.metadata, graph.as_deref(), None);
        chunk.metadata.extend(business_metadata(&request));
        chunk.metadata.push(MetadataEntry {
            key: metadata::ROUTE.to_string(),
            value: route.to_string(),
        });

        let stream_id = chunk.stream_id.clone();
        let operation_id = format!("{stream_id}#{}", chunk.sequence);
        self.runtime
            .gate
            .send_data_chunk_until(
                &self.service,
                payload_type,
                &stream_id,
                Bytes::from(chunk.encode_to_vec()),
                RpcDeadline::from_duration(timeout),
                &operation_id,
            )
            .await
    }

    /// Call a peer Service route with a session-signed request. The response
    /// proof is verified by the shared inbound guard before this future resolves.
    ///
    /// When forwarding from a spawned child task on a topology-constrained
    /// node, callers must bind the originating request topology explicitly via
    /// [`Self::for_context`] or [`Self::for_invocation`]; unbound calls fail
    /// closed with `PermissionDenied` instead of degrading to standalone traffic.
    pub async fn call(
        self: &Arc<Self>,
        route: &str,
        capability: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> ActrResult<Vec<u8>> {
        let graph = self.topology.resolve_session_graph()?;
        self.call_with_graph(route, capability, payload, timeout, graph)
            .await
    }

    /// Fire-and-forget tell with a session-signed request. No response proof
    /// exists for tells; the Service enforces the same Guard admission.
    ///
    /// When forwarding from a spawned child task on a topology-constrained
    /// node, callers must bind the originating request topology explicitly via
    /// [`Self::for_context`] or [`Self::for_invocation`]; unbound tells fail
    /// closed with `PermissionDenied` instead of degrading to standalone traffic.
    pub async fn tell(&self, route: &str, capability: &str, payload: Vec<u8>) -> ActrResult<()> {
        let graph = self.topology.resolve_session_graph()?;
        self.tell_with_graph(route, capability, payload, graph)
            .await
    }

    /// Send a stream chunk to this session's Service. Session metadata is
    /// generated by the Host and replaces any caller-supplied proof fields;
    /// the signed route and sequence are the same values checked by the Guard.
    ///
    /// When forwarding from a spawned child task on a topology-constrained
    /// node, callers must bind the originating request topology explicitly via
    /// [`Self::for_context`] or [`Self::for_invocation`]; unbound chunks fail
    /// closed with `PermissionDenied` instead of degrading to standalone traffic.
    pub async fn send_data_chunk(
        &self,
        route: &str,
        capability: &str,
        chunk: DataChunk,
        payload_type: PayloadType,
        timeout: Duration,
    ) -> ActrResult<()> {
        let graph = self.topology.resolve_session_graph()?;
        self.send_data_chunk_with_graph(route, capability, chunk, payload_type, timeout, graph)
            .await
    }

    /// Resume the lease over a freshly authenticated channel after a
    /// reconnect. No-op when the current channel generation is unchanged.
    pub async fn resume(&self) -> ActrResult<()> {
        Self::ensure_usable(&self.state.lock().await.clone(), now_secs())?;
        // Wait for the replacement *outside* the lease transition. This can
        // take the whole recovery window, and `detach` must not queue behind a
        // background migration while it does.
        let (_, channel) = self
            .runtime
            .wait_for_verified_context(&self.service, Some(self.session_transport))
            .await?;
        let _transition = self.lease_transition.lock().await;
        // Revalidate now that the transition is held: the lease may have
        // expired, or already moved onto this channel, during the wait.
        let previous = self.state.lock().await.clone();
        Self::ensure_usable(&previous, now_secs())?;
        if previous.channel == channel {
            return Ok(());
        }
        let mut request = ResumeRequest {
            session_id: previous.session_id,
            lease_epoch: previous.lease_epoch,
            channel_id: channel.channel_id.clone(),
            channel_transcript_digest: channel.transcript_digest.clone(),
            session_proof: Vec::new(),
        };
        request.session_proof = resume_proof(previous.secret.as_bytes(), &request);
        let response: AttachResponse = self.session_rpc("Resume", &request, &channel).await?;
        let secret = self.verify_response(&response, &resume_digest(&request), &channel)?;
        *self.state.lock().await = SessionState {
            session_id: response.session_id.clone(),
            lease_epoch: response.lease_epoch,
            secret,
            channel: channel.clone(),
            expires_at_epoch_secs: Self::response_expiry(&response, &channel),
            recovery_required: false,
        };
        Ok(())
    }

    /// Take over another peer's exclusive lease. The caller must be
    /// authorized by the Service's takeover policy; the proof binds the old
    /// lease to the complete new Attach request.
    pub async fn takeover(self: &Arc<Self>, session_id: &str, lease_epoch: u64) -> ActrResult<()> {
        let _transition = self.lease_transition.lock().await;
        let (_, channel) = self
            .runtime
            .wait_for_verified_context(&self.service, Some(self.session_transport))
            .await?;
        let mut attach = self.attach_request(&channel);
        sign_attach_request(&mut attach, &self.actr_signing_key);
        let request_digest = attach_request_digest(&attach);
        let mut takeover = TakeoverRequest {
            session_id: session_id.to_string(),
            lease_epoch,
            requesting_front_actr_id: self.front_actr_id.clone(),
            takeover_proof: Vec::new(),
        };
        use ed25519_dalek::Signer as _;
        takeover.takeover_proof = self
            .actr_signing_key
            .sign(&takeover_signing_bytes(&takeover, &attach))
            .to_bytes()
            .to_vec();
        let response: AttachResponse = self
            .session_rpc("Takeover", &TakeoverPayload { takeover, attach }, &channel)
            .await?;
        let secret = self.verify_response(&response, &request_digest, &channel)?;
        *self.state.lock().await = SessionState {
            session_id: response.session_id.clone(),
            lease_epoch: response.lease_epoch,
            secret,
            channel: channel.clone(),
            expires_at_epoch_secs: Self::response_expiry(&response, &channel),
            recovery_required: false,
        };
        self.restart_heartbeat(response.lease.heartbeat_interval_ms)
            .await;
        Ok(())
    }

    async fn restart_heartbeat(self: &Arc<Self>, interval_ms: u32) {
        if let Some(handle) = self.heartbeat.lock().await.take() {
            handle.abort();
        }
        self.start_heartbeat(interval_ms).await;
    }

    /// Move the lease onto the authenticated replacement channel *before* the
    /// old one expires, rather than waiting for a heartbeat to come back with
    /// `ChannelExpired`.
    ///
    /// The heartbeat alone cannot guarantee this: with a 300-second
    /// certificate, rotation starts around second 240, and a 180-second
    /// heartbeat would only notice the retired channel around second 360 — by
    /// which time the old lease has expired and `resume` refuses it, forcing a
    /// fresh Attach. `resume` is a no-op while the channel is unchanged, so
    /// polling inside this window costs nothing until there is a replacement
    /// to migrate to.
    /// One migration attempt inside the window. Waiting for the replacement
    /// needs only the runtime and the peer identity, and neither owns the
    /// lease, so a caller dropping the last session handle during that wait
    /// abandons the lease instead of having this worker extend it once the
    /// replacement authenticates. Returns false once the session is gone.
    async fn migrate_lease_when_ready(
        weak: &std::sync::Weak<Self>,
        runtime: &Arc<PeerRuntime>,
        service: &ActrId,
        transport: ConnType,
    ) -> bool {
        let replacement = runtime
            .wait_for_verified_context(service, Some(transport))
            .await;
        let Some(session) = weak.upgrade() else {
            return false;
        };
        if replacement.is_ok() {
            if let Err(error) = session.resume().await {
                tracing::debug!(error = %error, "Actrium lease migration is not ready yet");
            }
        }
        true
    }

    async fn start_lease_migration(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let runtime = self.runtime.clone();
        let service = self.service.clone();
        let transport = self.session_transport;
        let handle = tokio::spawn(async move {
            loop {
                // Hold the session only for this state read. Neither the
                // timer wait nor the channel recovery wait below may keep it
                // alive after the caller dropped its last handle.
                let (expires_at, recovery_required) = {
                    let Some(session) = weak.upgrade() else {
                        break;
                    };
                    let state = session.state.lock().await;
                    (state.expires_at_epoch_secs, state.recovery_required)
                };
                if recovery_required {
                    // The heartbeat gave up on this session; the caller
                    // re-Attaches instead of migrating a dead lease.
                    return;
                }
                let now = now_secs();
                let window_opens_at = expires_at.saturating_sub(LEASE_MIGRATION_LEAD_SECS);
                let delay = if now >= expires_at {
                    // Expired but not yet abandoned: the heartbeat's recovery
                    // path owns the deadline, so just re-check shortly.
                    LEASE_MIGRATION_POLL
                } else if now < window_opens_at {
                    Duration::from_secs(window_opens_at - now)
                } else {
                    // Inside the window: migrate as soon as the replacement
                    // authenticates, whatever the heartbeat interval is.
                    if !Self::migrate_lease_when_ready(&weak, &runtime, &service, transport).await {
                        break;
                    }
                    LEASE_MIGRATION_POLL
                };
                crate::timer::sleep(crate::timer::ids::ACTRIUM_SESSION_LEASE_MIGRATION, delay)
                    .await;
            }
        });
        *self.lease_migration.lock().await = Some(handle);
    }

    /// Release the lease immediately and stop the heartbeat.
    pub async fn detach(&self) -> ActrResult<()> {
        let _transition = self.lease_transition.lock().await;
        let (request, channel) = {
            let state = self.state.lock().await;
            (
                DetachRequest {
                    session_id: state.session_id.clone(),
                    lease_epoch: state.lease_epoch,
                },
                state.channel.clone(),
            )
        };
        let payload = serde_json::to_vec(&request)
            .map_err(|error| ActrError::Internal(format!("session encoding failed: {error}")))?;
        self.session_rpc_bytes("Detach", payload, &channel).await?;
        self.state.lock().await.recovery_required = true;
        if let Some(handle) = self.heartbeat.lock().await.take() {
            handle.abort();
        }
        if let Some(handle) = self.lease_migration.lock().await.take() {
            handle.abort();
        }
        Ok(())
    }
}

impl ActrRef {
    /// Unregister a local stream callback.
    pub async fn unregister_stream(&self, stream_id: &str) -> ActrResult<()> {
        self.app_context().await.unregister_stream(stream_id).await
    }

    /// Attach over the preferred verified Actr channel. The session keeps
    /// its selected transport when resuming after a reconnect.
    /// Requires `Node<Attached>::with_actrium_service` before registration.
    pub async fn attach_actrium(
        &self,
        service: &ActrId,
        params: ActriumAttachParams,
    ) -> ActrResult<Arc<ActriumPeerSession>> {
        self.attach_actrium_on_transport(service, params, None)
            .await
    }

    /// Attach over an authenticated WebRTC connection (direct ICE or TURN).
    /// Resume and takeover on this session also require a verified WebRTC wire.
    pub async fn attach_actrium_over_webrtc(
        &self,
        service: &ActrId,
        params: ActriumAttachParams,
    ) -> ActrResult<Arc<ActriumPeerSession>> {
        self.attach_actrium_on_transport(service, params, Some(ConnType::WebRTC))
            .await
    }

    async fn attach_actrium_on_transport(
        &self,
        service: &ActrId,
        params: ActriumAttachParams,
        required_transport: Option<ConnType>,
    ) -> ActrResult<Arc<ActriumPeerSession>> {
        let runtime = self.shared.peer_runtime.clone().ok_or_else(|| {
            ActrError::InvalidArgument(
                "the node is not configured for Actrium sessions; call with_actrium_service before registration"
                    .to_string(),
            )
        })?;
        let (session_transport, channel) = runtime
            .wait_for_verified_context(service, required_transport)
            .await?;
        let actr_signing_key =
            ed25519_dalek::SigningKey::from_bytes(&self.shared.actr_signer.signing_key_bytes());
        let session = Arc::new(ActriumPeerSession {
            topology: self
                .shared
                .bootstrap_ctx_builder
                .data_chunk_registry
                .topology
                .clone(),
            runtime,
            service: service.clone(),
            front_actr_id: self.actr_id().to_string_repr(),
            service_actr_id: service.to_string_repr(),
            params,
            actr_signing_key,
            state: Mutex::new(SessionState {
                session_id: String::new(),
                lease_epoch: 0,
                secret: SessionSecret::from_bytes([0; 32]),
                channel: channel.clone(),
                expires_at_epoch_secs: u64::MAX,
                recovery_required: false,
            }),
            session_transport,
            lease_transition: Mutex::new(()),
            heartbeat: Mutex::new(None),
            lease_migration: Mutex::new(None),
        });
        let mut attach = session.attach_request(&channel);
        sign_attach_request(&mut attach, &session.actr_signing_key);
        let response: AttachResponse = session.session_rpc("Attach", &attach, &channel).await?;
        let secret =
            session.verify_response(&response, &attach_request_digest(&attach), &channel)?;
        *session.state.lock().await = SessionState {
            session_id: response.session_id.clone(),
            lease_epoch: response.lease_epoch,
            secret,
            channel: channel.clone(),
            expires_at_epoch_secs: ActriumPeerSession::response_expiry(&response, &channel),
            recovery_required: false,
        };
        session
            .start_heartbeat(response.lease.heartbeat_interval_ms)
            .await;
        session.start_lease_migration().await;
        Ok(session)
    }
}

pub(crate) fn business_metadata(request: &BusinessRequest) -> Vec<MetadataEntry> {
    let mut entries = vec![
        (metadata::SESSION_ID, request.session_id.clone()),
        (metadata::LEASE_EPOCH, request.lease_epoch.to_string()),
        (metadata::SERVICE_ACTR_ID, request.service_actr_id.clone()),
        (metadata::CHANNEL_ID, request.channel_id.clone()),
        (metadata::CAPABILITY, request.capability.clone()),
        (metadata::ISSUED_AT, request.issued_at.to_string()),
        (metadata::DEADLINE, request.deadline.to_string()),
        (metadata::PROOF, hex::encode(&request.proof)),
    ]
    .into_iter()
    .map(|(key, value)| MetadataEntry {
        key: key.to_string(),
        value,
    })
    .collect::<Vec<_>>();
    if let Some(key) = &request.idempotency_key {
        entries.push(MetadataEntry {
            key: metadata::IDEMPOTENCY_KEY.to_string(),
            value: key.clone(),
        });
    }
    entries
}
