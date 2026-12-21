//! ActrRef - Lightweight reference to a running Actr
//!
//! # Key Characteristics
//!
//! - **Cloneable**: Can be shared across tasks
//! - **Lightweight**: Contains only an `Arc` to shared state
//! - **Auto-cleanup**: Last `ActrRef` drop triggers resource cleanup
//!
//! # Usage
//!
//! ```rust,ignore
//! let actr = Node::from_config_file("actr.toml")
//!     .await?
//!     .attach(&package)
//!     .await?
//!     .register(&issuer_endpoint)
//!     .await?
//!     .start()
//!     .await?;
//!
//! println!("actr id = {:?}", actr.actr_id());
//!
//! // Wait for process signals and then perform a graceful shutdown.
//! actr.wait_for_ctrl_c_and_shutdown().await?;
//! ```
//!
//! The typestate chain is `Node<Init> → Node<Attached> → Node<Registered>
//! → ActrRef`. `Node::from_hyper` is the escape hatch when you need to own
//! `HyperConfig` construction yourself.

use crate::context::{BootstrapContextBuilder, RuntimeContext};
use crate::lifecycle::CredentialState;
use crate::lifecycle::session_state::SessionState;
use actr_framework::{Context as _, Dest};
use actr_protocol::{ActrError, ActrId, ActrResult, ActrType, RpcRequest};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const TASK_SHUTDOWN_MARGIN: Duration = Duration::from_secs(5);
const TASK_SHUTDOWN_TIMEOUT: Duration =
    crate::lifecycle::RECOVERY_TEARDOWN_DEADLINE.saturating_add(TASK_SHUTDOWN_MARGIN);

/// Shared state between all `ActrRef` clones
///
/// This is an internal implementation detail. When the last `ActrRef` is dropped,
/// this struct's `Drop` impl will trigger shutdown and cleanup all resources.
pub(crate) struct ActrRefShared {
    /// Actr ID (stored for fast access; `session_state` is the source of truth
    /// when available).
    pub(crate) actr_id: ActrId,
    /// Builder used to materialize application-side runtime contexts on demand.
    pub(crate) bootstrap_ctx_builder: BootstrapContextBuilder,
    /// Current credential state for building application-side contexts
    /// (legacy — being replaced by `session_state`).
    pub(crate) credential_state: CredentialState,
    /// Unified session state (replaces `credential_state` + scattered identity
    /// when set). `None` during transition; will become required.
    pub(crate) session_state: Option<SessionState>,
    /// Shutdown signal
    pub(crate) shutdown_token: CancellationToken,
    #[cfg(feature = "wasm-engine")]
    pub(crate) wasm_recovery_failed: Option<CancellationToken>,
    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) oci: Option<Arc<crate::oci::Admission>>,
    /// Background task handles (receive loops, WebRTC coordinator, etc.)
    pub(crate) task_handles: Mutex<Vec<JoinHandle<()>>>,
    /// RTC connection manager backing the status query/list/subscribe APIs.
    pub(crate) rtc_manager: Option<Arc<crate::wire::webrtc::rtc::manager::RtcConnectionManager>>,
    /// Long-term Actr signer used by the Actrium Attach protocol. Keeping it
    /// inside the trusted runtime prevents hosts and workloads from supplying a
    /// key that differs from the registration and channel identity.
    pub(crate) actr_signer: Arc<crate::issuer_client::FileActrKeySigner>,
    pub(crate) verifier: std::sync::OnceLock<Arc<crate::verifier::Client>>,
    /// Actrium peer runtime, present when the node was configured with
    /// `with_actrium_service` and the PeerGate started successfully.
    pub(crate) peer_runtime: Option<Arc<crate::actrium::peer::PeerRuntime>>,
}

/// ActrRef - Lightweight reference to a running Actr
///
/// This is the primary handle returned by `ActrNode::start()`.
pub struct ActrRef {
    pub(crate) shared: Arc<ActrRefShared>,
}

impl Clone for ActrRef {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl ActrRef {
    /// Attach one Front tab's topology to this node, including its future sessions.
    pub fn bind_tab_topology(&self, tab: Arc<crate::topology::TabTopology>) -> ActrResult<()> {
        self.shared
            .bootstrap_ctx_builder
            .data_chunk_registry
            .topology
            .tab
            .set(tab)
            .map_err(|_| ActrError::InvalidArgument("Front topology already bound".into()))
    }

    /// Get Actr ID (cloned from the current session snapshot when
    /// `SessionState` is available, otherwise from the stored field).
    ///
    /// This is now a cloned value, not a reference — the identity can
    /// change across a hard rebind, and callers should always read the
    /// current value, not a stale reference.
    pub fn actr_id(&self) -> ActrId {
        if let Some(ref session_state) = self.shared.session_state
            && let Some(actr_id) = session_state.actr_id_sync()
        {
            return actr_id;
        }
        self.shared.actr_id.clone()
    }

    /// Get a reference to the actr ID (legacy — prefer `actr_id()` clone).
    pub fn actr_id_ref(&self) -> &ActrId {
        &self.shared.actr_id
    }

    /// Return a clone of the `SessionState` handle, if set.
    pub fn session_state(&self) -> Option<SessionState> {
        self.shared.session_state.clone()
    }

    /// Query one peer's current WebRTC state. Returns
    /// `None` when the peer has no controller or RTC has not been initialized.
    pub async fn get_rtc_peer_status(
        &self,
        peer: &ActrId,
    ) -> Option<actr_framework::WebRtcPeerState> {
        let manager = self.shared.rtc_manager.as_ref()?;
        manager.get_snapshot(peer).await.map(|s| s.to_public())
    }

    /// List every current peer's WebRTC state; empty when no peers are registered.
    pub async fn list_rtc_peer_statuses(&self) -> Vec<actr_framework::WebRtcPeerState> {
        match self.shared.rtc_manager.as_ref() {
            Some(manager) => manager
                .list_snapshots()
                .await
                .iter()
                .map(|s| s.to_public())
                .collect(),
            None => Vec::new(),
        }
    }

    /// Subscribe to one peer's WebRTC state changes.
    /// The receiver replays the current state immediately on subscribe (RFC:
    /// "SUBSCRIBE MUST replay the latest Snapshot immediately"). Returns
    /// `None` when the peer has no controller or RTC has not been initialized.
    pub async fn subscribe_rtc_peer_status(
        &self,
        peer: &ActrId,
    ) -> Option<tokio::sync::watch::Receiver<actr_framework::WebRtcPeerState>> {
        let manager = self.shared.rtc_manager.as_ref()?;
        manager.subscribe_public(peer).await
    }

    /// Call the local workload with a typed RPC request.
    ///
    /// Convenience wrapper around `app_context().call(&Dest::Workload, request, timeout_ms)`.
    /// Use this from app-side code to invoke the local guest workload.
    pub async fn call<R: RpcRequest>(
        &self,
        request: R,
        timeout_ms: i64,
    ) -> ActrResult<R::Response> {
        self.app_context()
            .await
            .call(&Dest::Workload, request, timeout_ms)
            .await
    }

    /// Call a remote actr directly with a typed RPC request.
    ///
    /// Convenience wrapper around
    /// `app_context().call(&Dest::Peer(target), request, timeout_ms)`.
    /// Use this when the client has no local guest workload and calls the remote actr directly.
    pub async fn call_remote<R: RpcRequest>(
        &self,
        target: ActrId,
        request: R,
        timeout_ms: i64,
    ) -> ActrResult<R::Response> {
        self.app_context()
            .await
            .call(&Dest::Peer(target), request, timeout_ms)
            .await
    }

    /// Discover route candidates for the given actr type.
    ///
    /// Returns up to `count` actr IDs registered under `target_type`.
    /// Convenience wrapper for app-side discovery without holding a `RuntimeContext`.
    ///
    /// Note: The signaling protocol currently returns one candidate per request.
    /// This method will make up to `count` requests to collect multiple unique candidates.
    pub async fn discover_route_candidates(
        &self,
        target_type: &ActrType,
        count: usize,
    ) -> ActrResult<Vec<ActrId>> {
        let ctx = self.app_context().await;
        let mut results = Vec::with_capacity(count);

        for _ in 0..count {
            match ctx.discover_route_candidate(target_type).await {
                Ok(id) => {
                    if !results.contains(&id) {
                        results.push(id);
                    }
                }
                Err(e) => {
                    // Return partial results if we have any, otherwise propagate error
                    if results.is_empty() {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        Ok(results)
    }

    /// Look up candidates for an exact type from the system's accepted App
    /// Profile in one signaling request. The signaling ACL applies even
    /// when the Front workload has no direct dependency on this type.
    pub async fn discover_profile_candidates(
        &self,
        target_type: &ActrType,
        count: u32,
    ) -> ActrResult<Vec<ActrId>> {
        self.app_context()
            .await
            .discover_candidates(target_type, count, false)
            .await
    }

    /// Find the Service for `package_type` in this Realm.
    ///
    /// See [`RuntimeContext::discover_service`].
    pub async fn discover_service(&self, package_type: &ActrType) -> ActrResult<ActrId> {
        self.app_context()
            .await
            .discover_service(package_type)
            .await
    }

    /// Open a usable RPC channel to a discovered Actr without sending an RPC.
    pub async fn prepare_peer_rpc(&self, peer: &ActrId, timeout_ms: i64) -> ActrResult<()> {
        self.app_context()
            .await
            .prepare_peer_rpc(peer, timeout_ms)
            .await
    }

    /// Create an application-side runtime context bound to this running actr.
    ///
    /// When `SessionState` is available, the context is built from the
    /// current snapshot (so soft renews propagate automatically). Otherwise
    /// falls back to the legacy `credential_state`.
    pub async fn app_context(&self) -> RuntimeContext {
        if let Some(ref ss) = self.shared.session_state {
            let credential = ss.credential().await;
            let actr_id = ss.actr_id().await;
            self.shared
                .bootstrap_ctx_builder
                .build_bootstrap(&actr_id, &credential)
        } else {
            let credential = self.shared.credential_state.credential().await;
            self.shared
                .bootstrap_ctx_builder
                .build_bootstrap(&self.shared.actr_id, &credential)
        }
    }

    /// Trigger Actr shutdown
    ///
    /// This signals the Actr to stop, but does not wait for completion.
    /// Use `wait_for_shutdown()` to wait for cleanup to finish.
    pub fn shutdown(&self) {
        tracing::info!(
            "🛑 Shutdown requested for Actr {}",
            actr_protocol::ActrId::to_string_repr(&self.shared.actr_id)
        );
        self.shared.shutdown_token.cancel();
    }

    /// Wait for Actr to fully shutdown
    ///
    /// This waits for the shutdown signal to be triggered.
    /// All background tasks will be aborted when the last `ActrRef` is dropped.
    pub async fn wait_for_shutdown(&self) {
        self.shared.shutdown_token.cancelled().await;
        // Take ownership of the current handles so we can await them as Futures.
        let mut guard = self.shared.task_handles.lock().await;
        let handles = std::mem::take(&mut *guard);
        drop(guard);
        tracing::debug!("Waiting for tasks to complete: {:?}", handles.len());

        // All tasks run concurrently after cancellation. Give the reconciler
        // one shared outer join budget beyond its policy-owned teardown
        // deadline, then abort and join anything still outstanding.
        let deadline = tokio::time::Instant::now() + TASK_SHUTDOWN_TIMEOUT;
        for handle in handles {
            wait_for_task_shutdown(handle, deadline).await;
        }
    }

    /// Check if Actr is shutting down
    pub fn is_shutting_down(&self) -> bool {
        self.shared.shutdown_token.is_cancelled()
    }

    /// This consumes the `ActrRef` and waits for signal (Ctrl+C / SIGTERM),
    /// then triggers shutdown.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let actr = node.start().await?;
    /// actr.wait_for_ctrl_c_and_shutdown().await?;
    /// ```
    pub async fn wait_for_ctrl_c_and_shutdown(self) -> ActrResult<()> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};

            let mut sigint = signal(SignalKind::interrupt()).map_err(|e| {
                ActrError::Unavailable(format!("Signal handler error (SIGINT): {e}"))
            })?;
            let mut sigterm = signal(SignalKind::terminate()).map_err(|e| {
                ActrError::Unavailable(format!("Signal handler error (SIGTERM): {e}"))
            })?;

            tokio::select! {
                _ = sigint.recv() => tracing::info!("📡 Received SIGINT (Ctrl+C) signal"),
                _ = sigterm.recv() => tracing::info!("📡 Received SIGTERM signal"),
                _ = self.shared.shutdown_token.cancelled() => {}
            }
        }

        #[cfg(not(unix))]
        {
            tokio::select! {
                result = tokio::signal::ctrl_c() => {
                    result.map_err(|e| ActrError::Unavailable(format!("Ctrl+C signal error: {e}")))?;
                    tracing::info!("📡 Received Ctrl+C signal");
                }
                _ = self.shared.shutdown_token.cancelled() => {}
            }
        }

        self.shutdown();
        self.wait_for_shutdown().await;
        #[cfg(feature = "wasm-engine")]
        if self
            .shared
            .wasm_recovery_failed
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(ActrError::Unavailable("WASM guest recovery failed".into()));
        }
        #[cfg(all(
            feature = "oci-engine",
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        if let Some(error) = self.shared.oci.as_ref().and_then(|oci| oci.failure_error()) {
            return Err(error);
        }
        Ok(())
    }
}

async fn wait_for_task_shutdown(mut handle: JoinHandle<()>, deadline: tokio::time::Instant) {
    let sleep = crate::timer::sleep_until(crate::timer::ids::ACTR_REF_TASK_SHUTDOWN, deadline);
    tokio::pin!(sleep);

    tokio::select! {
        res = &mut handle => {
            match res {
                Ok(_) => tracing::debug!("Task completed"),
                Err(e) => tracing::error!("Task failed: {:?}", e),
            }
        }
        _ = sleep => {
            tracing::warn!(
                timeout_ms = TASK_SHUTDOWN_TIMEOUT.as_millis() as u64,
                "Task exceeded the actr shutdown deadline, aborting"
            );
            handle.abort();
            match handle.await {
                Ok(_) => tracing::debug!("Task completed while cancellation was applied"),
                Err(e) if e.is_cancelled() => tracing::debug!("Task abort completed"),
                Err(e) => tracing::error!("Task failed while being aborted: {:?}", e),
            }
        }
    }
}

impl Drop for ActrRefShared {
    fn drop(&mut self) {
        tracing::info!(
            "🧹 ActrRefShared dropping - cleaning up Actr {}",
            actr_protocol::ActrId::to_string_repr(&self.actr_id)
        );

        // Break stream callback ownership cycles even if a background task
        // cannot be joined synchronously from Drop. The Inner-side cleanup
        // guard remains the fallback for startup failures and other exits.
        self.bootstrap_ctx_builder.clear_data_chunk_callbacks();

        // Cancel shutdown token
        self.shutdown_token.cancel();
        // Abort all background tasks (best-effort)
        if let Ok(mut handles) = self.task_handles.try_lock() {
            for handle in handles.drain(..) {
                handle.abort();
            }
        } else {
            tracing::warn!(
                "⚠️ Failed to lock task_handles mutex during Drop; some tasks may still be running"
            );
        }

        tracing::debug!(
            "✅ All background tasks aborted for Actr {}",
            actr_protocol::ActrId::to_string_repr(&self.actr_id)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test(start_paused = true)]
    async fn task_shutdown_budget_outlives_recovery_teardown_contract() {
        assert!(
            TASK_SHUTDOWN_TIMEOUT > crate::lifecycle::RECOVERY_TEARDOWN_DEADLINE,
            "the outer task owner must not preempt the supervisor's teardown deadline"
        );

        let completed = Arc::new(AtomicBool::new(false));
        let completed_in_task = completed.clone();
        let handle = tokio::spawn(async move {
            crate::timer::sleep(
                crate::timer::ids::ACTR_REF_TASK_SHUTDOWN,
                crate::lifecycle::RECOVERY_TEARDOWN_DEADLINE + Duration::from_secs(1),
            )
            .await;
            completed_in_task.store(true, Ordering::SeqCst);
        });
        let deadline = tokio::time::Instant::now() + TASK_SHUTDOWN_TIMEOUT;
        let waiter = tokio::spawn(wait_for_task_shutdown(handle, deadline));

        tokio::task::yield_now().await;
        tokio::time::advance(crate::lifecycle::RECOVERY_TEARDOWN_DEADLINE).await;
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "the task owner aborted work at the supervisor's own deadline"
        );

        tokio::time::advance(Duration::from_secs(1)).await;
        waiter.await.expect("task waiter should finish cleanly");
        assert!(
            completed.load(Ordering::SeqCst),
            "work finishing inside the outer margin was aborted"
        );
    }
}
