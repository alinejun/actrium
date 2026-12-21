//! Per-actr serial command runner.
//!
//! Replaces the node-global `Arc<tokio::sync::Mutex<Workload>>` serialization
//! point with a bounded command channel feeding a single owning runner task.
//! The runner takes ownership of the [`Workload`] (and, for package-backed
//! attaches, the underlying wasmtime `Store` / native guest ABI it wraps) and
//! processes commands **strictly one at a time, run-to-completion**. This
//! reproduces exactly the old "one big lock held across the whole guest call"
//! semantics — concurrent submitters queue, and each command runs alone — while
//! removing the shared lock and the self-lock hazard that came with it.
//!
//! ## Equivalence with the old `Mutex<Workload>`
//!
//! * A `tokio::sync::Mutex` is a single-owner FIFO fair queue whose guard spans
//!   the entire guest call. A bounded single-consumer mpsc channel is likewise
//!   FIFO, processes one command to completion before receiving the next, and
//!   blocks the sender (`send().await`) when full — the same back-pressure the
//!   old lock imposed on waiters. Capacity only bounds queue memory.
//! * All command kinds (dispatch / data-chunk / hook / lifecycle) travel the
//!   same channel, exactly as they all took the same lock before.
//! * Every caller still `await`s the reply oneshot to completion, so completion
//!   ordering, dedup write-back timing, mailbox reply-before-ack, and the
//!   at-least-once crash window are all bit-for-bit preserved.
//!
//! ## Self-lock elimination
//!
//! The old model deadlocked if a guest, mid-dispatch (lock held), registered a
//! data stream whose callback then tried to take the same lock. Here a callback
//! only appends a `DataChunk` command to the channel; it is enqueued behind the
//! in-flight dispatch and runs after it. The runner never sends to its own
//! channel during a guest call, so no self-deadlock is structurally possible.
//!
//! ## Panic containment
//!
//! Each command body runs under `catch_unwind`, matching the existing lifecycle
//! hook isolation ([`crate::lifecycle::hooks::call_lifecycle_hook`]). The serial
//! runner preserves the existing per-command isolation: a panic becomes an
//! `ActrError` reply and the runner continues. A native interleaved runner must
//! fail closed instead. Its `&self` futures may mutate shared state through
//! interior mutability before unwinding, so the triggering call receives
//! `Internal` and the runner then terminates, failing sibling and queued work
//! rather than reusing a potentially inconsistent actr instance.
//!
//! ## M5 evolution path (delivered — do not break this contract)
//!
//! B1 keeps the runner body a plain serial loop. M5 **delivered** the wasm
//! open-concurrency runner: the sole supported V2 `Wasm` workload in
//! `Interleaved` mode now
//! runs [`crate::wasm::WasmWorkloadV2::run_interleaved`], a resident
//! `store.run_concurrent(async |accessor| { … })` region that `select!`s new
//! commands off `cmd_rx` and pushes dispatches into a `FuturesUnordered` (the
//! M0 spike's proven shape). The stable contract that made that swap
//! transparent — and which MUST hold for the serial `run_loop` degradation to
//! stay bit-for-bit B1 — is: [`ActrCmd`] variants carry fully-owned arguments,
//! `cmd_rx` is owned solely by the runner task (moved whole into the region
//! runner), and each reply is sent at the command's completion point. That
//! completion point is also where the ack / dedup callbacks hang. Do **not**
//! change [`ActrCmd`] / [`ActrHandle`] / `run_loop` shapes without preserving
//! these — the interleaved wasm runner reuses the *same* `cmd_rx` channel and
//! the *same* frozen `ActrCmd` variants.

use crate::context::RuntimeContext;
use crate::request_scope::{CancelReason, RequestScope};
use crate::workload::{
    HostAbiFn, InvocationContext, LinkedWorkloadHandle, PackageHookEvent, Workload,
};
use actr_protocol::{ActrError, ActrId, ActrResult, DataChunk, RpcEnvelope};
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::Instrument as _;

/// Bounded command-queue depth. Bounds queue memory only; a full queue makes
/// the sender `await` — the same waiting a lock contender did before.
const RUNNER_QUEUE_CAPACITY: usize = 64;

/// Uniform error surfaced when the runner task is gone (only reachable after
/// shutdown / drop of the actr). The old lock model had no equivalent state.
fn runner_terminated() -> ActrError {
    ActrError::Unavailable("actr runner terminated".to_string())
}

/// Which lifecycle hook a [`ActrCmd::Lifecycle`] drives.
#[derive(Debug, Clone, Copy)]
#[allow(clippy::enum_variant_names)]
pub(crate) enum LifecyclePhase {
    OnStart,
    OnReady,
    OnStop,
}

impl LifecyclePhase {
    pub(crate) fn panic_label(self) -> &'static str {
        match self {
            LifecyclePhase::OnStart => "on_start",
            LifecyclePhase::OnReady => "on_ready",
            LifecyclePhase::OnStop => "on_stop",
        }
    }
}

/// One unit of serialized work handed to the runner. Every variant carries
/// fully-owned arguments plus the caller's `tracing::Span` (so the guest call
/// stays a child of the caller's span across the task boundary) and a reply
/// channel the runner completes when the work finishes.
pub(crate) enum ActrCmd {
    Dispatch {
        envelope: RpcEnvelope,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: HostAbiFn,
        span: tracing::Span,
        reply: oneshot::Sender<ActrResult<Bytes>>,
    },
    DataChunk {
        chunk: DataChunk,
        sender: ActrId,
        invocation: InvocationContext,
        host_abi: HostAbiFn,
        span: tracing::Span,
        reply: oneshot::Sender<ActrResult<()>>,
    },
    Hook {
        event: PackageHookEvent,
        context: Option<RuntimeContext>,
        invocation: InvocationContext,
        host_abi: HostAbiFn,
        span: tracing::Span,
        reply: oneshot::Sender<ActrResult<()>>,
    },
    Lifecycle {
        phase: LifecyclePhase,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: HostAbiFn,
        span: tracing::Span,
        reply: oneshot::Sender<ActrResult<()>>,
    },
    /// Deterministic teardown. The runner breaks its loop immediately; any
    /// commands still queued behind this one have their reply oneshots dropped,
    /// so their senders observe [`runner_terminated`]. Production graceful
    /// teardown sends this command after closing dispatch admission; dropping
    /// the handle is the forced fallback and aborts the owning task.
    Shutdown { done: Option<oneshot::Sender<()>> },
}

impl ActrCmd {
    /// A command whose caller disappeared before execution must not enter guest
    /// code. `Shutdown` is intentionally never skipped: it controls runner
    /// ownership rather than merely replying to a caller.
    fn reply_is_closed(&self) -> bool {
        match self {
            ActrCmd::Dispatch { reply, .. } => reply.is_closed(),
            ActrCmd::DataChunk { reply, .. } => reply.is_closed(),
            ActrCmd::Hook { reply, .. } => reply.is_closed(),
            ActrCmd::Lifecycle { reply, .. } => reply.is_closed(),
            ActrCmd::Shutdown { .. } => false,
        }
    }

    #[cfg(feature = "wasm-engine")]
    pub(crate) fn reject(self, error: ActrError) {
        match self {
            Self::Dispatch { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::DataChunk { reply, .. }
            | Self::Hook { reply, .. }
            | Self::Lifecycle { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Shutdown { done } => {
                if let Some(done) = done {
                    let _ = done.send(());
                }
            }
        }
    }

    /// Queued dispatch work whose request scope ended (root cancellation or
    /// deadline) must not enter guest code (#390). Unlike
    /// [`ActrCmd::reply_is_closed`], the reply stays open — the runner
    /// answers `TimedOut` so the caller's continuation finishes explicitly.
    /// Scoped cancellation never poisons the runner.
    fn dispatch_scope_cancelled(&self) -> bool {
        match self {
            ActrCmd::Dispatch { ctx, .. } => {
                ctx.scope.as_ref().is_some_and(|scope| !scope.is_active())
            }
            _ => false,
        }
    }
}

/// Cheap, `&self` handle to the runner task. Held behind an `Arc` on the node.
/// Deferred host callbacks retain only `Weak` references so they cannot form an
/// ownership cycle; dropping the final strong handle aborts the owning task and
/// drops the `Workload` (and its `Store`).
pub(crate) struct ActrHandle {
    #[cfg(feature = "wasm-engine")]
    egress_broker: Option<Arc<crate::egress::EgressBroker>>,
    #[cfg(feature = "wasm-engine")]
    wasm_recovery: Option<Arc<crate::wasm::WasmRecovery>>,
    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    oci: Option<Arc<crate::oci::Admission>>,
    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    oci_observations: Option<mpsc::Sender<ActrCmd>>,
    tx: mpsc::Sender<ActrCmd>,
    join: std::sync::Mutex<Option<JoinHandle<()>>>,
    abort: tokio::task::AbortHandle,
    /// Admission gate for ordinary actr commands. Shutdown takes the write
    /// side, which waits for every earlier send to finish and rejects every
    /// later dispatch / stream / hook command; the privileged `on_stop` barrier
    /// can then be enqueued behind the complete admitted prefix.
    intake_open: RwLock<bool>,
}

impl std::fmt::Debug for ActrHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActrHandle").finish_non_exhaustive()
    }
}

impl ActrHandle {
    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn oci_admission(&self) -> Option<&Arc<crate::oci::Admission>> {
        self.oci.as_ref()
    }

    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn queue_oci_observation(
        &self,
        event: PackageHookEvent,
        context: RuntimeContext,
        invocation: InvocationContext,
        host_abi: HostAbiFn,
    ) -> bool {
        let Some(queue) = &self.oci_observations else {
            return false;
        };
        let (reply, receiver) = oneshot::channel();
        if queue
            .try_send(ActrCmd::Hook {
                event,
                context: Some(context),
                invocation,
                host_abi,
                span: tracing::Span::current(),
                reply,
            })
            .is_ok()
        {
            // The runner skips work with a closed reply channel.
            tokio::spawn(async move {
                let _ = receiver.await;
            });
        } else {
            tracing::warn!("OCI observation queue is full or closed");
        }
        true
    }

    #[cfg(feature = "wasm-engine")]
    pub(crate) fn egress_broker(&self) -> Option<&Arc<crate::egress::EgressBroker>> {
        self.egress_broker.as_ref()
    }

    #[cfg(feature = "wasm-engine")]
    pub(crate) fn wasm_recovery(&self) -> Option<&Arc<crate::wasm::WasmRecovery>> {
        self.wasm_recovery.as_ref()
    }

    async fn await_reply<T>(rx: oneshot::Receiver<ActrResult<T>>) -> ActrResult<T> {
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(runner_terminated()),
        }
    }

    /// Send a privileged command without consulting the ordinary-work intake
    /// gate. This is reserved for the ordered `on_stop` barrier and `Shutdown`.
    async fn call_raw<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<ActrResult<T>>) -> ActrCmd,
    ) -> ActrResult<T> {
        let (reply, rx) = oneshot::channel();
        if self.tx.send(make(reply)).await.is_err() {
            return Err(runner_terminated());
        }
        Self::await_reply(rx).await
    }

    /// Send ordinary work under ordered shutdown admission. The read guard is
    /// held through the channel send, so acquiring the write side proves that
    /// every pre-close sender has enqueued and every post-close sender rejects.
    async fn call_admitted<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<ActrResult<T>>) -> ActrCmd,
    ) -> ActrResult<T> {
        let (reply, rx) = oneshot::channel();
        let intake = self.intake_open.read().await;
        if !*intake {
            return Err(runner_terminated());
        }
        if self.tx.send(make(reply)).await.is_err() {
            return Err(runner_terminated());
        }
        // Only the enqueue belongs to admission. The shutdown barrier must not
        // wait on the command reply; FIFO in the runner channel plus the
        // interleaved runner's barrier drain provides completion ordering.
        drop(intake);
        Self::await_reply(rx).await
    }

    /// Stop accepting ordinary actr work and wait until every command that won
    /// admission has been enqueued. Lifecycle shutdown can then safely append
    /// privileged `on_stop` behind that complete prefix.
    pub(crate) async fn stop_intake(&self) {
        #[cfg(feature = "wasm-engine")]
        if let Some(recovery) = &self.wasm_recovery {
            recovery.stopping.cancel();
        }
        let mut intake = self.intake_open.write().await;
        *intake = false;
    }

    /// Dispatch one inbound RPC envelope. Mirrors the former
    /// `Workload::dispatch_envelope`.
    pub(crate) async fn dispatch_envelope(
        &self,
        envelope: RpcEnvelope,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<Bytes> {
        let host_abi = host_abi.clone();
        let span = tracing::Span::current();
        self.call_admitted(move |reply| ActrCmd::Dispatch {
            envelope,
            ctx,
            invocation,
            host_abi,
            span,
            reply,
        })
        .await
    }

    /// Deliver one inbound data-chunk chunk. Mirrors the former
    /// `Workload::dispatch_data_chunk`.
    pub(crate) async fn dispatch_data_chunk(
        &self,
        chunk: DataChunk,
        sender: ActrId,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<()> {
        let host_abi = host_abi.clone();
        let span = tracing::Span::current();
        self.call_admitted(move |reply| ActrCmd::DataChunk {
            chunk,
            sender,
            invocation,
            host_abi,
            span,
            reply,
        })
        .await
    }

    /// Dispatch an observation hook into a package-backed workload. Mirrors the
    /// former `Workload::dispatch_hook_event`.
    pub(crate) async fn dispatch_hook_event(
        &self,
        event: PackageHookEvent,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<()> {
        let host_abi = host_abi.clone();
        let span = tracing::Span::current();
        self.call_admitted(move |reply| ActrCmd::Hook {
            event,
            context: None,
            invocation,
            host_abi,
            span,
            reply,
        })
        .await
    }

    async fn lifecycle(
        &self,
        phase: LifecyclePhase,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<()> {
        let host_abi = host_abi.clone();
        let span = tracing::Span::current();
        let make = move |reply| ActrCmd::Lifecycle {
            phase,
            ctx,
            invocation,
            host_abi,
            span,
            reply,
        };
        match phase {
            LifecyclePhase::OnStop => {
                #[cfg(feature = "wasm-engine")]
                if self.wasm_recovery.is_some() {
                    self.stop_intake().await;
                }
                self.call_raw(make).await
            }
            LifecyclePhase::OnStart | LifecyclePhase::OnReady => self.call_admitted(make).await,
        }
    }

    /// Invoke `on_start`. Mirrors the former `Workload::on_start`.
    pub(crate) async fn on_start(
        &self,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<()> {
        self.lifecycle(LifecyclePhase::OnStart, ctx, invocation, host_abi)
            .await
    }

    /// Invoke `on_ready`. Mirrors the former `Workload::on_ready`.
    pub(crate) async fn on_ready(
        &self,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<()> {
        self.lifecycle(LifecyclePhase::OnReady, ctx, invocation, host_abi)
            .await
    }

    /// Invoke `on_stop`. Mirrors the former `Workload::on_stop`.
    pub(crate) async fn on_stop(
        &self,
        ctx: RuntimeContext,
        invocation: InvocationContext,
        host_abi: &HostAbiFn,
    ) -> ActrResult<()> {
        self.lifecycle(LifecyclePhase::OnStop, ctx, invocation, host_abi)
            .await
    }

    /// Ask the runner to stop after the in-flight command, then wait for its
    /// task to finish. Used for deterministic teardown in tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn shutdown(&self) {
        self.stop_intake().await;
        let (done, wait) = oneshot::channel();
        if self
            .tx
            .send(ActrCmd::Shutdown { done: Some(done) })
            .await
            .is_ok()
        {
            let _ = wait.await;
        }
        self.join().await;
    }

    /// Abort the owning runner task without waiting. Used by teardown guards so
    /// cancellation of the shutdown coordinator cannot detach a stuck runner.
    pub(crate) fn abort(&self) {
        self.abort.abort();
    }

    /// Abort the owning runner task and wait until its workload has been
    /// dropped. This is the deterministic fallback for non-cooperative actr
    /// code; normal node shutdown first runs `on_stop` and sends `Shutdown`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn abort_and_join(&self) {
        self.abort();
        self.join().await;
    }

    /// Join the runner task if it is still owned here.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn join(&self) {
        let handle = self.join.lock().unwrap().take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

impl Drop for ActrHandle {
    fn drop(&mut self) {
        // Tokio detaches a task when its JoinHandle is dropped. Always abort so
        // abrupt node teardown cannot orphan a runner that owns a workload.
        self.abort.abort();
    }
}

/// Execution discipline for the runner task.
///
/// `Serial` is the B1 contract: one command at a time, run-to-completion. It is
/// mandatory for `DynClib` workloads and is the default. `Interleaved` is the
/// B2 concurrency point for `Linked` workloads and 0.4.0 async-world WASM
/// guests, whose dispatch APIs can safely multiplex distinct-key invocations.
/// Retired 0.1.0 sync-world WASM packages are rejected before a runner exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunnerMode {
    Serial,
    Interleaved,
}

/// Spawn the serial runner task that owns `workload` and return its handle.
///
/// A thin `RunnerMode::Serial` convenience used by test-support harnesses; the
/// production node path calls [`spawn_runner_with_mode`] directly so it can pick
/// the interleaved runner when the dispatch gate is on.
#[cfg(any(
    test,
    all(
        feature = "test-utils",
        any(feature = "wasm-engine", feature = "dynclib-engine")
    )
))]
pub(crate) fn spawn_runner(workload: Workload) -> ActrHandle {
    spawn_runner_with_mode(workload, RunnerMode::Serial, None)
}

/// Spawn a runner in the requested [`RunnerMode`].
///
/// `Interleaved` opens same-instance concurrency for the two workloads whose
/// dispatch is safe to multiplex:
///
/// * `Workload::Linked` — `dispatch` takes `&self`, so distinct-key dispatches
///   run concurrently in a `FuturesUnordered` (B2 native concurrency).
///   `dispatch_timeout` arms a per-dispatch deadline on each in-flight native
///   future. Because an arbitrary native future is not cancellation-safe, a
///   timeout poisons and terminates the whole runner after replying `TimedOut`;
///   sibling and queued commands fail rather than touching partially-mutated
///   actr state. A caught guest panic follows the same fail-closed path after
///   replying `Internal`.
/// * `Workload::Wasm` — the sole supported 0.9.0 async world drives a **resident**
///   `Store::run_concurrent` region ([`crate::wasm::WasmWorkloadV2::run_interleaved`]),
///   interleaving distinct-key dispatches at their host-import `.await` points
///   (M5). External per-dispatch deadlines supervise that region and discard
///   the whole Store before any timeout reply releases a scheduler key.
///
/// `DynClib` falls back to the serial `run_loop` even when `Interleaved` is
/// requested, so its single-threaded guest-ABI contract is never violated —
/// the conflict key is a no-op routing hint there. Combined with the node's
/// strategy-A gate (`Interleaved` is only ever requested for a *keyed*
/// actr), this keeps every keyless or serial-only workload a bit-for-bit
/// B1 degradation even though the dispatch gate now defaults on.
pub(crate) fn spawn_runner_with_mode(
    workload: Workload,
    mode: RunnerMode,
    dispatch_timeout: Option<std::time::Duration>,
) -> ActrHandle {
    let (tx, rx) = mpsc::channel(RUNNER_QUEUE_CAPACITY);
    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    let oci = workload.oci_admission().cloned();
    #[cfg(all(
        feature = "oci-engine",
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    let oci_observations = oci.as_ref().map(|admission| {
        let (send, mut receive) = mpsc::channel(128);
        let mut status = admission.status();
        let dispatch = tx.clone();
        tokio::spawn(async move {
            if status
                .wait_for(|phase| *phase != crate::oci::Status::Starting)
                .await
                .is_err()
            {
                return;
            }
            while *status.borrow() == crate::oci::Status::Ready {
                let Some(event) = receive.recv().await else {
                    break;
                };
                if dispatch.send(event).await.is_err() {
                    break;
                }
            }
        });
        send
    });

    #[cfg(feature = "wasm-engine")]
    let egress_broker = match &workload {
        Workload::Wasm(v2) => v2.egress_broker().cloned(),
        _ => None,
    };
    #[cfg(feature = "wasm-engine")]
    let wasm_recovery = match &workload {
        Workload::Wasm(workload) => Some(workload.recovery().clone()),
        _ => None,
    };
    let join = match (mode, workload) {
        (RunnerMode::Interleaved, Workload::Linked(handle)) => {
            tokio::spawn(run_loop_interleaved(handle, rx, dispatch_timeout))
        }
        #[cfg(feature = "wasm-engine")]
        (RunnerMode::Interleaved, Workload::Wasm(v2)) if egress_broker.is_none() => {
            tokio::spawn(v2.run_interleaved(rx, dispatch_timeout))
        }
        (_, workload) => tokio::spawn(run_loop(workload, rx)),
    };
    let abort = join.abort_handle();
    ActrHandle {
        #[cfg(feature = "wasm-engine")]
        egress_broker,
        #[cfg(feature = "wasm-engine")]
        wasm_recovery,
        #[cfg(all(
            feature = "oci-engine",
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        oci,
        #[cfg(all(
            feature = "oci-engine",
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        oci_observations,
        tx,
        join: std::sync::Mutex::new(Some(join)),
        abort,
        intake_open: RwLock::new(true),
    }
}

/// Strictly serial command loop: receive one command, run it to completion,
/// send its reply, then receive the next. Exits when the channel closes (all
/// handles dropped) or on an explicit `Shutdown`.
async fn run_loop(mut workload: Workload, mut rx: mpsc::Receiver<ActrCmd>) {
    let mut deferred_reply_sweep = serial_deferred_reply_sweep_interval(&workload);
    loop {
        let mut cmd = tokio::select! {
            maybe_cmd = rx.recv() => {
                let Some(cmd) = maybe_cmd else {
                    break;
                };
                cmd
            }
            Some(sweep_at) = serial_deferred_reply_sweep_tick(&mut deferred_reply_sweep) => {
                let expired = serial_sweep_expired_deferred_replies(&mut workload, sweep_at);
                if expired != 0 {
                    tracing::warn!(
                        expired,
                        "timed out Component Model deferred replies from idle serial runner"
                    );
                }
                continue;
            }
        };
        if cmd.reply_is_closed() {
            continue;
        }
        let wasm_scope = prepare_serial_wasm_scope(&workload, &mut cmd);
        if cmd.dispatch_scope_cancelled() {
            if let ActrCmd::Dispatch { reply, .. } = cmd {
                let _ = reply.send(Err(ActrError::TimedOut));
            }
            continue;
        }
        // The Runner owns replacement Store initialization. A caller that
        // disappears while this work runs cannot abandon the lifecycle future.
        #[cfg(feature = "wasm-engine")]
        if let Workload::Wasm(wasm) = &mut workload
            && wasm.recovery_needed()
            && !matches!(
                &cmd,
                ActrCmd::Lifecycle {
                    phase: LifecyclePhase::OnStop,
                    ..
                } | ActrCmd::Shutdown { .. }
            )
        {
            let authorization = match &cmd {
                ActrCmd::Dispatch {
                    envelope,
                    invocation,
                    ..
                } => {
                    let mut route = envelope.route_key.clone();
                    crate::workload::normalize_legacy_route_key(&mut route);
                    Some((invocation.clone(), route))
                }
                _ => None,
            };
            let result = guarded("wasm recovery", async {
                if let Some((invocation, route)) = authorization {
                    wasm.authorize_inbound(&invocation, &route)
                        .map_err(wasm_recovery_error)?;
                }
                wasm.ensure_instance().await.map_err(wasm_recovery_error)
            })
            .await;
            if let Err(error) = result {
                cmd.reject(error);
                continue;
            }
            // Recovery had its own deadline. The queued command may have
            // expired or disconnected while its instance was being restored.
            if cmd.reply_is_closed() {
                continue;
            }
            if cmd.dispatch_scope_cancelled() {
                cmd.reject(ActrError::TimedOut);
                continue;
            }
        }

        match cmd {
            ActrCmd::Dispatch {
                envelope,
                ctx,
                invocation,
                host_abi,
                span,
                mut reply,
            } => {
                #[cfg(all(
                    feature = "oci-engine",
                    target_os = "linux",
                    any(target_arch = "x86_64", target_arch = "aarch64")
                ))]
                let settle_oci = workload.oci_admission().is_some();
                #[cfg(not(all(
                    feature = "oci-engine",
                    target_os = "linux",
                    any(target_arch = "x86_64", target_arch = "aarch64")
                )))]
                let settle_oci = false;
                let dispatch = guarded(
                    "dispatch",
                    workload.dispatch_envelope(envelope, ctx, invocation, &host_abi),
                )
                .instrument(span);
                // Scoped WASM cancellation must reach the invocation so it
                // can settle egress uncertainty and safely retire its Store.
                // OCI already settles its own session before releasing it.
                let outcome = if let Some(scope) = wasm_scope {
                    Some(settle_wasm_dispatch(dispatch, &mut reply, scope).await)
                } else if settle_oci {
                    Some(dispatch.await)
                } else {
                    run_until_reply_closed(dispatch, &mut reply).await
                };
                let Some(result) = outcome else {
                    break;
                };
                let _ = reply.send(result);
            }
            ActrCmd::DataChunk {
                chunk,
                sender,
                invocation,
                host_abi,
                span,
                mut reply,
            } => {
                let Some(result) = run_until_reply_closed(
                    guarded(
                        "data_chunk",
                        workload.dispatch_data_chunk(chunk, sender, invocation, &host_abi),
                    )
                    .instrument(span),
                    &mut reply,
                )
                .await
                else {
                    #[cfg(feature = "wasm-engine")]
                    if let Workload::Wasm(wasm) = &mut workload {
                        wasm.discard_store();
                        continue;
                    }
                    break;
                };
                let _ = reply.send(result);
            }
            ActrCmd::Hook {
                event,
                context,
                invocation,
                host_abi,
                span,
                mut reply,
            } => {
                let Some(result) = run_until_reply_closed(
                    guarded(
                        "hook",
                        workload.dispatch_hook_event(event, context, invocation, &host_abi),
                    )
                    .instrument(span),
                    &mut reply,
                )
                .await
                else {
                    #[cfg(feature = "wasm-engine")]
                    if let Workload::Wasm(wasm) = &mut workload {
                        wasm.discard_store();
                        continue;
                    }
                    break;
                };
                let _ = reply.send(result);
            }
            ActrCmd::Lifecycle {
                phase,
                ctx,
                invocation,
                host_abi,
                span,
                mut reply,
            } => {
                let fut = match phase {
                    LifecyclePhase::OnStart => workload.on_start(ctx, invocation, &host_abi),
                    LifecyclePhase::OnReady => workload.on_ready(ctx, invocation, &host_abi),
                    LifecyclePhase::OnStop => workload.on_stop(ctx, invocation, &host_abi),
                };
                let Some(result) = run_until_reply_closed(
                    guarded(phase.panic_label(), fut).instrument(span),
                    &mut reply,
                )
                .await
                else {
                    break;
                };
                let _ = reply.send(result);
            }
            ActrCmd::Shutdown { done } => {
                if let Err(error) = workload.shutdown().await {
                    tracing::error!(%error, "workload backend shutdown failed");
                }
                if let Some(done) = done {
                    let _ = done.send(());
                }
                break;
            }
        }
    }
}

#[cfg(feature = "wasm-engine")]
fn wasm_recovery_error(error: crate::wasm::WasmError) -> ActrError {
    match error {
        crate::wasm::WasmError::RequestScopeEnded => ActrError::TimedOut,
        crate::wasm::WasmError::DispatchFailed(error) => error,
        crate::wasm::WasmError::ResourceLimitExceeded(_) => {
            ActrError::Unavailable(error.to_string())
        }
        _ => ActrError::Internal(format!("workload recovery failed: {error}")),
    }
}

fn prepare_serial_wasm_scope(workload: &Workload, cmd: &mut ActrCmd) -> Option<Arc<RequestScope>> {
    #[cfg(feature = "wasm-engine")]
    if let (Workload::Wasm(wasm), ActrCmd::Dispatch { ctx, .. }) = (workload, &mut *cmd) {
        if ctx.scope.is_none() {
            // Keep the caller's reply deadline separate from the Guest's
            // per-invocation execution deadline, which the Host also enforces.
            let deadline = ctx.wasm_reply_deadline().unwrap_or_else(|| {
                tokio::time::Instant::now()
                    + wasm
                        .invocation_timeout()
                        .max(crate::lifecycle::dedup::INFLIGHT_TTL)
            });
            ctx.scope = Some(RequestScope::root_at(deadline));
        }
        return ctx.scope.clone();
    }
    let _ = (workload, cmd);
    None
}

async fn settle_wasm_dispatch(
    dispatch: impl std::future::Future<Output = ActrResult<Bytes>>,
    reply: &mut oneshot::Sender<ActrResult<Bytes>>,
    scope: Arc<RequestScope>,
) -> ActrResult<Bytes> {
    tokio::pin!(dispatch);
    tokio::select! {
        biased;
        _ = reply.closed() => {
            scope.cancel(CancelReason::CallerDropped);
            dispatch.await
        }
        result = &mut dispatch => result,
    }
}

fn serial_deferred_reply_sweep_interval(
    workload: &Workload,
) -> Option<crate::timer::AuditedInterval> {
    #[cfg(feature = "wasm-engine")]
    {
        if matches!(workload, Workload::Wasm(_)) {
            let mut ticker = crate::timer::interval(
                crate::timer::ids::INFLIGHT_TTL_SWEEP,
                std::time::Duration::from_secs(5),
            );
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            return Some(ticker);
        }
    }
    let _ = workload;
    None
}

async fn serial_deferred_reply_sweep_tick(
    ticker: &mut Option<crate::timer::AuditedInterval>,
) -> Option<tokio::time::Instant> {
    match ticker {
        Some(ticker) => Some(ticker.tick().await),
        None => std::future::pending().await,
    }
}

fn serial_sweep_expired_deferred_replies(
    workload: &mut Workload,
    now: tokio::time::Instant,
) -> usize {
    #[cfg(feature = "wasm-engine")]
    if let Workload::Wasm(workload) = workload {
        return workload.sweep_expired_deferred_replies(now);
    }
    let _ = (workload, now);
    0
}

/// Interleaved command loop for a `Linked` workload (B2 native concurrency).
///
/// `Dispatch` commands are cloned onto owned futures (the handle is behind an
/// `Arc`, and `LinkedWorkloadHandle::dispatch` takes `&self`) and pushed into a
/// `FuturesUnordered`, so several distinct-key dispatches run concurrently. The
/// scheduler upstream bounds how many are ever in flight (budget `C`).
///
/// Every *non-Dispatch* command (`Lifecycle` / `Hook` / `DataChunk` /
/// `Shutdown`) is a **barrier**: the loop stops accepting new work, drains all
/// in-flight dispatches, runs the barrier command alone, then resumes. This
/// keeps lifecycle ordering and the single-runner guarantee intact.
///
/// `dispatch_timeout`, when set, arms a per-dispatch deadline on every in-flight
/// dispatch — the native mirror of the WASM `run_interleaved` deadline. On
/// expiry the caller's reply resolves [`ActrError::TimedOut`] and the runner is
/// terminated immediately. A caught guest panic likewise returns `Internal`
/// before terminating. Dropping an arbitrary Rust future or unwinding through
/// actr code can leave shared state partially mutated (or detached work still
/// running), so the actr instance is not reused: all sibling/queued commands
/// lose their reply channel and subsequent sends fail `Unavailable`.
///
/// The shape (`select!` over `cmd_rx` + a `FuturesUnordered`) deliberately
/// mirrors the M5 `store.run_concurrent` evolution path documented above so M5
/// swaps only the execution kernel, not this skeleton.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InterleavedDispatchCompletion {
    Completed,
    Panicked,
    TimedOut,
    CallerCanceled,
}

impl InterleavedDispatchCompletion {
    fn poisons_runner(self) -> bool {
        !matches!(self, InterleavedDispatchCompletion::Completed)
    }
}

async fn run_loop_interleaved(
    handle: Arc<dyn LinkedWorkloadHandle>,
    mut rx: mpsc::Receiver<ActrCmd>,
    dispatch_timeout: Option<std::time::Duration>,
) {
    let mut inflight: FuturesUnordered<
        Pin<Box<dyn std::future::Future<Output = InterleavedDispatchCompletion> + Send>>,
    > = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            Some(completion) = inflight.next(), if !inflight.is_empty() => {
                // Observe poison before admitting more commands. In
                // particular, a ready panic/timeout/cancellation must close
                // the runner even while the command channel remains busy.
                if completion.poisons_runner() {
                    break;
                }
            }
            maybe_cmd = rx.recv() => {
                match maybe_cmd {
                    Some(ActrCmd::Dispatch { envelope, ctx, invocation, host_abi, span, mut reply }) => {
                        if reply.is_closed() {
                            continue;
                        }
                        // #390: scope-ended dispatch replies TimedOut without
                        // touching the linked handle (no guest code, no poison).
                        if let Some(scope) = ctx.scope.as_ref() {
                            if !scope.is_active() {
                                let _ = reply.send(Err(ActrError::TimedOut));
                                continue;
                            }
                        }
                        let _ = (&invocation, &host_abi);
                        let handle = handle.clone();
                        inflight.push(Box::pin(async move {
                            let fut = crate::workload::dispatch_linked(handle.as_ref(), envelope, ctx);
                            // Instrument the guest call so it stays a child of the
                            // caller's span, then (optionally) arm the deadline
                            // around the instrumented future.
                            let guarded_fut = guarded_with_panic_status("dispatch", fut).instrument(span);
                            let execution = async {
                                match dispatch_timeout {
                                    // A native future has no general cancellation-
                                    // safety contract. Mark the runner poisoned on
                                    // expiry so no sibling can reuse this handle.
                                    Some(d) => match crate::timer::timeout(
                                        crate::timer::ids::EXECUTOR_DISPATCH,
                                        d,
                                        guarded_fut,
                                    )
                                    .await
                                    {
                                        Ok((result, panicked)) => (
                                            result,
                                            if panicked {
                                                InterleavedDispatchCompletion::Panicked
                                            } else {
                                                InterleavedDispatchCompletion::Completed
                                            },
                                        ),
                                        Err(_elapsed) => (
                                            Err(ActrError::TimedOut),
                                            InterleavedDispatchCompletion::TimedOut,
                                        ),
                                    },
                                    None => {
                                        let (result, panicked) = guarded_fut.await;
                                        (
                                            result,
                                            if panicked {
                                                InterleavedDispatchCompletion::Panicked
                                            } else {
                                                InterleavedDispatchCompletion::Completed
                                            },
                                        )
                                    }
                                }
                            };
                            let (result, completion) = tokio::select! {
                                biased;
                                result = execution => result,
                                _ = reply.closed() => {
                                    return InterleavedDispatchCompletion::CallerCanceled;
                                }
                            };
                            let _ = reply.send(result);
                            completion
                        }));
                    }
                    Some(barrier) => {
                        if barrier.reply_is_closed() {
                            continue;
                        }
                        // Drain in-flight dispatches, then run the barrier alone.
                        let mut poisoned = false;
                        while let Some(completion) = inflight.next().await {
                            if completion.poisons_runner() {
                                poisoned = true;
                                break;
                            }
                        }
                        if poisoned {
                            break;
                        }
                        match run_barrier(&handle, barrier).await {
                            BarrierOutcome::Continue => {}
                            BarrierOutcome::Shutdown
                            | BarrierOutcome::Panicked
                            | BarrierOutcome::CallerCanceled => break,
                        }
                    }
                    None => {
                        // All handles dropped: drain remaining dispatches and exit.
                        while let Some(completion) = inflight.next().await {
                            if completion.poisons_runner() {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        }
    }
}

enum BarrierOutcome {
    Continue,
    Shutdown,
    Panicked,
    CallerCanceled,
}

/// Run one barrier command against the linked handle. A caller disappearing
/// during a lifecycle hook poisons the runner just like cancellation of an
/// in-flight dispatch; queued commands with an already-closed reply are skipped
/// before reaching this function.
async fn run_barrier(handle: &Arc<dyn LinkedWorkloadHandle>, cmd: ActrCmd) -> BarrierOutcome {
    match cmd {
        ActrCmd::Lifecycle {
            phase,
            ctx,
            invocation,
            host_abi,
            span,
            mut reply,
        } => {
            let _ = (&invocation, &host_abi);
            let fut = async {
                match phase {
                    LifecyclePhase::OnStart => handle.on_start(&ctx).await,
                    LifecyclePhase::OnReady => handle.on_ready(&ctx).await,
                    LifecyclePhase::OnStop => handle.on_stop(&ctx).await,
                }
            };
            let Some((result, panicked)) = run_until_reply_closed(
                guarded_with_panic_status(phase.panic_label(), fut).instrument(span),
                &mut reply,
            )
            .await
            else {
                return BarrierOutcome::CallerCanceled;
            };
            let _ = reply.send(result);
            if panicked {
                BarrierOutcome::Panicked
            } else {
                BarrierOutcome::Continue
            }
        }
        // Linked workloads receive hooks via the observer path; the ABI hook
        // command is a no-op for them (mirrors `Workload::dispatch_hook_event`).
        ActrCmd::Hook { reply, .. } => {
            let _ = reply.send(Ok(()));
            BarrierOutcome::Continue
        }
        // Linked stream callbacks register directly on RuntimeContext; the ABI
        // stream command is not applicable (mirrors `dispatch_data_chunk`).
        ActrCmd::DataChunk { reply, .. } => {
            let _ = reply.send(Err(ActrError::NotImplemented(
                "linked workload stream callbacks are registered directly on RuntimeContext"
                    .to_string(),
            )));
            BarrierOutcome::Continue
        }
        ActrCmd::Shutdown { done } => {
            if let Some(done) = done {
                let _ = done.send(());
            }
            BarrierOutcome::Shutdown
        }
        ActrCmd::Dispatch { .. } => unreachable!("dispatch is handled before the barrier path"),
    }
}

/// Poll one command body until it completes or its caller drops the reply
/// receiver. Cancellation while guest code is running returns `None`; both
/// owning runner loops treat that as poison and drop the workload rather than
/// continuing from potentially partial state.
async fn run_until_reply_closed<T, R>(
    fut: impl std::future::Future<Output = T>,
    reply: &mut oneshot::Sender<ActrResult<R>>,
) -> Option<T> {
    tokio::select! {
        biased;
        result = fut => Some(result),
        _ = reply.closed() => None,
    }
}

/// Run a serial command body with panic isolation, converting a panic into an
/// `ActrError::Internal("{label} panicked: {info}")` — the same shape the
/// lifecycle hook path already produces — while preserving the serial runner's
/// existing survive-and-continue behaviour.
async fn guarded<T>(
    label: &'static str,
    fut: impl std::future::Future<Output = ActrResult<T>>,
) -> ActrResult<T> {
    guarded_with_panic_status(label, fut).await.0
}

/// Catch a guest panic while retaining whether unwinding occurred. Native
/// interleaved execution uses the flag to send the triggering `Internal` reply
/// before terminating the runner and dropping every co-resident future.
async fn guarded_with_panic_status<T>(
    label: &'static str,
    fut: impl std::future::Future<Output = ActrResult<T>>,
) -> (ActrResult<T>, bool) {
    match AssertUnwindSafe(fut).catch_unwind().await {
        Ok(result) => (result, false),
        Err(panic_payload) => {
            let info = crate::lifecycle::hooks::extract_panic_info(panic_payload);
            (
                Err(ActrError::Internal(format!("{label} panicked: {info}"))),
                true,
            )
        }
    }
}

#[cfg(test)]
#[path = "executor_tests.rs"]
mod tests;
