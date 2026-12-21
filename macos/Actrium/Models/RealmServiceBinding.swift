import Actr
import ActrBindings
import ActriumCore
import ActriumIPC
import Foundation
import os
import SwiftProtobuf

struct RealmServiceError: LocalizedError {
    let message: String
    var errorDescription: String? { message }
}

/// Scopes the last setup failure to the active startup attempt so callers
/// joining the same startup share its error while a fresh startup never
/// reports a stale failure from an earlier attempt.
nonisolated struct RealmServiceSetupFailureTracker: Sendable {
    private var currentAttemptID: UUID?
    private var lastFailure: (attemptID: UUID, error: Error)?

    var currentError: Error? {
        guard let currentAttemptID, lastFailure?.attemptID == currentAttemptID else {
            return nil
        }
        return lastFailure?.error
    }

    mutating func beginAttempt(_ id: UUID) {
        currentAttemptID = id
        lastFailure = nil
    }

    mutating func record(_ error: Error, for attemptID: UUID) {
        guard currentAttemptID == attemptID else { return }
        lastFailure = (attemptID, error)
    }

    mutating func clear(for attemptID: UUID? = nil) {
        if let attemptID {
            if lastFailure?.attemptID == attemptID {
                lastFailure = nil
            }
        } else {
            currentAttemptID = nil
            lastFailure = nil
        }
    }
}

/// Enforces one monotonic deadline across connection setup and RPC dispatch
/// so an expired call surfaces the last setup failure promptly and never
/// dispatches a late request.
nonisolated struct RealmServiceCallDeadline: Sendable {
    let timeoutMs: Int
    private let deadlineUptimeNanoseconds: UInt64

    init(timeoutMs: Int, now: DispatchTime = .now()) {
        self.timeoutMs = timeoutMs
        self.deadlineUptimeNanoseconds = (now + .milliseconds(timeoutMs)).uptimeNanoseconds
    }

    init(request: RealmServiceCall, now: DispatchTime = .now()) {
        self.timeoutMs = request.timeoutMs
        if let absoluteDeadline = request.executionDeadlineUptimeNs {
            self.deadlineUptimeNanoseconds = absoluteDeadline
        } else {
            self.deadlineUptimeNanoseconds = (now + .milliseconds(request.timeoutMs)).uptimeNanoseconds
        }
    }

    func remainingNanoseconds(now: DispatchTime = .now()) -> UInt64 {
        deadlineUptimeNanoseconds > now.uptimeNanoseconds
            ? deadlineUptimeNanoseconds - now.uptimeNanoseconds : 0
    }

    func remainingMilliseconds(now: DispatchTime = .now()) -> UInt64? {
        let remaining = remainingNanoseconds(now: now)
        guard remaining > 0 else { return nil }
        let ms = min((remaining + 999_999) / 1_000_000, UInt64(clamping: timeoutMs))
        return ms > 0 ? ms : nil
    }

    private enum SetupClaim {
        case won
        case expired
        case alreadyClaimed
    }

    private struct WaitState<Connection: Sendable> {
        var claimed = false
        var continuation: CheckedContinuation<Connection, Error>?
        var pendingResult: Result<Connection, Error>?
    }

    func waitForConnection<Connection: Sendable>(
        operation: @escaping @Sendable () async throws -> Connection,
        lastFailure: @escaping @Sendable () async -> Error?
    ) async throws -> Connection {
        try Task.checkCancellation()
        guard remainingNanoseconds() > 0 else {
            throw await Self.setupTimeoutError(timeoutMs: timeoutMs, lastFailure: lastFailure)
        }

        let state = OSAllocatedUnfairLock<WaitState<Connection>>(initialState: WaitState())
        let deadlineNs = deadlineUptimeNanoseconds

        @Sendable func claimWin() -> Bool {
            state.withLock { current in
                guard !current.claimed else { return false }
                current.claimed = true
                return true
            }
        }

        @Sendable func claimSetupSuccess() -> SetupClaim {
            state.withLock { current in
                guard !current.claimed else { return .alreadyClaimed }
                current.claimed = true
                return DispatchTime.now().uptimeNanoseconds >= deadlineNs ? .expired : .won
            }
        }

        @Sendable func deliver(_ result: Result<Connection, Error>) {
            let continuation: CheckedContinuation<Connection, Error>? = state.withLock { current in
                if let continuation = current.continuation {
                    current.continuation = nil
                    return continuation
                }
                current.pendingResult = result
                return nil
            }
            continuation?.resume(with: result)
        }

        // Keep timeout and setup in separate unstructured tasks so abandoning
        // this wait on caller timeout does not cancel shared startup/recovery
        // owned by the binding.
        let timeoutTask = Task {
            while true {
                let remaining = remainingNanoseconds()
                if remaining == 0 { break }
                do {
                    try await Task.sleep(nanoseconds: remaining)
                } catch {
                    return
                }
            }
            // Claim the timeout outcome before awaiting diagnostic details so a
            // late setup completion cannot steal the win and drop the error.
            guard claimWin() else { return }
            let error = await Self.setupTimeoutError(timeoutMs: timeoutMs, lastFailure: lastFailure)
            deliver(.failure(error))
        }
        Task {
            do {
                let connection = try await operation()
                switch claimSetupSuccess() {
                case .won:
                    timeoutTask.cancel()
                    deliver(.success(connection))
                case .expired:
                    timeoutTask.cancel()
                    let error = await Self.setupTimeoutError(timeoutMs: timeoutMs, lastFailure: lastFailure)
                    deliver(.failure(error))
                case .alreadyClaimed:
                    break
                }
            } catch {
                if claimWin() {
                    timeoutTask.cancel()
                    deliver(.failure(error))
                }
            }
        }

        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let pending: Result<Connection, Error>? = state.withLock { current in
                    if let result = current.pendingResult {
                        current.pendingResult = nil
                        return result
                    }
                    current.continuation = continuation
                    return nil
                }
                if let pending {
                    continuation.resume(with: pending)
                }
            }
        } onCancel: {
            timeoutTask.cancel()
            if claimWin() {
                deliver(.failure(CancellationError()))
            }
        }
    }

    func dispatch<Response: Sendable>(
        send: (UInt64) async throws -> Response
    ) async throws -> Response {
        try Task.checkCancellation()
        guard let remainingMs = remainingMilliseconds() else {
            throw ActrBindings.ActrError.TimedOut
        }
        return try await send(remainingMs)
    }

    private static func setupTimeoutError(
        timeoutMs: Int,
        lastFailure: @escaping @Sendable () async -> Error?
    ) async -> Error {
        let prefix = "The Realm's selected Service did not become ready within \(timeoutMs) ms."
        if let cause = await lastFailure() {
            return RealmServiceError(message: "\(prefix) \(cause.localizedDescription)")
        }
        return RealmServiceError(message: prefix)
    }
}

nonisolated struct RealmDiscoveryConnectionChanged: LocalizedError {
    static let code = "discovery_service_changed"
    var errorDescription: String? { "The Service connection changed during discovery. Refresh to check the new connection." }
}

typealias RealmDiscoveryValidation = @Sendable () throws -> Void

extension RealmServiceFailure {
    init(serviceError error: Error) {
        guard let error = error as? ActrBindings.ActrError else {
            self.init(error: error)
            return
        }
        let code: String
        let details: [String: String]?
        switch error {
        case .Unavailable(let msg): (code, details) = ("unavailable", ["msg": msg])
        case .ConnectionNotReady(let info):
            (code, details) = ("connection_not_ready", info.retryAfterMs.map { ["retryAfterMs": String($0)] })
        case .TimedOut: (code, details) = ("timed_out", nil)
        case .NotFound(let msg): (code, details) = ("not_found", ["msg": msg])
        case .PermissionDenied(let msg): (code, details) = ("permission_denied", ["msg": msg])
        case .InvalidArgument(let msg): (code, details) = ("invalid_argument", ["msg": msg])
        case .UnknownRoute(let msg): (code, details) = ("unknown_route", ["msg": msg])
        case .DependencyNotFound(let serviceName, let detail):
            (code, details) = ("dependency_not_found", ["serviceName": serviceName, "detail": detail])
        case .DecodeFailure(let msg): (code, details) = ("decode_failure", ["msg": msg])
        case .NotImplemented(let msg): (code, details) = ("not_implemented", ["msg": msg])
        case .Internal(let msg): (code, details) = ("internal", ["msg": msg])
        case .Config(let msg): (code, details) = ("config", ["msg": msg])
        case .DeliveryUncertain(let operationId, let cause):
            (code, details) = ("delivery_uncertain", ["operationId": operationId, "cause": cause])
        }
        self.init(code: code, message: error.localizedDescription, details: details)
    }
}

nonisolated protocol RealmServiceBindingHandle: AnyObject, Sendable {
    var id: UUID { get }
    func call(_ request: RealmServiceCall) async throws -> Data
    func subscribe(events: [String], generation: UInt64) async throws
    func suspendEvents(ifGeneration generation: UInt64) async
    func stop() async
}

nonisolated protocol RealmServiceReplyStreaming: RealmServiceBindingHandle {
    func registerReplyStream(
        _ streamId: String, subscriptionId: UUID,
        deliver: @escaping @Sendable (ActrBindings.DataChunk) async -> Void,
        fail: @escaping @Sendable (RealmServiceFailure) async -> Void
    ) async throws
    func unregisterReplyStream(_ subscriptionId: UUID) async
}

/// Filters chunks from peers other than the Service selected for the stream.
private final class RealmServiceDataChunkCallback: ActrBindings.ServiceReplyStreamCallback {
    private let expectedSender: ActrBindings.ActrId
    private let onChunk: @Sendable (ActrBindings.DataChunk) async -> Void
    private let onFailure: @Sendable (RealmServiceFailure) async -> Void

    init(
        expectedSender: ActrBindings.ActrId,
        onChunk: @escaping @Sendable (ActrBindings.DataChunk) async -> Void,
        onFailure: @escaping @Sendable (RealmServiceFailure) async -> Void
    ) {
        self.expectedSender = expectedSender
        self.onChunk = onChunk
        self.onFailure = onFailure
    }

    func onStream(chunk: ActrBindings.DataChunk, sender: ActrBindings.ActrId) async throws {
        guard sender == expectedSender else { return }
        await onChunk(chunk)
    }

    func onHistoryFull() async {
        await onFailure(RealmServiceFailure(
            code: "realm_service_stream_sequence_history_full",
            message: "The Service reply has too many gaps in its sequence history."
        ))
    }
}

/// A lock-protected intake snapshot for the nonisolated Rust event callback.
/// The MainActor registry remains authoritative; queued delivery rechecks each
/// captured subscription ID so a replacement can never inherit an old event.
private final class RealmServiceEventRoutingSnapshot: @unchecked Sendable {
    private let lock = NSLock()
    private var subscriptions: [UUID: (bindingId: UUID, events: Set<String>)] = [:]

    func replace(with subscriptions: [UUID: (bindingId: UUID, events: Set<String>)]) {
        lock.lock()
        self.subscriptions = subscriptions
        lock.unlock()
    }

    func matching(bindingId: UUID, event: String) -> [UUID] {
        lock.lock()
        defer { lock.unlock() }
        return subscriptions.compactMap { subscriptionId, subscription in
            subscription.bindingId == bindingId && subscription.events.contains(event)
                ? subscriptionId : nil
        }
    }
}

@MainActor
final class RealmServiceBindings {
    static let shared = RealmServiceBindings()
    private struct ReplyStreamKey: Hashable {
        let bindingId: UUID
        let streamId: String
    }
    private struct ReplyRegistration {
        let tabId: UUID
        let key: ReplyStreamKey
        let binding: any RealmServiceReplyStreaming
        let task: Task<Void, Error>
        var lastSequence: UInt64 = 0
    }
    private struct ReplyTeardown {
        let subscriptionId: UUID
        let task: Task<Void, Never>
    }
    private struct AssuranceSource {
        let scope: RealmDiscoveryAssuranceScope
        let snapshot: RealmDiscoverySnapshot
        let validate: RealmDiscoveryValidation
        var review: RealmDiscoveryAssuranceReview?
        var pendingReview: UUID?
    }
    private var discoveryRequests: [UUID: UUID] = [:]
    private var assuranceSources: [UUID: AssuranceSource] = [:]
    private var bindings: [UUID: any RealmServiceBindingHandle] = [:]
    private var replyStreams: [UUID: ReplyRegistration] = [:]
    private let pendingReplyDeliveries = RendererHostRequests()
    private var replyTeardowns: [ReplyStreamKey: ReplyTeardown] = [:]
    private var bindingTabs: [UUID: UUID] = [:]
    private var subscriptions: [UUID: (bindingId: UUID, events: Set<String>)] = [:]
    private let routingSnapshot = RealmServiceEventRoutingSnapshot()
    private var pendingSubscriptions: [UUID: UUID] = [:]
    private var cancelledSubscriptions: Set<UUID> = []
    private var eventGeneration: UInt64 = 0
    private var bindingEventGenerations: [UUID: UInt64] = [:]
    var eventHandler: ((UUID, RealmServiceEvent) -> Void)?
    var topologyHandler: ((UUID, UUID) -> Void)?
    var openTabs: () -> [Tab] = { [] }
    var replyStreamHandler: ((UUID, RealmServiceEvent) async -> Void)?

    func binding(for tabId: UUID) -> RealmServiceBinding? {
        bindings[tabId] as? RealmServiceBinding
    }

    func hasActiveRendererWork(for tabId: UUID) -> Bool {
        pendingSubscriptions.values.contains(tabId)
            || subscriptions.values.contains { bindingTabs[$0.bindingId] == tabId }
            || replyStreams.values.contains { $0.tabId == tabId }
            || pendingReplyDeliveries.isBusy(tabId)
    }

    /// Reserve before dispatch: a terminal event may outlive its registration.
    private func replyDelivery(to tabId: UUID, event: RealmServiceEvent) -> @MainActor () async -> Void {
        let finish = pendingReplyDeliveries.begin(for: tabId)
        return {
            defer { finish() }
            await self.replyStreamHandler?(tabId, event)
        }
    }

    private func updateRoutingSnapshot() {
        routingSnapshot.replace(with: subscriptions)
    }

    func attach(_ binding: any RealmServiceBindingHandle, to tabId: UUID) {
        remove(tabId)
        bindings[tabId] = binding
        bindingTabs[binding.id] = tabId
    }

    func localFrontBinding(for tabId: UUID) -> RealmServiceBinding? {
        bindings[tabId] as? RealmServiceBinding
    }

    /// Keep established Guest subscriptions when only the Realm connection changes.
    func replaceConnection(
        _ active: any RealmServiceBindingHandle,
        with replacement: any RealmServiceBindingHandle,
        tabId: UUID,
        isCurrent: () throws -> Bool
    ) async throws -> Bool {
        func eventRoutes() -> [UUID: Set<String>] {
            subscriptions.filter { $0.value.bindingId == active.id }.mapValues { $0.events }
        }

        guard bindings[tabId] === active, !pendingSubscriptions.values.contains(tabId) else { return false }
        let routes = eventRoutes()
        var generation: UInt64?
        if !routes.isEmpty {
            eventGeneration &+= 1
            let nextGeneration = eventGeneration
            try await replacement.subscribe(events: Array(Set(routes.values.joined())), generation: nextGeneration)
            generation = nextGeneration
        }
        try Task.checkCancellation()
        guard bindings[tabId] === active, !pendingSubscriptions.values.contains(tabId),
              eventRoutes() == routes, try isCurrent() else { return false }

        let failure = RealmServiceFailure(
            code: "realm_service_peer_changed", message: "The Service connection changed. Start a new reply stream."
        )
        let interrupted = replyStreams.filter { $0.value.tabId == tabId }.keys.compactMap {
            retireReplyForFailure(failure, subscriptionId: $0)
        }
        attach(replacement, to: tabId)
        for (id, events) in routes {
            subscriptions[id] = (replacement.id, events)
        }
        bindingEventGenerations[replacement.id] = generation
        updateRoutingSnapshot()
        for event in interrupted {
            let deliver = replyDelivery(to: tabId, event: event)
            Task { await deliver() }
        }
        return true
    }

    func remove(_ tabId: UUID) {
        discoveryRequests.removeValue(forKey: tabId)
        assuranceSources = assuranceSources.filter { $0.key != tabId && $0.value.scope.sourceTabId != tabId }
        retireReplyStreams(for: tabId)
        guard let binding = bindings.removeValue(forKey: tabId) else { return }
        bindingTabs.removeValue(forKey: binding.id)
        bindingEventGenerations.removeValue(forKey: binding.id)
        subscriptions = subscriptions.filter { $0.value.bindingId != binding.id }
        updateRoutingSnapshot()
        Task { await binding.stop() }
    }

    func handlingDiscoveryEvents(
        on connection: IPCConnection,
        ownsTab: @escaping (UUID) -> Bool,
        otherwise forward: @escaping (String, String, String) -> Void
    ) -> (String, String, String) -> Void {
        { [weak self, weak connection] name, json, tab in
            guard name == RealmDiscoveryRequest.requestEvent else {
                forward(name, json, tab)
                return
            }
            guard let self, let tabId = UUID(uuidString: tab), ownsTab(tabId) else { return }
            Task { [weak connection] in
                do {
                    _ = try await self.discoveryReply(to: json, from: tabId) { reply, terminal, validate in
                        guard ownsTab(tabId), let connection else { throw CancellationError() }
                        try await connection.sendHostStreamEvent(
                            name: RealmDiscoveryRequest.responseEvent, tabId: tab, retainedBytes: reply.utf8.count,
                            terminal: terminal
                        ) {
                            try validate()
                            return reply
                        }
                    }
                } catch is CancellationError {
                    return
                } catch {
                    AppLogger.reactNative.warning("Could not reply to ACTR discovery: \(error.localizedDescription)")
                }
            }
        }
    }

    func discoveryReply(
        to requestJSON: String, from tabId: UUID,
        send: @escaping @MainActor (String, Bool, @escaping RealmDiscoveryValidation) async throws -> Void = { _, _, _ in }
    ) async throws -> String {
        let request = try JSONDecoder().decode(RealmDiscoveryRequest.self, from: Data(requestJSON.utf8))
        let failure: RealmServiceFailure
        do {
            let (payload, validate) = try await discoveryPayload(for: request.operation, requestID: request.id, from: tabId) { update, validate in
                try await send(Self.encodeDiscoveryReply(id: request.id, payload: .progress(update)), false, validate)
            }
            let reply = try Self.encodeDiscoveryReply(id: request.id, payload: payload)
            try await send(reply, false, validate)
            return reply
        } catch let error as IPCError {
            throw error
        } catch let error as AssuranceFailure {
            failure = RealmServiceFailure(code: error.code, message: "Verifier details are unavailable.")
        } catch let error as RealmDiscoveryConnectionChanged {
            failure = RealmServiceFailure(code: RealmDiscoveryConnectionChanged.code, message: error.localizedDescription)
        } catch {
            failure = RealmServiceFailure(serviceError: error)
        }
        let reply = try Self.encodeDiscoveryReply(id: request.id, payload: .failure(failure))
        try await send(reply, true, {})
        return reply
    }

    private static func encodeDiscoveryReply(id: UUID, payload: RealmDiscoveryReply.Payload) throws -> String {
        let reply = RealmDiscoveryReply(id: id, payload: payload)
        return String(decoding: try JSONEncoder().encode(reply), as: UTF8.self)
    }

    private func discoveryPayload(
        for operation: RealmDiscoveryRequest.Operation, requestID: UUID, from tabId: UUID,
        publish: @escaping @MainActor (RealmDiscoveryProgress, @escaping RealmDiscoveryValidation) async throws -> Void
    ) async throws -> (RealmDiscoveryReply.Payload, RealmDiscoveryValidation) {
        let tabs = openTabs()
        guard tabs.contains(where: { $0.id == tabId && $0.systemTabType == .actrDiscovery }) else {
            throw RealmServiceError(message: "The ACTR Discovery tab is no longer available.")
        }
        switch operation {
        case .listTabs:
            discoveryRequests.removeValue(forKey: tabId)
            assuranceSources.removeValue(forKey: tabId)
            let sources = tabs.compactMap { tab -> RealmDiscoveryTab? in
                guard let binding = binding(for: tab.id) else { return nil }
                return RealmDiscoveryTab(
                    tabId: tab.id, bindingId: binding.id, title: tab.title, realm: binding.connection.realm
                )
            }
            return (.tabs(sources), {})
        case .discover(let sourceTabId, let sourceBindingId):
            discoveryRequests[tabId] = requestID
            assuranceSources.removeValue(forKey: tabId)
            guard tabs.contains(where: { $0.id == sourceTabId }), let binding = binding(for: sourceTabId) else {
                throw RealmServiceError(message: "The source application tab is no longer available.")
            }
            guard binding.id == sourceBindingId else {
                throw RealmServiceError(message: "The application changed. Return to Application Tabs and select it again.")
            }
            let result = try await binding.discover { @MainActor update, validate in
                try self.validateDiscoverySource(binding, sourceTabId: sourceTabId, discoveryTabId: tabId)
                try await publish(update, validate)
            }
            try validateDiscoverySource(binding, sourceTabId: sourceTabId, discoveryTabId: tabId)
            guard discoveryRequests[tabId] == requestID else { throw CancellationError() }
            let graph = result.snapshot
            let snapshot = RealmDiscoverySnapshot(
                realm: graph.realm, frontPackage: graph.frontPackage, primaryPackage: graph.primaryPackage,
                packages: graph.packages, connection: graph.connection, instances: graph.instances,
                discoveryId: requestID, app: graph.app, activeEdges: graph.activeEdges
            )
            let scope = RealmDiscoveryAssuranceScope(
                tabId: tabId, sourceTabId: sourceTabId, sourceBindingId: sourceBindingId, discoveryId: requestID
            )
            assuranceSources[tabId] = AssuranceSource(scope: scope, snapshot: snapshot, validate: result.validate)
            return (.snapshot(snapshot), result.validate)
        case .getApplicationAssurance(let scope):
            return try await reviewAssurance(scope, requestID: requestID, tabId: tabId)
        case .queryActrAssuranceDetail(let scope, let reviewId, let actrId, let digest):
            return try await reviewDetail(scope, reviewId: reviewId, actrId: actrId, digest: digest, tabId: tabId)
        }
    }

    private struct AssuranceFailure: Error {
        let code: String
    }

    private struct AssuranceResult: Decodable {
        let application: RealmDiscoveryApplicationHealth
        let rows: [RealmDiscoveryActrHealth]
    }

    private func assuranceSource(
        _ scope: RealmDiscoveryAssuranceScope, tabId: UUID
    ) throws -> (AssuranceSource, RealmServiceBinding) {
        guard scope.tabId == tabId, let context = assuranceSources[tabId], context.scope == scope,
              let binding = binding(for: scope.sourceTabId), binding.id == scope.sourceBindingId else {
            throw RealmDiscoveryConnectionChanged()
        }
        try validateDiscoverySource(binding, sourceTabId: scope.sourceTabId, discoveryTabId: tabId)
        try context.validate()
        return (context, binding)
    }

    private func reviewAssurance(
        _ scope: RealmDiscoveryAssuranceScope, requestID: UUID, tabId: UUID
    ) async throws -> (RealmDiscoveryReply.Payload, RealmDiscoveryValidation) {
        let (context, binding) = try assuranceSource(scope, tabId: tabId)
        assuranceSources[tabId]?.pendingReview = requestID
        let result = try await binding.getApplicationAssurance(in: context.snapshot, validate: context.validate)
        _ = try assuranceSource(scope, tabId: tabId)
        guard assuranceSources[tabId]?.pendingReview == requestID else { throw CancellationError() }
        let payload = result.valueJson.flatMap {
            try? JSONDecoder().decode(AssuranceResult.self, from: Data($0.utf8))
        }
        let review = RealmDiscoveryAssuranceReview(
            source: scope, reviewId: requestID,
            application: payload?.application ?? RealmDiscoveryApplicationHealth(
                unavailableCode: result.unavailableCode ?? "ASSURANCE_INVALID"
            ),
            rows: payload?.rows ?? []
        )
        assuranceSources[tabId]?.review = review
        return (.assurance(review), context.validate)
    }

    private func reviewDetail(
        _ scope: RealmDiscoveryAssuranceScope, reviewId: UUID, actrId: String, digest: String, tabId: UUID
    ) async throws -> (RealmDiscoveryReply.Payload, RealmDiscoveryValidation) {
        let (context, binding) = try assuranceSource(scope, tabId: tabId)
        func stillCurrent(_ review: RealmDiscoveryAssuranceReview?) -> Bool {
            guard review?.reviewId == reviewId else { return false }
            let now = UInt64(max(0, Date().timeIntervalSince1970 * 1000))
            return review?.rows.contains {
                $0.actrId == actrId && $0.stateDigestHex == digest && ($0.validUntilMs ?? 0) > now
            } == true
        }
        guard stillCurrent(context.review) else { throw AssuranceFailure(code: "STATE_CHANGED") }
        let result = try await binding.getActrAssuranceDetail(
            in: context.snapshot, actrId: actrId, digest: digest, validate: context.validate
        )
        let (latest, _) = try assuranceSource(scope, tabId: tabId)
        guard stillCurrent(latest.review) else { throw AssuranceFailure(code: "STATE_CHANGED") }
        guard let json = result.valueJson else {
            throw AssuranceFailure(code: result.unavailableCode ?? "ASSURANCE_INVALID")
        }
        let detail = try JSONDecoder().decode(RealmDiscoveryAssuranceEvidence.self, from: Data(json.utf8))
        return (.assuranceDetail(RealmDiscoveryAssuranceDetail(reviewId: reviewId, evidence: detail)), context.validate)
    }

    private func validateDiscoverySource(_ binding: RealmServiceBinding, sourceTabId: UUID, discoveryTabId: UUID) throws {
        let tabs = openTabs()
        guard tabs.contains(where: { $0.id == discoveryTabId && $0.systemTabType == .actrDiscovery }),
              tabs.contains(where: { $0.id == sourceTabId }),
              self.binding(for: sourceTabId) === binding else {
            throw RealmServiceError(message: "The selected application tab or Discovery page is no longer available.")
        }
    }

    func call(
        _ request: RealmServiceCall, tabId: UUID, uploadScope: RealmServiceUploadScope? = nil, file: RendererUploadFile? = nil
    ) async throws -> Data {
        guard let binding = bindings[tabId] else {
            throw RealmServiceError(message: "The tab has no Realm Service.")
        }
        if let edges = request.topologyEdges {
            guard request.upload == nil, let source = binding as? RealmServiceBinding, source.topologyAllowed else {
                throw RealmServiceError(message: "No application topology for this tab.")
            }
            try source.topology.setActiveTopology(edgesJson: edges)
            for tab in openTabs() where tab.systemTabType == .actrDiscovery {
                topologyHandler?(tab.id, source.id)
            }
            return Data()
        }
        if let upload = request.upload {
            guard let uploadScope, let binding = binding as? RealmServiceBinding else {
                throw RealmServiceError(message: "The renderer upload scope is unavailable.")
            }
            return try await binding.callUpload(request, upload, scope: uploadScope, file: file)
        }
        return try await binding.call(request)
    }

    func subscribe(_ request: RealmServiceEventSubscription, tabId: UUID) async throws {
        if let streamId = request.streamId {
            guard request.events.isEmpty else {
                throw RealmServiceError(message: "A DataStream registration must contain only a stream ID.")
            }
            try await subscribeReplyStream(streamId, subscriptionId: request.id, tabId: tabId)
            return
        }
        guard let binding = bindings[tabId] else {
            throw RealmServiceError(message: "The tab has no Realm Service.")
        }
        pendingSubscriptions[request.id] = tabId
        eventGeneration &+= 1
        let generation = eventGeneration
        bindingEventGenerations[binding.id] = generation
        // The actr may publish as soon as subscribe selects its event peer,
        // before the subscribe reply crosses the Renderer/Host IPC boundary.
        // Register first so publish can already address this subscription.
        subscriptions[request.id] = (binding.id, Set(request.events))
        updateRoutingSnapshot()
        defer {
            pendingSubscriptions.removeValue(forKey: request.id)
            cancelledSubscriptions.remove(request.id)
        }
        func rollback() async {
            subscriptions.removeValue(forKey: request.id)
            updateRoutingSnapshot()
            if !subscriptions.values.contains(where: { $0.bindingId == binding.id }) {
                // This request may be an older, superseded generation. If it
                // removes the last routing entry, tear down the latest peer
                // selected for the binding rather than leaving it enabled.
                let teardownGeneration = bindingEventGenerations[binding.id] ?? generation
                await binding.suspendEvents(ifGeneration: teardownGeneration)
            }
        }
        do {
            try await binding.subscribe(events: request.events, generation: generation)
        } catch {
            await rollback()
            throw error
        }
        guard bindings[tabId] === binding, !cancelledSubscriptions.contains(request.id) else {
            await rollback()
            throw CancellationError()
        }
    }

    func unsubscribe(_ subscriptionId: UUID, tabId: UUID) {
        if failReplyStream(subscriptionId, tabId: tabId) { return }
        if pendingSubscriptions[subscriptionId] == tabId {
            cancelledSubscriptions.insert(subscriptionId)
            return
        }
        guard let existing = subscriptions[subscriptionId],
              let tab = bindingTabs[existing.bindingId], tab == tabId,
              let binding = bindings[tabId] else { return }
        subscriptions.removeValue(forKey: subscriptionId)
        updateRoutingSnapshot()
        if !subscriptions.values.contains(where: { $0.bindingId == existing.bindingId }),
           let generation = bindingEventGenerations[existing.bindingId] {
            Task { @MainActor in
                // A new subscription may have appeared before this task runs.
                guard !subscriptions.values.contains(where: {
                    $0.bindingId == existing.bindingId
                }) else { return }
                await binding.suspendEvents(ifGeneration: generation)
            }
        }
    }

    /// Retires every event subscription owned by a tab's renderer without
    /// stopping the Front. A crashed renderer cannot run its JS cleanup, and
    /// crash recovery reuses the tab ID, so both established and still-pending
    /// registrations must stop receiving events immediately.
    func retireSubscriptions(for tabId: UUID) {
        retireReplyStreams(for: tabId)
        guard let binding = bindings[tabId] else { return }
        let bindingId = binding.id
        let retired = subscriptions.filter { $0.value.bindingId == bindingId }
        for (subscriptionId, _) in retired {
            subscriptions.removeValue(forKey: subscriptionId)
        }
        updateRoutingSnapshot()
        // Keep this robust even if a pending registration has not entered the
        // early-routing table yet. The late reply still rolls back through
        // cancelledSubscriptions, but no renderer-owned pending state remains.
        let pending = pendingSubscriptions.filter { $0.value == tabId }.map(\.key)
        for subscriptionId in pending {
            cancelledSubscriptions.insert(subscriptionId)
            pendingSubscriptions.removeValue(forKey: subscriptionId)
        }
        guard !retired.isEmpty,
              !subscriptions.values.contains(where: { $0.bindingId == bindingId }),
              let generation = bindingEventGenerations[bindingId] else { return }
        Task { @MainActor in
            // A replacement renderer may already have subscribed again.
            guard !subscriptions.values.contains(where: { $0.bindingId == bindingId }) else { return }
            await binding.suspendEvents(ifGeneration: generation)
        }
    }

    private func subscribeReplyStream(_ streamId: String, subscriptionId: UUID, tabId: UUID) async throws {
        guard let binding = bindings[tabId] as? any RealmServiceReplyStreaming,
              replyStreams[subscriptionId] == nil else {
            throw RealmServiceError(message: "The tab has no available Realm Service DataStream binding.")
        }
        let key = ReplyStreamKey(bindingId: binding.id, streamId: streamId)
        guard !replyStreams.values.contains(where: { $0.key == key }) else {
            throw RealmServiceError(message: "The Service DataStream is already registered.")
        }
        let registration = Task {
            try await waitForReplyTeardown(key)
            try Task.checkCancellation()
            try await binding.registerReplyStream(streamId, subscriptionId: subscriptionId) { [weak self] chunk in
                await self?.publishReplyChunk(chunk, subscriptionId: subscriptionId)
            } fail: { [weak self] failure in
                await self?.publishReplyFailure(failure, subscriptionId: subscriptionId)
            }
        }
        replyStreams[subscriptionId] = ReplyRegistration(tabId: tabId, key: key, binding: binding, task: registration)
        do {
            try await registration.value
            guard replyStreams[subscriptionId]?.binding === binding else { throw CancellationError() }
        } catch {
            _ = failReplyStream(subscriptionId, tabId: tabId)
            throw error
        }
    }

    private func waitForReplyTeardown(_ key: ReplyStreamKey) async throws {
        let deadline = ContinuousClock.now + .seconds(5)
        while replyTeardowns[key] != nil {
            guard ContinuousClock.now < deadline else {
                throw RealmServiceError(message: "The previous Service reply stream is still closing. Retry registration.")
            }
            try await Task.sleep(for: .milliseconds(25))
        }
    }

    private func publishReplyChunk(_ chunk: ActrBindings.DataChunk, subscriptionId: UUID) async {
        guard let stream = replyStreams[subscriptionId] else { return }
        replyStreams[subscriptionId]?.lastSequence = max(stream.lastSequence, chunk.sequence)
        // The stream worker awaits delivery, so later frames cannot pass a failed frame.
        let deliver = replyDelivery(to: stream.tabId, event: RealmServiceEvent(
            subscriptionId: subscriptionId, event: chunk.streamId, payload: chunk.payload, sequence: chunk.sequence
        ))
        await deliver()
    }

    func failReplyStream(_ subscriptionId: UUID, tabId: UUID) -> Bool {
        guard let stream = replyStreams[subscriptionId], stream.tabId == tabId else { return false }
        replyStreams.removeValue(forKey: subscriptionId)
        stream.task.cancel()
        if replyTeardowns[stream.key] != nil { return true }
        let teardown = Task {
            // FFI can finish even after cancellation. A same-ID replacement must
            // wait for both registration and its native cleanup before starting.
            _ = await stream.task.result
            await stream.binding.unregisterReplyStream(subscriptionId)
            if replyTeardowns[stream.key]?.subscriptionId == subscriptionId {
                replyTeardowns.removeValue(forKey: stream.key)
            }
        }
        replyTeardowns[stream.key] = ReplyTeardown(subscriptionId: subscriptionId, task: teardown)
        return true
    }

    private func publishReplyFailure(_ failure: RealmServiceFailure, subscriptionId: UUID) async {
        guard let tabId = replyStreams[subscriptionId]?.tabId,
              let event = retireReplyForFailure(failure, subscriptionId: subscriptionId) else { return }
        await replyDelivery(to: tabId, event: event)()
    }

    func retireReplyForFailure(
        _ failure: RealmServiceFailure, subscriptionId: UUID, expectedTab: UUID? = nil,
        replacingSequence: UInt64? = nil
    ) -> RealmServiceEvent? {
        guard let stream = replyStreams[subscriptionId],
              expectedTab == nil || expectedTab == stream.tabId,
              failReplyStream(subscriptionId, tabId: stream.tabId) else { return nil }
        let nextSequence = stream.lastSequence < UInt64.max ? stream.lastSequence + 1 : UInt64.max
        return RealmServiceEvent(
            subscriptionId: subscriptionId, event: stream.key.streamId, payload: Data(),
            sequence: replacingSequence ?? nextSequence, failure: failure
        )
    }

    private func retireReplyStreams(for tabId: UUID) {
        for id in replyStreams.filter({ $0.value.tabId == tabId }).keys {
            unsubscribe(id, tabId: tabId)
        }
    }

    nonisolated func publish(bindingId: UUID, event: String, payload: Data) {
        // Capture ownership before hopping to the MainActor. Enumerating only
        // inside the task would let a replacement subscription inherit an
        // event that arrived while its predecessor was still registered.
        let eligible = routingSnapshot.matching(bindingId: bindingId, event: event)
        Task { @MainActor in
            guard let tabId = bindingTabs[bindingId] else { return }
            for subscriptionId in eligible {
                guard let subscription = subscriptions[subscriptionId],
                      subscription.bindingId == bindingId,
                      subscription.events.contains(event) else { continue }
                eventHandler?(tabId, RealmServiceEvent(
                    subscriptionId: subscriptionId, event: event, payload: payload
                ))
            }
        }
    }
}

/// The Rust callback is synchronous so `publish` snapshots eligible
/// subscriptions before any executor hop can observe a replacement.
final class RealmServiceEventRelay: ActrBindings.ServiceEventListener, @unchecked Sendable {
    private let bindingId: UUID
    private let registry: RealmServiceBindings

    init(bindingId: UUID, registry: RealmServiceBindings = .shared) {
        self.bindingId = bindingId
        self.registry = registry
    }

    func onEvent(event: ActrBindings.ServiceEventBridge) {
        registry.publish(
            bindingId: bindingId, event: event.event, payload: event.payload
        )
    }
}

/// The discovery and peer-selection surface used by Service event routing.
/// Internal so tests can drive out-of-order discoveries without a live Realm.
protocol RealmServiceEventReference: AnyObject, Sendable {
    func discoverService(serviceType: ActrBindings.ActrType) async throws -> ActrBindings.ActrId
    func setServiceEventPeer(peer: ActrBindings.ActrId?) throws
}

extension ActrRefWrapper: RealmServiceEventReference {}

/// Owns the Front's authenticated event peer. Discovery suspends, so the
/// generation is checked again when its result is committed: an older
/// subscription or a retired renderer must never overwrite a newer selection.
actor RealmServiceEventPeerController {
    private var generation: UInt64 = 0
    private var reference: (any RealmServiceEventReference)?
    private(set) var peer: ActrBindings.ActrId?
    private var discoverySequence: UInt64 = 0
    private var committedDiscoverySequence: UInt64 = 0

    struct Discovery: Sendable {
        let target: ActrBindings.ActrId
        fileprivate let generation: UInt64?
        fileprivate let sequence: UInt64
    }

    func select(
        generation: UInt64,
        reference: any RealmServiceEventReference,
        target: ActrBindings.ActrId
    ) throws {
        self.generation = max(self.generation, generation)
        guard self.generation == generation else { throw CancellationError() }
        // The caller has already established this exact RuntimeConnection.
        // Never rediscover and publish a different peer before its Attach succeeds.
        try reference.setServiceEventPeer(peer: target)
        self.reference = reference
        peer = target
        committedDiscoverySequence = discoverySequence
    }

    /// A generation snapshot for `call` only when a subscription is active.
    /// A call that started before the first subscription must not select a peer.
    func activeGeneration() -> UInt64? {
        reference == nil ? nil : generation
    }

    /// Strictly rediscover the Service for an RPC. The returned discovery is only
    /// a candidate: event routing changes after its replacement Attach succeeds.
    func resolve(
        ifGeneration generation: UInt64?,
        reference: any RealmServiceEventReference,
        serviceType: ActrBindings.ActrType
    ) async throws -> Discovery {
        discoverySequence &+= 1
        let sequence = discoverySequence
        let target = try await reference.discoverService(serviceType: serviceType)
        return Discovery(target: target, generation: generation, sequence: sequence)
    }

    /// Publish a successfully attached RuntimeConnection without letting a slow,
    /// older discovery overwrite a newer selection or revive a cleared peer.
    func commit(
        _ discovery: Discovery,
        reference: any RealmServiceEventReference,
        target: ActrBindings.ActrId
    ) {
        guard let generation = discovery.generation else { return }
        refresh(
            ifGeneration: generation, reference: reference, target: target,
            sequence: discovery.sequence
        )
    }

    /// Follow Service rediscovery without reviving a cleared subscription,
    /// overwriting a newer generation, or committing an older discovery result.
    /// Event-routing failure must not fail RPC.
    private func refresh(
        ifGeneration generation: UInt64,
        reference: any RealmServiceEventReference,
        target: ActrBindings.ActrId,
        sequence: UInt64
    ) {
        guard self.generation == generation, self.reference != nil,
              sequence >= committedDiscoverySequence else { return }
        do {
            try reference.setServiceEventPeer(peer: target)
            self.reference = reference
            peer = target
            committedDiscoverySequence = sequence
        } catch {
            return
        }
    }

    func suspend(ifGeneration generation: UInt64) {
        // The manager may already have issued a newer generation whose
        // discovery never reached this actr. That newer empty-set teardown
        // must still clear the current peer; only an older teardown is stale.
        guard generation >= self.generation else { return }
        clear()
    }

    func clear() {
        // Invalidate an in-flight discovery as well as the committed peer.
        generation &+= 1
        try? reference?.setServiceEventPeer(peer: nil)
        reference = nil
        peer = nil
    }
}

actor RealmServiceBinding: RealmServiceReplyStreaming {
    private struct Provider: Decodable {
        struct Signaling: Decodable {
            let url: String
            let priority: Int
        }

        struct Ice: Decodable {
            let urls: [String]
        }

        let signaling: [Signaling]
        let ice: [Ice]
    }

    private struct ProfileDocument: Decodable {
        let provider: Provider
    }

    struct Connection: Equatable, Sendable {
        let realm: String
        let providerId: String
        let issuerURL: String
        let signalingURL: String
        let stunURLs: [String]
        let turnURLs: [String]
        let verifierProfileSequence: UInt64?

        init(profile: AppProfileInfo, verifiedProfileBody: Data) throws {
            let provider = try JSONDecoder().decode(ProfileDocument.self, from: verifiedProfileBody).provider
            guard let signaling = provider.signaling.sorted(by: { $0.priority < $1.priority }).first,
                  URL(string: signaling.url)?.scheme?.lowercased() == "wss" else {
                throw RealmServiceError(message: "The verified Realm profile has invalid signaling information.")
            }
            let iceURLs = provider.ice.flatMap(\.urls)
            realm = profile.realmName
            providerId = profile.providerId
            issuerURL = profile.issuerUrl
            signalingURL = signaling.url
            stunURLs = iceURLs.filter { $0.hasPrefix("stun:") || $0.hasPrefix("stuns:") }
            turnURLs = iceURLs.filter { $0.hasPrefix("turn:") || $0.hasPrefix("turns:") }
            verifierProfileSequence = profile.verifier.map { _ in profile.sequence }
        }
    }

    // Keep in step with the packaged Service startup in actr run.
    private static let actriumAttachEnabled = false
    private static let peerPreparationTimeoutMs: Int64 = 5_000
    private static let connectionSetupTimeout: Duration = .seconds(30)
    private static let connectionRetryDelay: Duration = .milliseconds(500)
    private static let peerPreparationMaxTransientRetries = 1

    struct RuntimeConnection: Sendable {
        let id = UUID()
        let reference: ActrRefWrapper
        let session: ActrPeerSessionWrapper?
        let target: ActrBindings.ActrId

        func call(route: String, capability: String, payload: Data, timeoutMs: UInt64) async throws -> Data {
            if let session {
                return try await session.call(
                    route: route, capability: capability, payload: payload, timeoutMs: timeoutMs
                )
            }
            return try await reference.callPeer(
                target: target, routeKey: route, requestPayload: payload, timeoutMs: Int64(timeoutMs)
            )
        }


    }

    private struct Capabilities: Decodable {
        struct Service: Decodable {
            let rpc: [String]?
            let events: [String]?
        }
        let hostModules: [String: Service]
    }

    let id: UUID
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("actrium-front-" + UUID().uuidString, isDirectory: true)
    nonisolated let connection: Connection
    nonisolated let topology: ActrTabTopology
    nonisolated let topologyAllowed: Bool
    private let profile: AppProfileInfo
    private let front: Data
    private let metadata: ActriumSessionMetadata
    private let frontType: String
    private let trustedFrontKey: Data
    private let configuration: String
    private let serviceType: ActrBindings.ActrType
    /// Business routes declared by the verified Front manifest.
    let routes: Set<String>
    private let routeCapabilities: [String: String]
    private let events: Set<String>
    private let replyStreamsAllowed: Bool
    private let uploadsAllowed: Bool
    private var uploads = RealmServiceUploadPins<RuntimeConnection>()
    private struct ReplyStream {
        let streamId: String
        let fail: @Sendable (RealmServiceFailure) async -> Void
        var connection: RuntimeConnection?
        var registered = false
        var cancelled = false
        var tearingDown = false
        var peerLost = false
    }
    private var replyStreams: [UUID: ReplyStream] = [:]
    private var replyPeerMonitor: Task<Void, Never>?
    private var activeReplyConnection: RuntimeConnection? {
        replyStreams.values.lazy.filter { !$0.cancelled && !$0.peerLost }.compactMap(\.connection).first
    }
    private let eventRelay: RealmServiceEventRelay
    private let eventPeers = RealmServiceEventPeerController()
    private var startup: (id: UUID, task: Task<RuntimeConnection, Error>)?
    private var recovery: (id: UUID, task: Task<RuntimeConnection, Error>, discoversTarget: Bool)?
    private var setupFailures = RealmServiceSetupFailureTracker()
    private nonisolated let publishedRuntimeID = OSAllocatedUnfairLock<UUID?>(initialState: nil)
    /// The detached old session retained while a verified Local Front
    /// replacement attaches. Ordinary calls stay blocked until commit/rollback.
    private var localFrontHandoff: RuntimeConnection?
    private var stopped = false

    init(
        profile: AppProfileInfo,
        verifiedProfileBody: Data,
        front: Data,
        metadata: ActriumSessionMetadata,
        trustedFrontKey: Data,
        capabilitiesJSON: String,
        permissions: [String]
    ) throws {
        let connection = try Connection(profile: profile, verifiedProfileBody: verifiedProfileBody)
        let capabilities = try JSONDecoder().decode(Capabilities.self, from: Data(capabilitiesJSON.utf8))
        let services = ["service", "host:service"].compactMap { capabilities.hostModules[$0] }
        let streamRPC = Set(["service-stream", "host:service-stream"].flatMap {
            capabilities.hostModules[$0]?.rpc ?? []
        })
        // Verified session metadata owns Attach routes and capabilities. The
        // signed capability manifest additionally declares Service events.
        let declaredRoutes = Set(metadata.routes.map(\.route))
        try self.init(
            connection: connection,
            profile: profile,
            front: front,
            metadata: metadata,
            frontType: profile.packageType,
            serviceType: ActrBindings.ActrType(
                publisher: metadata.program.publisher,
                name: metadata.program.name,
                version: metadata.program.version
            ),
            trustedFrontKey: trustedFrontKey,
            routes: declaredRoutes,
            topologyAllowed: permissions.contains("host:tab.setActiveTopology") || permissions.contains("host:tab"),
            events: Set(services.flatMap { $0.events ?? [] }),
            replyStreamsAllowed: streamRPC.contains("register")
                && permissions.contains(where: { ["host:service-stream", "host:service-stream.register"].contains($0) }),
            uploadsAllowed: streamRPC.isSuperset(of: ["send", "closeUpload"])
                && permissions.contains("host:service-stream.send")
                && permissions.contains("host:service-stream.closeUpload")
                && metadata.programCapabilities.contains("host:service-stream.send")
        )
    }

    private init(
        connection: Connection,
        profile: AppProfileInfo,
        front: Data,
        metadata: ActriumSessionMetadata,
        frontType: String,
        serviceType: ActrBindings.ActrType,
        trustedFrontKey: Data,
        routes: Set<String>,
        topologyAllowed: Bool,
        events: Set<String>,
        replyStreamsAllowed: Bool,
        uploadsAllowed: Bool
    ) throws {
        self.connection = connection
        self.profile = profile
        self.topologyAllowed = topologyAllowed
        let bindingId = UUID()
        self.id = bindingId
        self.eventRelay = RealmServiceEventRelay(bindingId: bindingId)
        self.front = front
        self.metadata = metadata
        self.frontType = frontType
        self.serviceType = serviceType
        self.trustedFrontKey = trustedFrontKey
        self.routes = routes
        self.routeCapabilities = metadata.routes.reduce(into: [String: String]()) { capabilities, route in
            capabilities[route.route] = route.capabilities.first
        }
        self.events = events
        self.replyStreamsAllowed = replyStreamsAllowed
        self.uploadsAllowed = uploadsAllowed

        let encoder = JSONEncoder()
        encoder.outputFormatting = [.withoutEscapingSlashes]
        func literal<T: Encodable>(_ value: T) throws -> String {
            try String(decoding: encoder.encode(value), as: UTF8.self)
        }
        self.topology = try ActrTabTopology(packagesJson: literal(Self.discoveryPackages(profile)))
        var configuration = try """
        edition = 1
        [signaling]
        url = \(literal(connection.signalingURL))
        [issuer_endpoint]
        url = \(literal(connection.issuerURL))
        [deployment]
        realm = \(literal(connection.realm))
        [hyper]
        data_dir = \(literal(directory.path))
        [discovery]
        visible = false
        [webrtc]
        stun_urls = \(literal(connection.stunURLs))
        turn_urls = \(literal(connection.turnURLs))
        [[acl.rules]]
        permission = "allow"
        type = \(literal("\(serviceType.publisher)/\(serviceType.name)@\(serviceType.version)"))
        realm = "self"
        [[trust]]
        kind = "static"
        pubkey_b64 = \(literal(trustedFrontKey.base64EncodedString()))
        """
        if let verifier = profile.verifier {
            configuration += try """

            [verifier]
            url = \(literal(verifier.url))
            public_key = \(literal(verifier.publicKey))
            policy_digest = \(literal(verifier.policyDigest))
            profile_sequence = \(profile.sequence)
            """
        }
        self.configuration = configuration
    }

    func replacingConnection(_ connection: Connection, profile: AppProfileInfo) throws -> RealmServiceBinding {
        guard !stopped else { throw CancellationError() }
        return try RealmServiceBinding(
            connection: connection, profile: profile, front: front, metadata: metadata, frontType: frontType,
            serviceType: serviceType, trustedFrontKey: trustedFrontKey, routes: routes,
            topologyAllowed: topologyAllowed, events: events,
            replyStreamsAllowed: replyStreamsAllowed, uploadsAllowed: uploadsAllowed
        )
    }

    /// Prepare a replacement binding without sending a business RPC.
    func prepareForSwitch() async throws {
        try Task.checkCancellation()
        _ = try await connect()
        guard !stopped else { throw CancellationError() }
        try Task.checkCancellation()
    }

    func call(_ request: RealmServiceCall) async throws -> Data {
        guard request.upload == nil, !stopped, routes.contains(request.route),
              (1...300_000).contains(request.timeoutMs), request.payload.count <= 1_048_576 else {
            throw RealmServiceError(message: "The Service call is outside this tab's declared capabilities.")
        }
        let deadline = RealmServiceCallDeadline(request: request)
        guard deadline.remainingNanoseconds() > 0 else {
            throw ActrBindings.ActrError.TimedOut
        }
        let eventGeneration = await eventPeers.activeGeneration()
        let connection = try await deadline.waitForConnection(
            operation: { try await self.selectReplyConnection(eventGeneration: eventGeneration) },
            lastFailure: { await self.setupFailures.currentError }
        )
        guard !stopped else { throw CancellationError() }
        do {
            return try await deadline.dispatch { remainingMs in
                try await connection.call(
                    route: request.route,
                    capability: routeCapabilities[request.route] ?? "service",
                    payload: request.payload,
                    timeoutMs: remainingMs
                )
            }
        } catch let error as ActrBindings.ActrError {
            if case .ConnectionNotReady = error {
                failReplies(for: connection.target)
                uploads.invalidate { $0.id == connection.id }
            }
            throw error
        }
    }

    func callUpload(
        _ request: RealmServiceCall, _ upload: RealmServiceCall.Upload, scope: RealmServiceUploadScope, file: RendererUploadFile?
    ) async throws -> Data {
        guard uploadsAllowed, scope.isCurrent, !stopped, localFrontHandoff == nil,
              (1...300_000).contains(request.timeoutMs) else {
            throw RealmServiceError(message: "The Service upload is outside this tab's declared capabilities.")
        }
        if upload.action == .open {
            try validateUploadRPC(request)
            return try await openUpload(request, scope: scope)
        }
        guard let id = upload.id else { throw RealmServiceError(message: "Missing Service upload ID.") }
        if upload.action == .close {
            uploads.close(id, scope: scope)
            return Data()
        }
        if upload.action == .send {
            guard let streamId = upload.streamId, RealmServiceEventSubscription.isValidStreamID(streamId),
                  let chunkSize = upload.chunkSize, (1...65_535).contains(chunkSize),
                  upload.fileId == file?.reference.fileId,
                  file == nil ? request.payload.count <= GuestFileImportCall.maxBytes : request.payload.isEmpty else {
                throw RealmServiceError(message: "Invalid Service upload file.")
            }
            let pin = try uploads.acquire(id, scope: scope, sending: true)
            defer { uploads.release(id) }
            try await writeUpload(request, id: id, streamId: streamId, chunkSize: chunkSize, pin: pin, file: file)
            return Data()
        }
        try validateUploadRPC(request)
        let pin = try uploads.acquire(id, scope: scope, sending: false)
        defer { uploads.release(id) }
        let response = try await uploadRPC(request, peer: pin.peer)
        guard uploads.isActive(id) else { throw CancellationError() }
        return response
    }

    private func validateUploadRPC(_ request: RealmServiceCall) throws {
        guard routes.contains(request.route), request.payload.count <= 1_048_576 else {
            throw RealmServiceError(message: "The Service upload RPC is outside this tab's declared capabilities.")
        }
    }

    private func openUpload(_ request: RealmServiceCall, scope: RealmServiceUploadScope) async throws -> Data {
        guard let initialRemaining = request.remainingOpenMilliseconds() else { throw ActrBindings.ActrError.TimedOut }
        try uploads.reserve(request.id, route: request.route, scope: scope)
        do {
            let generation = await eventPeers.activeGeneration()
            let setupDeadline = RealmServiceCallDeadline(timeoutMs: Int(clamping: initialRemaining))
            let peer = try await setupDeadline.waitForConnection(
                operation: { try await self.selectReplyConnection(eventGeneration: generation) },
                lastFailure: { await self.setupFailures.currentError }
            )
            guard let remaining = request.remainingOpenMilliseconds() else { throw ActrBindings.ActrError.TimedOut }
            guard publishedRuntimeID.withLock({ $0 == peer.id }) else {
                throw RealmServiceError(message: "The Service connection changed. Start a new upload.")
            }
            try uploads.pin(request.id, peer: peer)
            let response = try await uploadRPC(request, peer: peer, timeoutMs: remaining)
            guard request.remainingOpenMilliseconds() != nil else { throw ActrBindings.ActrError.TimedOut }
            guard uploads.isActive(request.id) else { throw CancellationError() }
            uploads.release(request.id)
            return response
        } catch {
            uploads.close(request.id, scope: scope)
            throw error
        }
    }

    private func uploadRPC(
        _ request: RealmServiceCall, peer: RuntimeConnection, timeoutMs: UInt64? = nil
    ) async throws -> Data {
        try await peer.call(
            route: request.route, capability: routeCapabilities[request.route] ?? "service",
            payload: request.payload, timeoutMs: timeoutMs ?? UInt64(request.timeoutMs)
        )
    }

    private func writeUpload(
        _ request: RealmServiceCall, id: UUID, streamId: String, chunkSize: Int,
        pin: (peer: RuntimeConnection, route: String), file: RendererUploadFile?
    ) async throws {
        try await RealmServiceUploadDeadline.run(for: .milliseconds(request.timeoutMs)) {
            try await self.writeUploadChunks(
                request, id: id, streamId: streamId, chunkSize: chunkSize, pin: pin, file: file
            )
        }
    }

    private func writeUploadChunks(
        _ request: RealmServiceCall, id: UUID, streamId: String, chunkSize: Int,
        pin: (peer: RuntimeConnection, route: String), file: RendererUploadFile?
    ) async throws {
        let size = file?.reference.size ?? request.payload.count
        for (sequence, range) in RealmServiceUploadChunks.ranges(end: size, chunkSize: chunkSize) {
            try Task.checkCancellation()
            guard uploads.isActive(id) else { throw CancellationError() }
            let payload = try await file?.read(offset: range.lowerBound, count: range.count) ?? request.payload.subdata(in: range)
            try Task.checkCancellation()
            guard uploads.isActive(id) else { throw CancellationError() }
            let chunk = ActrBindings.DataChunk(
                streamId: streamId, sequence: sequence, payload: payload,
                metadata: [], timestampMs: Int64(Date().timeIntervalSince1970 * 1_000)
            )
            if let session = pin.peer.session {
                try await session.sendDataChunk(
                    route: pin.route, capability: "host:service-stream.send", chunk: chunk,
                    payloadType: .streamReliable, timeoutMs: UInt64(request.timeoutMs)
                )
            } else {
                try await pin.peer.reference.sendDataChunk(
                    target: pin.peer.target, chunk: chunk, payloadType: .streamReliable
                )
            }
        }
        try Task.checkCancellation()
        guard uploads.isActive(id) else { throw CancellationError() }
    }

    func discover(publish: @escaping DiscoveryPublisher) async throws -> DiscoveryResult {
        guard !stopped else { throw CancellationError() }
        let edges = try JSONDecoder().decode([[String]].self, from: Data(topology.activeEdges().utf8))
        let snapshot = try await Self.discoverySnapshot(in: profile, activeEdges: edges, publish: publish) {
            let connection = try await self.readyConnection()
            let reference = connection.reference
            let front = reference.actrId()
            return DiscoveryConnection(
                front: front, service: connection.target,
                kind: connection.session == nil ? .rpc : .attach,
                prepareService: { target in
                    // An attached session has already been verified by readyConnection().
                    if connection.session == nil {
                        try await reference.preparePeerRpc(target: target, timeoutMs: Self.peerPreparationTimeoutMs)
                    }
                },
                lookup: { type in
                    try await reference.discoverProfileCandidates(targetType: type, count: Self.discoveryCandidateLimit)
                },
                validate: { [publishedRuntimeID] in
                    guard publishedRuntimeID.withLock({ $0 }) == connection.id,
                          reference.actrId() == front else {
                        throw RealmDiscoveryConnectionChanged()
                    }
                }
            )
        }
        guard !stopped else { throw CancellationError() }
        return snapshot
    }

    func getApplicationAssurance(
        in snapshot: RealmDiscoverySnapshot, validate: RealmDiscoveryValidation
    ) async throws -> ActrBindings.VerifierResponse {
        guard profile.verifier != nil else {
            return ActrBindings.VerifierResponse(valueJson: nil, unavailableCode: "VERIFIER_NOT_CONFIGURED")
        }
        guard let peers = snapshot.connection else { throw RealmDiscoveryConnectionChanged() }
        let connection = try await readyConnection()
        try validate()
        let response = await connection.reference.getApplicationAssurance(
            frontId: peers.frontId, serviceId: peers.serviceId,
            dependencyIds: snapshot.instances.flatMap(\.actrIds)
        )
        try validate()
        return response
    }

    func getActrAssuranceDetail(
        in snapshot: RealmDiscoverySnapshot, actrId: String, digest: String, validate: RealmDiscoveryValidation
    ) async throws -> ActrBindings.VerifierResponse {
        guard let front = snapshot.connection?.frontId else { throw RealmDiscoveryConnectionChanged() }
        let connection = try await readyConnection()
        try validate()
        let response = await connection.reference.getActrAssuranceDetail(
            frontId: front, actrId: actrId, expectedStateDigest: digest
        )
        try validate()
        return response
    }

    // The signaling route candidate response is capped at this size.
    private static let discoveryCandidateLimit: UInt32 = 64
    typealias DiscoveryLookup = @Sendable (ActrBindings.ActrType) async throws -> [ActrBindings.ActrId]
    typealias DiscoveryPublisher = @Sendable (RealmDiscoveryProgress, @escaping RealmDiscoveryValidation) async throws -> Void

    struct DiscoveryConnection: Sendable {
        let front: ActrBindings.ActrId
        let service: ActrBindings.ActrId
        let kind: RealmDiscoveryConnection.Kind
        let prepareService: @Sendable (ActrBindings.ActrId) async throws -> Void
        let lookup: DiscoveryLookup
        let validate: RealmDiscoveryValidation
    }

    struct DiscoveryResult: Sendable {
        let snapshot: RealmDiscoverySnapshot
        let validate: RealmDiscoveryValidation
    }

    nonisolated private static func discoveryPackages(_ profile: AppProfileInfo) -> [RealmDiscoveryPackage] {
        profile.packages.map { package in
            RealmDiscoveryPackage(
                reference: package.reference, actrType: package.actrType,
                dependencies: package.dependencies.map { .init(alias: $0.alias, targetPackage: $0.targetPackage) }
            )
        }
    }

    static func discoverySnapshot(
        in profile: AppProfileInfo, activeEdges: [[String]]? = nil, publish: @escaping DiscoveryPublisher,
        connect: () async throws -> DiscoveryConnection
    ) async throws -> DiscoveryResult {
        let packages = discoveryPackages(profile)
        let app = RealmDiscoveryApp(
            displayName: profile.displayName, providerId: profile.providerId,
            profileSequence: String(profile.sequence), verifierUrl: profile.verifier?.url
        )
        try await publish(.profile(RealmDiscoverySnapshot(
            realm: profile.realmName, frontPackage: profile.frontPackage, primaryPackage: profile.primaryPackage,
            packages: packages, app: app, activeEdges: activeEdges
        )), {})
        let connection = try await connect()
        try await connection.prepareService(connection.service)
        try connection.validate()
        let peers = RealmDiscoveryConnection(
            frontId: renderActrId(connection.front), serviceId: renderActrId(connection.service), kind: connection.kind
        )
        try await publish(.connected(peers), connection.validate)
        let instances = try await discoverInstances(
            packages, realm: profile.realmName, publish: publish, validate: connection.validate, lookup: connection.lookup
        )
        try connection.validate()
        let snapshot = RealmDiscoverySnapshot(
            realm: profile.realmName, frontPackage: profile.frontPackage, primaryPackage: profile.primaryPackage,
            packages: packages, connection: peers, instances: instances, app: app, activeEdges: activeEdges
        )
        return DiscoveryResult(snapshot: snapshot, validate: connection.validate)
    }

    private static func discoverInstances(
        _ packages: [RealmDiscoveryPackage], realm: String, publish: @escaping DiscoveryPublisher,
        validate: @escaping RealmDiscoveryValidation, lookup: @escaping DiscoveryLookup
    ) async throws -> [RealmDiscoveryInstances] {
        try await withThrowingTaskGroup(of: RealmDiscoveryInstances.self) { group in
            for actrType in Set(packages.map(\.actrType)) {
                group.addTask {
                    do {
                        let parts = try ActriumCore.parseActrType(raw: actrType)
                        let type = ActrBindings.ActrType(publisher: parts.publisher, name: parts.name, version: parts.version)
                        let ids = try await lookup(type)
                        return RealmDiscoveryInstances(
                            actrType: actrType,
                            actrIds: Set(ids.filter { $0.realm == realm }.map(renderActrId)).sorted(),
                            limitReached: ids.count >= Int(discoveryCandidateLimit)
                        )
                    } catch ActrBindings.ActrError.NotFound(_) {
                        return RealmDiscoveryInstances(actrType: actrType, actrIds: [])
                    } catch {
                        try Task.checkCancellation()
                        return RealmDiscoveryInstances(actrType: actrType, actrIds: [], errorMessage: error.localizedDescription)
                    }
                }
            }
            var results: [RealmDiscoveryInstances] = []
            for try await result in group {
                try validate()
                try await publish(.instances(result), validate)
                results.append(result)
            }
            return results.sorted { $0.actrType < $1.actrType }
        }
    }

    private static func renderActrId(_ id: ActrBindings.ActrId) -> String {
        "\(String(id.serialNumber, radix: 16)).\(id.realm)"
    }

    func prepareLocalFront() async throws {
        // Resolve the selected Service before installing the renderer.
        _ = try await connect()
    }

    /// Release the old lease only after its replacement has been verified.
    /// The node and Actr identity remain alive so a failed replacement can
    /// restore an authenticated session without restarting the old renderer.
    func suspendForLocalFrontReplacement() async throws {
        guard localFrontHandoff == nil else { return }
        let connection = try await readyConnection()
        localFrontHandoff = connection
        uploads.removeAll()
        publishedRuntimeID.withLock { $0 = nil }
        try await connection.session?.detach()
    }

    /// Re-Attach the old Front after a failed replacement. Calls remain blocked
    /// while this is in flight, and a later retry can use the retained node.
    func restoreAfterFailedLocalFrontReplacement() async throws {
        guard !stopped, let handoff = localFrontHandoff else { return }
        guard let session = handoff.session else {
            publishedRuntimeID.withLock { $0 = handoff.id }
            localFrontHandoff = nil
            return
        }
        try? await session.detach()
        let replacement = try await openConnection(using: handoff.reference)
        do {
            try Task.checkCancellation()
            guard !stopped else { throw CancellationError() }
            localFrontHandoff = nil
            publishStartup(replacement, id: UUID())
        } catch {
            try? await replacement.session?.detach()
            throw error
        }
    }

    private func findService(using reference: ActrRefWrapper) async throws -> ActrBindings.ActrId {
        // Every Front, downloaded or local, must discover the unique Service
        // selected by the verified App Profile rather than an arbitrary peer.
        try await reference.discoverService(serviceType: serviceType)
    }

    func subscribe(events requestedEvents: [String], generation: UInt64) async throws {
        let requested = Set(requestedEvents)
        guard !stopped, !requested.isEmpty, requested.isSubset(of: events) else {
            throw RealmServiceError(message: "The Service event subscription is outside this tab's declared capabilities.")
        }
        let connection = try await readyConnection(resolveTargetForCall: !Self.actriumAttachEnabled)
        guard !stopped else { throw CancellationError() }
        try await eventPeers.select(
            generation: generation,
            reference: connection.reference,
            target: connection.target
        )
        guard !stopped else {
            await eventPeers.suspend(ifGeneration: generation)
            throw CancellationError()
        }
    }

    func suspendEvents(ifGeneration generation: UInt64) async {
        await eventPeers.suspend(ifGeneration: generation)
    }

    private func clearEventPeer() async {
        await eventPeers.clear()
    }

    func registerReplyStream(
        _ streamId: String,
        subscriptionId: UUID,
        deliver: @escaping @Sendable (ActrBindings.DataChunk) async -> Void,
        fail: @escaping @Sendable (RealmServiceFailure) async -> Void
    ) async throws {
        guard replyStreamsAllowed, !stopped,
              RealmServiceEventSubscription.isValidStreamID(streamId) else {
            throw RealmServiceError(message: "The Service DataStream cannot be registered.")
        }
        // An earlier failed native teardown still owns this ID. Retry it
        // before asking Rust to reserve the same ID again.
        if let old = replyStreams.first(where: { $0.value.streamId == streamId && $0.value.cancelled }) {
            try await finishReplyTeardown(old.key)
        }
        guard !stopped, !replyStreams.values.contains(where: { $0.streamId == streamId }) else {
            throw RealmServiceError(message: "The Service DataStream cannot be registered.")
        }
        replyStreams[subscriptionId] = ReplyStream(streamId: streamId, fail: fail)
        do {
            let connection = try await selectReplyConnection()
            try Task.checkCancellation()
            if replyStreams.values.contains(where: { $0.connection?.target == connection.target && $0.peerLost }) {
                throw RealmServiceError(message: "The previous Service reply stream is closing. Retry the registration.")
            }
            replyStreams[subscriptionId]?.connection = connection
            startReplyPeerMonitor(for: connection)
            let callback = RealmServiceDataChunkCallback(
                expectedSender: connection.target, onChunk: deliver, onFailure: fail
            )
            // Let the native call report its result even if the renderer
            // cancels while the registration is in flight.
            try await Task {
                try await connection.reference.registerServiceStream(
                    streamId: streamId, service: connection.target, callback: callback
                )
            }.value
            replyStreams[subscriptionId]?.registered = true
            if stopped || Task.isCancelled || replyStreams[subscriptionId]?.cancelled == true
                || replyStreams[subscriptionId]?.peerLost == true {
                throw CancellationError()
            }
        } catch {
            if replyStreams[subscriptionId]?.registered != true {
                replyStreams.removeValue(forKey: subscriptionId)
            }
            stopReplyPeerMonitorIfIdle()
            throw error
        }
    }

    func unregisterReplyStream(_ subscriptionId: UUID) async {
        guard replyStreams[subscriptionId] != nil else { return }
        replyStreams[subscriptionId]?.cancelled = true
        stopReplyPeerMonitorIfIdle()
        do {
            try await finishReplyTeardown(subscriptionId)
        } catch {
            NSLog("Could not unregister Service DataStream: %@", error.localizedDescription)
        }
    }

    private func finishReplyTeardown(_ subscriptionId: UUID) async throws {
        guard let stream = replyStreams[subscriptionId], stream.registered, !stream.tearingDown,
              let reference = stream.connection?.reference else { return }
        replyStreams[subscriptionId]?.tearingDown = true
        defer { replyStreams[subscriptionId]?.tearingDown = false }
        try await Task { try await reference.unregisterServiceStream(streamId: stream.streamId) }.value
        replyStreams.removeValue(forKey: subscriptionId)
    }

    private func startReplyPeerMonitor(for connection: RuntimeConnection) {
        guard replyPeerMonitor == nil else { return }
        // A reply can outlive all request traffic, and Relay can remain connected
        // to signaling after the selected Service goes away.
        replyPeerMonitor = Task { [weak self, serviceType] in
            var interval = 5
            let lost = await RealmServiceReplySelection.waitForPeerLoss(
                waitForCheck: {
                    try await Task.sleep(for: .seconds(interval))
                    interval = min(interval * 2, 30)
                },
                isPeerMissing: { try await Self.replyPeerIsMissing(connection, serviceType: serviceType) },
                onDiscoveryError: { error in
                    NSLog("Could not check Service DataStream peer availability: %@", error.localizedDescription)
                }
            )
            guard lost else { return }
            await self?.failReplies(for: connection.target)
        }
    }

    private static func replyPeerIsMissing(
        _ connection: RuntimeConnection, serviceType: ActrBindings.ActrType
    ) async throws -> Bool {
        let reference = connection.reference
        do {
            return try await reference.discoverService(serviceType: serviceType) != connection.target
        } catch ActrBindings.ActrError.NotFound {
            // The signaling server returns at most 64 ranked candidates.
            // When the result reaches that cap, absence is inconclusive.
            let limit: UInt32 = 64
            do {
                let candidates = try await reference.discover(targetType: serviceType, count: limit)
                return RealmServiceReplySelection.isPeerMissing(
                    connection.target, candidates: candidates, limit: Int(limit)
                )
            } catch ActrBindings.ActrError.NotFound {
                return true
            }
        }
    }

    private func stopReplyPeerMonitorIfIdle() {
        guard activeReplyConnection == nil else { return }
        replyPeerMonitor?.cancel()
        replyPeerMonitor = nil
    }

    private func failReplies(for target: ActrBindings.ActrId) {
        guard !Task.isCancelled, activeReplyConnection?.target == target else { return }
        let failure = RealmServiceFailure(code: "realm_service_peer_lost", message: "The Service for this reply stream is unavailable.")
        for (id, stream) in replyStreams where stream.connection?.target == target && !stream.cancelled && !stream.peerLost {
            replyStreams[id]?.peerLost = true
            Task { await stream.fail(failure) }
        }
        stopReplyPeerMonitorIfIdle()
    }

    private func selectReplyConnection(eventGeneration: UInt64? = nil) async throws -> RuntimeConnection {
        let connection = try await RealmServiceReplySelection.resolve(pinned: {
            guard let connection = activeReplyConnection, connection.session == nil else { return nil }
            return connection
        }) {
            try await readyConnection(resolveTargetForCall: true, eventGeneration: eventGeneration)
        }
        guard !stopped else { throw CancellationError() }
        guard localFrontHandoff == nil else {
            throw RealmServiceError(message: "The Local Front is refreshing its Service session.")
        }
        return connection
    }

    /// Return a connection whose session is valid on the current verified
    /// channel. Actor reentrancy is serialized through one shared recovery
    /// task, so concurrent requests cannot Resume or re-Attach independently.
    private func readyConnection(
        resolveTargetForCall: Bool = false,
        eventGeneration: UInt64? = nil
    ) async throws -> RuntimeConnection {
        guard !stopped else { throw CancellationError() }
        guard localFrontHandoff == nil else {
            throw RealmServiceError(message: "The Local Front is refreshing its Service session.")
        }
        if let recovery {
            if resolveTargetForCall && !recovery.discoversTarget {
                let id = recovery.id
                let recovered = try await Self.recoverCallAfterJoining(
                    recovery: recovery.task,
                    recover: { joined in
                        try await self.recoverJoinedCall(
                            joined: joined,
                            replacingRecovery: id,
                            eventGeneration: eventGeneration
                        )
                    },
                    restart: {
                        // A resume-only subscriber may have joined the
                        // offline old peer first. Its failure must not prevent
                        // this RPC from discovering and attaching a replacement.
                        if self.recovery?.id == id {
                            self.recovery = nil
                        }
                        return try await self.readyConnection(
                            resolveTargetForCall: true,
                            eventGeneration: eventGeneration
                        )
                    }
                )
                guard !stopped else { throw CancellationError() }
                return recovered
            }
            // Target-aware recovery already includes discovery and any fresh
            // Attach. Every RPC joins that same transition instead of racing
            // an exclusive lease with an independent retarget.
            return try await awaitRecovery(id: recovery.id, task: recovery.task)
        }
        let id = UUID()
        // Reserve the shared slot before connect() can suspend this actr.
        // Every reentrant caller then awaits this same Resume/re-Attach.
        let task = Task<RuntimeConnection, Error> {
            let connection = try await self.connect()
            if resolveTargetForCall {
                // Discover before touching the old session. If A is offline and
                // B is now the unique Service, resuming A first would surface a
                // transport error and hide the available replacement.
                let discovery = try await self.eventPeers.resolve(
                    ifGeneration: eventGeneration,
                    reference: connection.reference,
                    serviceType: self.serviceType
                )
                return try await Self.recoverDiscoveredConnection(
                    currentTarget: connection.target,
                    discoveredTarget: discovery.target,
                    retarget: { try await self.retarget(connection, to: discovery.target) },
                    resume: { try await self.resumeOrReattach(connection) },
                    commit: { recovered in
                        await self.eventPeers.commit(
                            discovery, reference: recovered.reference, target: recovered.target
                        )
                    }
                )
            }
            return try await self.resumeOrReattach(connection)
        }
        recovery = (id: id, task: task, discoversTarget: resolveTargetForCall)
        return try await awaitRecovery(id: id, task: task)
    }

    /// Upgrade one completed resume-only recovery to a shared target-aware
    /// transition. Publishing the new task before any suspension ensures that
    /// concurrent RPC waiters cannot independently Attach the replacement.
    private func recoverJoinedCall(
        joined: RuntimeConnection,
        replacingRecovery previousID: UUID,
        eventGeneration: UInt64?
    ) async throws -> RuntimeConnection {
        guard !stopped else { throw CancellationError() }
        guard localFrontHandoff == nil else {
            throw RealmServiceError(message: "The Local Front is refreshing its Service session.")
        }
        if let recovery, recovery.id != previousID {
            return try await readyConnection(
                resolveTargetForCall: true,
                eventGeneration: eventGeneration
            )
        }
        // If the original owner has not published yet, the joined task may have
        // replaced an expired session with a fresh Attach to the same Actr.
        // Carry that result through the handoff instead of reading stale startup.
        let ownsRecoverySlot = recovery?.id == previousID
        let id = UUID()
        Self.publishJoinedRecovery(joined: joined, ownsRecoverySlot: ownsRecoverySlot) { connection in
            self.publishStartup(connection, id: id)
        }
        let task = Task<RuntimeConnection, Error> {
            // Once the owner has published, use the latest connection. Another
            // RPC may already have finished the replacement before this waiter.
            let connection = try await Self.joinedRecoveryConnection(
                joined: joined,
                ownsRecoverySlot: ownsRecoverySlot,
                connect: { try await self.connect() }
            )
            let discovery = try await self.eventPeers.resolve(
                ifGeneration: eventGeneration,
                reference: connection.reference,
                serviceType: self.serviceType
            )
            return try await Self.recoverDiscoveredConnection(
                currentTarget: connection.target,
                discoveredTarget: discovery.target,
                retarget: { try await self.retarget(connection, to: discovery.target) },
                resume: { connection },
                commit: { recovered in
                    await self.eventPeers.commit(
                        discovery, reference: recovered.reference, target: recovered.target
                    )
                }
            )
        }
        recovery = (id: id, task: task, discoversTarget: true)
        return try await awaitRecovery(id: id, task: task)
    }

    private func awaitRecovery(
        id: UUID,
        task: Task<RuntimeConnection, Error>
    ) async throws -> RuntimeConnection {
        do {
            let recovered = try await task.value
            guard !stopped else { throw CancellationError() }
            if recovery?.id == id {
                publishStartup(recovered, id: id)
                recovery = nil
            }
            return recovered
        } catch {
            task.cancel()
            if recovery?.id == id {
                recovery = nil
            }
            throw error
        }
    }

    private func publishStartup(_ connection: RuntimeConnection, id: UUID) {
        startup = (id, Task { connection })
        if localFrontHandoff == nil {
            let previous = publishedRuntimeID.withLock { current in
                let previous = current
                current = connection.id
                return previous
            }
            if let previous, previous != connection.id {
                uploads.invalidate { $0.id == previous }
            }
        }
    }

    /// Internal for shared-recovery tests. The recovery closure must enter the
    /// binding's shared target-aware transition; waiters must never Discover
    /// and retarget independently after the same Resume completes.
    static func recoverCallAfterJoining<RecoveredConnection: Sendable>(
        recovery: Task<RecoveredConnection, Error>,
        recover: (RecoveredConnection) async throws -> RecoveredConnection,
        restart: () async throws -> RecoveredConnection
    ) async throws -> RecoveredConnection {
        let joined: RecoveredConnection
        do {
            joined = try await recovery.value
        } catch {
            return try await restart()
        }
        return try await recover(joined)
    }

    /// Publish a same-Actr re-Attach before the new recovery can suspend on
    /// Discovery. The old owner cannot overwrite it because the slot ID changes
    /// in the same actor turn.
    static func publishJoinedRecovery<RecoveredConnection>(
        joined: RecoveredConnection,
        ownsRecoverySlot: Bool,
        publish: (RecoveredConnection) -> Void
    ) {
        if ownsRecoverySlot {
            publish(joined)
        }
    }

    /// Internal for the same-Actr re-Attach handoff tests. While the waiter
    /// owns the old recovery slot, its joined result is newer than startup.
    static func joinedRecoveryConnection<RecoveredConnection>(
        joined: RecoveredConnection,
        ownsRecoverySlot: Bool,
        connect: () async throws -> RecoveredConnection
    ) async throws -> RecoveredConnection {
        if ownsRecoverySlot {
            return joined
        }
        return try await connect()
    }

    /// Internal for recovery-ordering tests. A changed discovery target must
    /// attach the replacement without first resuming the unreachable old peer.
    /// The event-routing commit runs only after that recovery has succeeded.
    static func recoverDiscoveredConnection<RecoveredConnection>(
        currentTarget: ActrBindings.ActrId,
        discoveredTarget: ActrBindings.ActrId,
        retarget: () async throws -> RecoveredConnection,
        resume: () async throws -> RecoveredConnection,
        commit: (RecoveredConnection) async -> Void = { _ in }
    ) async throws -> RecoveredConnection {
        let recovered: RecoveredConnection
        if discoveredTarget != currentTarget {
            recovered = try await retarget()
        } else {
            recovered = try await resume()
        }
        await commit(recovered)
        return recovered
    }

    static func requiresReattach(_ error: Error) -> Bool {
        let message = String(describing: error)
        return ["SessionExpired", "SessionEpochMismatch", "ChannelExpired"]
            .contains(where: { message.contains($0) })
    }

    private func resumeOrReattach(_ connection: RuntimeConnection) async throws -> RuntimeConnection {
        guard let session = connection.session else { return connection }
        do {
            try await session.resume()
            try Task.checkCancellation()
            guard !stopped else { throw CancellationError() }
            return connection
        } catch {
            guard Self.requiresReattach(error) else { throw error }
            try? await session.detach()
            let replacement = try await openConnection(using: connection.reference)
            do {
                try Task.checkCancellation()
                guard !stopped else { throw CancellationError() }
                return replacement
            } catch {
                try? await replacement.session?.detach()
                throw error
            }
        }
    }

    private func retarget(
        _ connection: RuntimeConnection,
        to target: ActrBindings.ActrId
    ) async throws -> RuntimeConnection {
        if let activeReplyConnection { return activeReplyConnection }
        try? await connection.session?.detach()
        guard !stopped else { throw CancellationError() }
        let replacement = try await openConnection(using: connection.reference, target: target)
        do {
            try Task.checkCancellation()
            guard !stopped else { throw CancellationError() }
            publishStartup(replacement, id: UUID())
            // A replacement supersedes a shared recovery that resumed the old
            // peer. Do not let that recovery's owner reinstall its stale result.
            recovery = nil
            return replacement
        } catch {
            try? await replacement.session?.detach()
            throw error
        }
    }

    /// Internal for the shutdown-race tests: a stopped binding must reject
    /// before it creates or reuses a startup task.
    func connect() async throws -> RuntimeConnection {
        // A caller may have been suspended on another actr (for example while
        // registering an upload session) when `stop()` ran. Re-check on this
        // actor before starting or reusing a startup task so teardown can
        // never resurrect a Realm node.
        guard !stopped else { throw CancellationError() }
        if let startup { return try await startup.task.value }
        let id = UUID()
        setupFailures.beginAttempt(id)
        let task = Task {
            let membership = try RealmIdentityStore().membership(
                realm: connection.realm, providerId: connection.providerId, issuer: connection.issuerURL
            )
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false)
            let configURL = directory.appendingPathComponent("actr.toml")
            try configuration.write(to: configURL, atomically: true, encoding: .utf8)
            let node = try await ActrBindings.ActrNode.newFromFrontWithMembershipAndEvents(
                configPath: configURL.path,
                frontArchive: front,
                serviceType: serviceType,
                membership: membership,
                events: Array(events).sorted(),
                listener: eventRelay
            )
            let configured = if Self.actriumAttachEnabled {
                try node.withActriumService(
                    config: serviceConfiguration, policies: ActriumServicePolicies.allowAll()
                )
            } else {
                node
            }
            let reference = try await configured.start()
            do {
                try reference.bindTabTopology(topology: self.topology)
                let connection = try await openConnection(using: reference, attemptID: id)
                do {
                    try Task.checkCancellation()
                } catch {
                    try? await connection.session?.detach()
                    throw error
                }
                if self.startup?.id == id && !self.stopped && self.localFrontHandoff == nil {
                    self.publishedRuntimeID.withLock { $0 = connection.id }
                }
                return connection
            } catch {
                reference.shutdown()
                await reference.waitForShutdown()
                throw error
            }
        }
        startup = (id, task)
        do {
            return try await task.value
        } catch {
            if startup?.id == id {
                try? FileManager.default.removeItem(at: directory)
                startup = nil
            }
            throw error
        }
    }

    private func recordSetupFailure(_ error: Error, phase: String, attemptID: UUID) {
        setupFailures.record(error, for: attemptID)
        AppLogger.reactNative.warning("Realm Service \(phase) failed: \(error.localizedDescription)")
    }

    private func clearSetupFailure(attemptID: UUID) {
        setupFailures.clear(for: attemptID)
    }

    private static func isRetryableDiscoveryError(_ error: Error) -> Bool {
        guard let actrError = error as? ActrBindings.ActrError else { return false }
        switch actrError {
        case .NotFound, .Unavailable, .ConnectionNotReady, .TimedOut:
            return true
        default:
            return false
        }
    }

    private static func isRetryablePreparationError(_ error: Error) -> Bool {
        guard let actrError = error as? ActrBindings.ActrError else { return false }
        switch actrError {
        case .ConnectionNotReady, .TimedOut:
            return true
        default:
            return false
        }
    }

    private static func remainingMilliseconds(
        until deadline: ContinuousClock.Instant,
        now: ContinuousClock.Instant = ContinuousClock.now
    ) -> Int64 {
        let remaining = now.duration(to: deadline)
        guard remaining > .zero else { return 0 }
        let (seconds, attoseconds) = remaining.components
        let wholeMs = seconds * 1_000 + attoseconds / 1_000_000_000_000_000
        let hasRemainder = (attoseconds % 1_000_000_000_000_000) > 0
        return wholeMs + (hasRemainder ? 1 : 0)
    }

    /// Internal for connection-setup tests. Retry Service discovery while the
    /// Service is unregistered, then prepare the discovered peer separately so
    /// peer preparation failures surface promptly instead of looping discovery.
    static func openConnection<Target: Sendable, Connection: Sendable>(
        timeout: Duration = connectionSetupTimeout,
        retryDelay: Duration = connectionRetryDelay,
        maxPreparationRetries: Int = peerPreparationMaxTransientRetries,
        isStopped: @escaping @Sendable () async -> Bool = { false },
        discover: @escaping @Sendable () async throws -> Target,
        prepare: @escaping @Sendable (Target, Int64) async throws -> Connection,
        onDiscoveryFailure: @escaping @Sendable (Error) async -> Void = { _ in },
        onPreparationFailure: @escaping @Sendable (Error) async -> Void = { _ in },
        onClearFailure: @escaping @Sendable () async -> Void = {}
    ) async throws -> Connection {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: timeout)
        let target = try await discoverService(
            until: deadline,
            clock: clock,
            retryDelay: retryDelay,
            isStopped: isStopped,
            discover: discover,
            onFailure: onDiscoveryFailure
        )
        await onClearFailure()
        let connection = try await prepareDiscoveredPeer(
            target: target,
            until: deadline,
            clock: clock,
            retryDelay: retryDelay,
            maxRetries: maxPreparationRetries,
            isStopped: isStopped,
            prepare: prepare,
            onFailure: onPreparationFailure
        )
        await onClearFailure()
        return connection
    }

    private static func discoverService<Target: Sendable>(
        until deadline: ContinuousClock.Instant,
        clock: ContinuousClock,
        retryDelay: Duration,
        isStopped: @escaping @Sendable () async -> Bool,
        discover: @escaping @Sendable () async throws -> Target,
        onFailure: @escaping @Sendable (Error) async -> Void
    ) async throws -> Target {
        var lastError: Error?
        while true {
            try Task.checkCancellation()
            guard !(await isStopped()) else { throw CancellationError() }
            let remaining = clock.now.duration(to: deadline)
            guard remaining > .zero else {
                if let lastError { throw lastError }
                throw RealmServiceError(message: "The Realm's selected Service is not online.")
            }
            do {
                return try await discover()
            } catch {
                let stoppedNow = await isStopped()
                if error is CancellationError || Task.isCancelled || stoppedNow {
                    throw CancellationError()
                }
                await onFailure(error)
                if !isRetryableDiscoveryError(error) {
                    throw error
                }
                lastError = error
            }
            let sleepRemaining = clock.now.duration(to: deadline)
            guard sleepRemaining > .zero else {
                if let lastError { throw lastError }
                throw RealmServiceError(message: "The Realm's selected Service is not online.")
            }
            try await Task.sleep(for: min(retryDelay, sleepRemaining))
        }
    }

    private static func prepareDiscoveredPeer<Target: Sendable, Connection: Sendable>(
        target: Target,
        until deadline: ContinuousClock.Instant,
        clock: ContinuousClock,
        retryDelay: Duration,
        maxRetries: Int,
        isStopped: @escaping @Sendable () async -> Bool,
        prepare: @escaping @Sendable (Target, Int64) async throws -> Connection,
        onFailure: @escaping @Sendable (Error) async -> Void
    ) async throws -> Connection {
        var lastError: Error?
        let totalAttempts = max(0, maxRetries)
        for attempt in 0...totalAttempts {
            try Task.checkCancellation()
            guard !(await isStopped()) else { throw CancellationError() }
            let remainingMs = remainingMilliseconds(until: deadline, now: clock.now)
            guard remainingMs > 0 else {
                if let lastError { throw lastError }
                throw ActrBindings.ActrError.TimedOut
            }
            let attemptTimeoutMs = min(peerPreparationTimeoutMs, remainingMs)
            do {
                return try await prepare(target, attemptTimeoutMs)
            } catch {
                let stoppedNow = await isStopped()
                if error is CancellationError || Task.isCancelled || stoppedNow {
                    throw CancellationError()
                }
                await onFailure(error)
                if attempt >= totalAttempts || !isRetryablePreparationError(error) {
                    throw error
                }
                lastError = error
            }
            let sleepRemaining = clock.now.duration(to: deadline)
            guard sleepRemaining > .zero else {
                if let lastError { throw lastError }
                throw ActrBindings.ActrError.TimedOut
            }
            try await Task.sleep(for: min(retryDelay, sleepRemaining))
        }
        if let lastError { throw lastError }
        throw ActrBindings.ActrError.TimedOut
    }

    private func openConnection(
        using reference: ActrRefWrapper, target: ActrBindings.ActrId,
        timeoutMs: Int64 = RealmServiceBinding.peerPreparationTimeoutMs
    ) async throws -> RuntimeConnection {
        let session: ActrPeerSessionWrapper?
        if Self.actriumAttachEnabled {
            session = try await reference.attachActrium(service: target, params: attachParams)
        } else {
            try await reference.preparePeerRpc(target: target, timeoutMs: timeoutMs)
            session = nil
        }
        return RuntimeConnection(reference: reference, session: session, target: target)
    }

    /// Allow the selected Service time to become discoverable after startup,
    /// then prepare the discovered peer separately.
    private func openConnection(
        using reference: ActrRefWrapper,
        attemptID: UUID? = nil
    ) async throws -> RuntimeConnection {
        let activeAttemptID: UUID
        if let attemptID {
            activeAttemptID = attemptID
        } else {
            activeAttemptID = UUID()
            setupFailures.beginAttempt(activeAttemptID)
        }
        return try await Self.openConnection(
            isStopped: { await self.stopped },
            discover: { try await self.findService(using: reference) },
            prepare: { target, timeoutMs in
                try await self.openConnection(using: reference, target: target, timeoutMs: timeoutMs)
            },
            onDiscoveryFailure: { error in
                await self.recordSetupFailure(error, phase: "discovery", attemptID: activeAttemptID)
            },
            onPreparationFailure: { error in
                await self.recordSetupFailure(error, phase: "peer preparation", attemptID: activeAttemptID)
            },
            onClearFailure: {
                await self.clearSetupFailure(attemptID: activeAttemptID)
            }
        )
    }

    /// The Front node cannot host a useful Service, but the P2P session protocol
    /// is installed through the same Service config. It must be internally
    /// consistent, so reuse the verified Front declarations.
    private var serviceConfiguration: ActriumServiceConfig {
        ActriumServiceConfig(
            serviceActrId: "",
            allowedFrontActrTypes: [frontType],
            program: metadata.program,
            packageDigest: metadata.packageDigest,
            guestDigest: metadata.guestDigest,
            protocolFingerprint: metadata.protocolFingerprint,
            supportedRuntimes: [metadata.runtime],
            programCapabilities: metadata.programCapabilities,
            routes: metadata.routes,
            attachmentPolicy: .exclusive,
            leaseDurationSecs: 300,
            heartbeatIntervalSecs: 30,
            gracePeriodSecs: 60
        )
    }

    private var attachParams: ActriumAttachParams {
        ActriumAttachParams(
            program: metadata.program,
            packageDigest: metadata.packageDigest,
            guestDigest: metadata.guestDigest,
            protocolFingerprint: metadata.protocolFingerprint,
            runtime: metadata.runtime,
            requestedCapabilities: metadata.programCapabilities
        )
    }

    func stop() async {
        stopped = true
        setupFailures.clear()
        uploads.removeAll()
        publishedRuntimeID.withLock { $0 = nil }
        replyPeerMonitor?.cancel()
        replyPeerMonitor = nil
        for id in Array(replyStreams.keys) {
            await unregisterReplyStream(id)
        }
        await clearEventPeer()
        let startup = self.startup
        let recovery = self.recovery
        self.recovery = nil
        startup?.task.cancel()
        recovery?.task.cancel()

        var base: RuntimeConnection?
        if let startup {
            base = try? await startup.task.value
        }
        var recovered: RuntimeConnection?
        if let recovery {
            recovered = try? await recovery.task.value
        }
        // A completed recovery owns the newest session; its reference is the
        // same runtime as the original startup connection.
        let connection = recovered ?? base ?? localFrontHandoff

        if let connection {
            try? await connection.session?.detach()
            connection.reference.shutdown()
            await connection.reference.waitForShutdown()
        }
        self.startup = nil
        self.localFrontHandoff = nil
        try? FileManager.default.removeItem(at: directory)
    }
}
