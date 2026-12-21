import ActriumIPC
import AppKit
import Combine
import Darwin
import Foundation

enum RendererProcessPoolError: LocalizedError {
    case tabUnloaded
    case poolExhausted(runningApps: [String])
    case helperNotFound(String)
    case rendererExited(String)
    case rendererReadyTimeout
    case invalidConfiguration

    var errorDescription: String? {
        switch self {
        case .tabUnloaded:
            return "The background tab has been unloaded."
        case .poolExhausted(let apps):
            return "Renderer process pool is full. Running: \(apps.joined(separator: ", "))"
        case .helperNotFound(let path):
            return "ActriumRenderer helper was not found at \(path)"
        case .rendererExited(let reason):
            return "Renderer process exited: \(reason)"
        case .rendererReadyTimeout:
            return "Renderer process did not become ready in time"
        case .invalidConfiguration:
            return "Renderer configuration cannot be encoded"
        }
    }
}

extension Notification.Name {
    static let rendererSurfaceUpdated = Notification.Name("rendererSurfaceUpdated")
    static let rendererProcessUnloaded = Notification.Name("rendererProcessUnloaded")
    static let rendererProcessCrashed = Notification.Name("rendererProcessCrashed")
    static let rendererViewportApplied = Notification.Name("rendererViewportApplied")
    static let rendererAccessibilityUpdated = Notification.Name("rendererAccessibilityUpdated")
    static let rendererCaretUpdated = Notification.Name("rendererCaretUpdated")
    static let rendererDocumentSelection = Notification.Name("rendererDocumentSelection")
    static let rendererCursor = Notification.Name("rendererCursor")
    static let rendererTextInputFocusChanged = Notification.Name("rendererTextInputFocusChanged")
}

enum RendererProcessState: String, Sendable, Equatable {
    case starting
    case ready
    case terminating
}

struct RendererProcessSnapshot: Identifiable, Sendable, Equatable {
    let id: String
    let pid: pid_t
    let fingerprint: String?
    let tabIDs: Set<UUID>
    let state: RendererProcessState
}

struct RendererProcessPoolSnapshot: Sendable, Equatable {
    let processes: [RendererProcessSnapshot]

    init(processes: [RendererProcessSnapshot] = []) {
        self.processes = processes.sorted { $0.id < $1.id }
    }

    func process(for tabID: UUID) -> RendererProcessSnapshot? {
        processes.first { $0.tabIDs.contains(tabID) }
    }

    func state(for tabID: UUID) -> RendererProcessState? {
        process(for: tabID)?.state
    }
}

/// Browser-style broker for a dynamically sized pool of homogeneous Renderer
/// processes. A worker is selected by application fingerprint, and one worker can
/// host multiple Tab roots while keeping different fingerprints process-isolated.
@MainActor
final class RendererProcessPool: ObservableObject {
    static let shared = RendererProcessPool(localStorage: RendererLocalStorage(access: .shared))
    private let guestMenu = RendererGuestMenu()

    nonisolated static let systemFingerprintPrefix = "system."

    nonisolated static func canonicalFingerprint(_ fingerprint: String) -> String {
        fingerprint.hasPrefix(systemFingerprintPrefix)
            ? systemFingerprintPrefix + "*"
            : fingerprint
    }

    nonisolated static func canShareRenderer(
        currentFingerprint: String?,
        requestedFingerprint: String
    ) -> Bool {
        guard let currentFingerprint else { return false }
        return currentFingerprint == canonicalFingerprint(requestedFingerprint)
    }

    /// A captured renderer operation is valid only while the tab remains on
    /// the same epoch. A tab that has never released a renderer has no stored
    /// epoch, which is the same as epoch 0; both reads must apply that default
    /// or the first event subscription is dropped.
    nonisolated static func rendererEpochIsCurrent(
        capturedEpoch: Int,
        currentEpoch: Int?
    ) -> Bool {
        (currentEpoch ?? 0) == capturedEpoch
    }

    /// Gate for tab-scoped renderer messages (e.g. TitleChanged): the queued
    /// message applies only while the sending worker still owns the tab and
    /// the renderer generation is unchanged. A late message from a released
    /// renderer generation must not overwrite newer content's state.
    nonisolated static func acceptsTabRendererMessage(
        senderOwnsTab: Bool,
        capturedEpoch: Int,
        currentEpoch: Int?
    ) -> Bool {
        senderOwnsTab
            && rendererEpochIsCurrent(capturedEpoch: capturedEpoch, currentEpoch: currentEpoch)
    }

    enum ReloadState: Equatable {
        case preparing(UUID)
        case finished
    }

    final class Worker {
        let id: String
        let connection: IPCConnection
        let process: Process
        var fingerprint: String?
        var tabs: Set<UUID> = []
        let hostRequests = RendererHostRequests()
        var nativeActivities: [UUID: Set<UUID>] = [:]
        var reloadStates: [UUID: ReloadState] = [:]
        var surfaces: [UUID: UInt32] = [:]
        var isReady = false
        var isTerminating = false
        var lastUsedAt = Date()

        init(
            id: String,
            fingerprint: String?,
            connection: IPCConnection,
            process: Process
        ) {
            self.id = id
            self.fingerprint = fingerprint
            self.connection = connection
            self.process = process
        }
    }

    @Published var runningProcessCount = 0
    @Published private(set) var snapshot = RendererProcessPoolSnapshot()

    var workers: [String: Worker] = [:]
    var tabWorkerMap: [UUID: String] = [:]
    private let localStorage: RendererLocalStorage
    private let fileImport = RendererFileImport()
    private let fileExport = RendererFileExport()
    private lazy var attachmentStorage: (container: URL, lock: FileHandle)? = {
        guard let container = FileManager.default.containerURL(
            forSecurityApplicationGroupIdentifier: ActriumRuntimePaths.appGroupID
        ) else { return nil }
        do {
            return (container, try RendererAttachmentDirectory.acquireHostLock(in: container))
        } catch {
            NSLog("Could not prepare the Host attachment cache: %@", error.localizedDescription)
            return nil
        }
    }()
    func nativePreview(for tabId: UUID) -> GuestNativePreview? { fileImport.nativePreviews[tabId] }
    var documentWindow: ((UUID, Int) -> NSWindow?)?
    var filePreviewWindow: ((UUID, Int) throws -> NSWindow)? {
        didSet { fileImport.previewWindow = filePreviewWindow }
    }
    var fileImportWindow: ((UUID, Int) -> NSWindow?)?
    var fileExportWindow: ((UUID, Int) -> NSWindow?)?
    var fingerprintWorkerMap: [String: String] = [:]
    var systemWorkerId: String?
    private var viewportRequestId: UInt32 = 1
    let residencyPolicy: RendererResidencyPolicy
    var pressure: RendererResidencyPolicy.Pressure = .warning
    var unloadedTabs: Set<UUID> = []
    var isTabFocused: (UUID) -> Bool = { _ in false }
    var reloadableBackgroundTabLastUse: ((UUID) -> Date?)?
    var memoryPressureSource: DispatchSourceMemoryPressure?
    var consecutivePrewarmFailures = 0
    var prewarmRetryWorkItem: DispatchWorkItem?
    /// Per-tab renderer ownership epoch. Bumped whenever the tab's renderer is
    /// released or replaced, so queued Service event subscriptions can never
    /// belong to a replacement renderer.
    private var rendererEpoch: [UUID: Int] = [:]
    private var uploadScopes: [UUID: RealmServiceUploadScope] = [:]

    init(
        localStorage: RendererLocalStorage,
        residencyPolicy: RendererResidencyPolicy = .init(physicalMemory: ProcessInfo.processInfo.physicalMemory)
    ) {
        self.residencyPolicy = residencyPolicy
        self.localStorage = localStorage
        RealmServiceBindings.shared.eventHandler = { tabId, event in
            RendererProcessPool.shared.forwardServiceEvent(event, tabId: tabId)
        }
        RealmServiceBindings.shared.topologyHandler = { tabId, bindingId in
            try? RendererProcessPool.shared.worker(for: tabId)?.connection.sendHostEvent(
                name: RealmDiscoveryRequest.topologyEvent, userInfoJSON: bindingId.uuidString, tabId: tabId.uuidString
            )
        }
        RealmServiceBindings.shared.replyStreamHandler = { tabId, event in
            await RendererProcessPool.shared.forwardReplyChunk(event, tabId: tabId)
        }
        setupMemoryPressureHandling()
    }

    private func forwardServiceEvent(_ event: RealmServiceEvent, tabId: UUID) {
        guard let worker = worker(for: tabId),
              let data = try? JSONEncoder().encode(event) else { return }
        try? worker.connection.sendHostEvent(
            name: RealmServiceEventSubscription.eventEvent,
            userInfoJSON: String(decoding: data, as: UTF8.self),
            tabId: tabId.uuidString
        )
    }

    private func forwardReplyChunk(_ event: RealmServiceEvent, tabId: UUID) async {
        let bindings = RealmServiceBindings.shared
        guard let worker = worker(for: tabId) else {
            _ = bindings.failReplyStream(event.subscriptionId, tabId: tabId)
            return
        }
        let epoch = rendererEpoch[tabId] ?? 0
        do {
            try await sendReplyChunk(event, connection: worker.connection, tabId: tabId)
        } catch {
            guard self.worker(for: tabId) === worker,
                  Self.rendererEpochIsCurrent(capturedEpoch: epoch, currentEpoch: rendererEpoch[tabId]) else { return }
            if event.failure != nil {
                replyNotificationFailed(for: tabId, error: error)
                return
            }
            let failure = RealmServiceFailure(
                code: "realm_service_stream_delivery_failed",
                message: "Could not deliver the Service reply: \(error.localizedDescription)"
            )
            guard let terminal = bindings.retireReplyForFailure(
                failure, subscriptionId: event.subscriptionId, expectedTab: tabId, replacingSequence: event.sequence
            ) else { return }
            do {
                try await sendReplyChunk(terminal, connection: worker.connection, tabId: tabId)
            } catch {
                guard self.worker(for: tabId) === worker,
                      Self.rendererEpochIsCurrent(capturedEpoch: epoch, currentEpoch: rendererEpoch[tabId]) else { return }
                replyNotificationFailed(for: tabId, error: error)
            }
        }
    }

    private func replyNotificationFailed(for tabId: UUID, error: Error) {
        AppLogger.reactNative.error("Could not report Service reply failure: \(error.localizedDescription)")
        releaseRenderer(for: tabId)
        NotificationCenter.default.post(name: .rendererProcessCrashed, object: nil, userInfo: [
            "tabId": tabId, "reason": "Service reply delivery failed"
        ])
    }

    private func sendReplyChunk(_ event: RealmServiceEvent, connection: IPCConnection, tabId: UUID) async throws {
        guard let sequence = event.sequence, event.payload.count <= RealmServiceReplyChunk.maxPayloadBytes else {
            throw ActriumIPC.IPCError.frameTooLarge
        }
        let retainedBytes = event.payload.count + event.event.utf8.count + (event.failure?.message.utf8.count ?? 0)
        try await connection.sendHostStreamEvent(
            name: RealmServiceReplyChunk.eventName, tabId: tabId.uuidString,
            retainedBytes: retainedBytes, terminal: event.failure != nil
        ) {
            let chunk = RealmServiceReplyChunk(
                subscriptionId: event.subscriptionId, streamId: event.event,
                sequence: sequence, payload: event.payload, failure: event.failure
            )
            let encoder = JSONEncoder()
            encoder.outputFormatting = .withoutEscapingSlashes
            return try String(decoding: encoder.encode(chunk), as: UTF8.self)
        }
    }

    // MARK: - Tab protocol

    func prepareLocalStorage(
        tabId: UUID, reloadKey: Int, origin: String?, publisherIdentity: String?,
        manifest: String?, permissions: [String]
    ) async throws -> PreparedLocalStorage? {
        var config: [String: Any] = ["permissions": permissions]
        config["localStorageOrigin"] = origin
        config["localStoragePublisherIdentity"] = publisherIdentity
        config["capabilityManifestJSON"] = manifest
        return try await localStorage.prepareForActivation(
            config: config, window: documentWindow?(tabId, reloadKey)
        )
    }

    @discardableResult
    func prepareTab(
        tabId: UUID,
        config: [String: Any]
    ) async throws -> UInt32 {
        guard let worker = worker(for: tabId) else {
            throw RendererProcessPoolError.rendererExited("Tab has no allocated renderer")
        }
        let preparation = ReloadState.preparing(UUID())
        worker.reloadStates[tabId] = preparation
        defer {
            // A failed or cancelled load also stops owning capacity once its tab is idle.
            if worker.reloadStates[tabId] == preparation { worker.reloadStates[tabId] = .finished }
        }
        try await waitUntilReady(worker)
        try Task.checkCancellation()
        guard self.worker(for: tabId) === worker, worker.reloadStates[tabId] == preparation else {
            throw RendererProcessPoolError.rendererExited("Tab changed renderer")
        }
        let window = documentWindow?(tabId, config["reloadKey"] as? Int ?? 0)
        let resolvedConfig = try await localStorage.resolveOrigin(config: config, window: window)
        try Task.checkCancellation()
        guard self.worker(for: tabId) === worker, worker.reloadStates[tabId] == preparation else {
            throw RendererProcessPoolError.rendererExited("Tab changed renderer")
        }
        let reloadKey = resolvedConfig["reloadKey"] as? Int ?? 0
        if uploadScopes[tabId]?.reloadKey != reloadKey {
            worker.nativeActivities.removeValue(forKey: tabId)
            uploadScopes.updateValue(.init(reloadKey: reloadKey), forKey: tabId)?.invalidate()
        }
        guestMenu.update(tabId: tabId, reloadKey: reloadKey)
        fileImport.update(tabId: tabId, reloadKey: reloadKey)
        fileExport.update(tabId: tabId, reloadKey: reloadKey)

        let config = localStorage.prepare(tabId: tabId, config: resolvedConfig)
        try await loadTabContent(config, tabId: tabId, worker: worker)

        let surface: UInt32
        if let current = worker.surfaces[tabId], current != 0 {
            surface = current
        } else {
            surface = try await worker.connection.getSurfaceID(tabId: tabId.uuidString)
        }
        try Task.checkCancellation()
        guard self.worker(for: tabId) === worker, worker.reloadStates[tabId] == preparation else {
            throw RendererProcessPoolError.rendererExited("Tab changed during configuration")
        }
        worker.surfaces[tabId] = surface
        return surface
    }

    private func loadTabContent(_ config: [String: Any], tabId: UUID, worker: Worker) async throws {
        guard JSONSerialization.isValidJSONObject(config),
              let data = try? JSONSerialization.data(withJSONObject: config),
              let json = String(data: data, encoding: .utf8) else {
            throw RendererProcessPoolError.invalidConfiguration
        }

        let content = config["unifiedScript"] as? String ?? ""
        _ = try await worker.connection.loadContent(
            type: content.isEmpty ? "configuration" : "javascript",
            content: content,
            backgroundColor: config["backgroundColor"] as? String ?? "#1f1f1f",
            tabId: tabId.uuidString,
            title: config[RuntimeBridgeContract.title] as? String ?? "",
            leftPanelVisible: config["leftPanelVisible"] as? Bool ?? true,
            rightPanelVisible: config["rightPanelVisible"] as? Bool ?? false,
            reloadKey: config["reloadKey"] as? Int ?? 0,
            configJSON: json
        )
    }

    /// Returns false only when the send was refused by IPC backpressure
    /// (`sendQueueFull`) and the caller should retain the size and retry.
    /// Intentional drops (no ready worker, invalid size) and hard send
    /// failures (dead connection — crash recovery owns those) report true.
    ///
    /// Sends a viewport update without waiting for the renderer's ack. The
    /// frame uses the `.hostUpdate(.viewport)` write policy, whose backlog
    /// coalesces same-tab updates (the newest replaces any queued older frame)
    /// and never retires the connection when full — it throws `sendQueueFull`
    /// so the caller can retain the size and retry. The 33ms view-side throttle
    /// therefore sets the cadence, and the renderer's `ViewportApplied` stays
    /// purely informational. Gating sends on that ack instead would tie the
    /// send rate to the renderer's layout round-trip, so a busy renderer would
    /// stall the focused tab's resize until the drag stopped.
    ///
    /// `onWriteTimeout` fires on the main actor when an accepted frame later
    /// times out before its first byte: the connection survives that failure,
    /// so without the callback the caller would believe the size was sent.
    @discardableResult
    func updateViewport(
        tabId: UUID,
        size: CGSize,
        isOverviewMode: Bool,
        onWriteTimeout: (() -> Void)? = nil
    ) -> Bool {
        guard let worker = worker(for: tabId), worker.isReady,
              size.width > 0, size.height > 0 else {
            return true
        }

        let requestId = nextViewportRequestId()
        do {
            try worker.connection.updateViewport(
                tabId: tabId.uuidString,
                width: size.width,
                height: size.height,
                requestId: requestId,
                isOverviewMode: isOverviewMode
            ) { error in
                // Only a pre-write timeout leaves the connection usable and
                // the frame undelivered; other errors either delivered the
                // frame or retired the connection (crash recovery owns that).
                guard let error, case ActriumIPC.IPCError.writeTimedOut = error else { return }
                DispatchQueue.main.async { onWriteTimeout?() }
            }
            return true
        } catch ActriumIPC.IPCError.sendQueueFull {
            return false
        } catch {
            return true
        }
    }

    func sendInput(_ event: Actrium_Ipc_InputEvent, to tabId: UUID) {
        guard let worker = worker(for: tabId), worker.isReady else { return }
        var tabEvent = event
        tabEvent.tabID = tabId.uuidString
        try? worker.connection.sendInputEvent(tabEvent)
    }

    func setKeyboardFocus(_ focused: Bool, for tabId: UUID) {
        guard let worker = worker(for: tabId), worker.isReady else { return }
        do {
            try worker.connection.sendHostEvent(
                name: "com.actrium.rendererKeyboardFocus",
                userInfoJSON: String(focused),
                tabId: tabId.uuidString
            )
        } catch {
            AppLogger.reactNative.warning("Renderer keyboard focus update failed: \(error.localizedDescription)")
        }
    }

    func sendHostEvent(name: String, userInfoJSON: String, to tabId: UUID) {
        guard let worker = worker(for: tabId), worker.isReady else { return }
        try? worker.connection.sendHostEvent(
            name: name,
            userInfoJSON: userInfoJSON,
            tabId: tabId.uuidString
        )
    }

    func requestAccessibilityTree(for tabId: UUID) {
        guard let worker = worker(for: tabId), worker.isReady else { return }
        Task { @MainActor in
            guard let tree = try? await worker.connection.getAccessibilityTree(
                tabId: tabId.uuidString
            ) else {
                return
            }
            guard self.worker(for: tabId) === worker else { return }
            self.publish(tree: tree)
        }
    }

    func performAccessibilityAction(
        tabId: UUID,
        nodeId: UInt64,
        action: String
    ) -> Bool {
        guard let worker = worker(for: tabId), worker.isReady else { return false }
        Task { @MainActor in
            _ = try? await worker.connection.sendAccessibilityAction(
                tabId: tabId.uuidString,
                nodeId: nodeId,
                action: action
            )
        }
        return true
    }

    private func publish(tree: Actrium_Ipc_AccessibilityTree) {
        guard let tabId = UUID(uuidString: tree.tabID) else { return }
        NotificationCenter.default.post(
            name: .rendererAccessibilityUpdated,
            object: nil,
            userInfo: ["tabId": tabId, "tree": tree]
        )
    }

    func shutdown() {
        for tabId in tabWorkerMap.keys {
            guestMenu.cancel(tabId: tabId)
            fileImport.close(tabId: tabId)
            fileExport.cancel(tabId: tabId)
        }
        let activeWorkers = Array(workers.values)
        for worker in activeWorkers {
            terminate(worker, reason: "Actrium is terminating")
        }
    }

    // MARK: - Worker lifecycle

    var rendererExecutableURL: URL {
        Bundle.main.bundleURL
            .appendingPathComponent("Contents/Helpers/ActriumRenderer.app")
            .appendingPathComponent("Contents/MacOS/ActriumRenderer")
    }

    func launchWorker(fingerprint: String?) throws -> Worker {
        let executableURL = rendererExecutableURL
        guard FileManager.default.isExecutableFile(atPath: executableURL.path) else {
            throw RendererProcessPoolError.helperNotFound(executableURL.path)
        }

        let id = "renderer-\(UUID().uuidString)"
        var descriptors: [Int32] = [-1, -1]
        guard Darwin.socketpair(AF_UNIX, SOCK_STREAM, 0, &descriptors) == 0 else {
            throw ActriumIPC.IPCError.socketCreationFailed(errno)
        }
        for descriptor in descriptors {
            guard fcntl(descriptor, F_SETFD, FD_CLOEXEC) != -1 else {
                let errorNumber = errno
                Darwin.close(descriptors[0])
                Darwin.close(descriptors[1])
                throw ActriumIPC.IPCError.socketCreationFailed(errorNumber)
            }
        }

        let connection = IPCConnection(
            tabId: id,
            connectedSocket: descriptors[0]
        )
        let childInput = FileHandle(
            fileDescriptor: descriptors[1],
            closeOnDealloc: true
        )
        try connection.start()

        let process = Process()
        process.executableURL = executableURL
        let attachmentDirectory = attachmentStorage.flatMap {
            RendererAttachmentDirectory.url(rendererID: id, in: $0.container)
        }
        var arguments = [
            "--renderer-id", id,
            "--fingerprint", fingerprint ?? "prewarm",
            "--ipc-stdin",
            "--host-pid", String(ProcessInfo.processInfo.processIdentifier)
        ]
        if let attachmentDirectory {
            arguments += ["--attachment-cache-directory", attachmentDirectory.path]
        }
        process.arguments = arguments
        process.standardInput = childInput

        let worker = Worker(
            id: id,
            fingerprint: fingerprint,
            connection: connection,
            process: process
        )
        configureCallbacks(for: worker)

        process.terminationHandler = { [weak self, weak worker] process in
            if let attachmentDirectory {
                do { try RendererAttachmentDirectory.remove(attachmentDirectory) }
                catch { NSLog("Could not remove the exited renderer's attachment cache: %@", error.localizedDescription) }
            }
            DispatchQueue.main.async {
                guard let self, let worker else { return }
                self.handleTermination(
                    of: worker,
                    status: process.terminationStatus
                )
            }
        }

        do {
            try process.run()
            try? childInput.close()
        } catch {
            try? childInput.close()
            connection.stop()
            throw error
        }

        workers[id] = worker
        runningProcessCount = workers.count
        publishSnapshot()
        NSLog(
            "Renderer launched: id=%@ pid=%d fingerprint=%@",
            id,
            process.processIdentifier,
            fingerprint ?? "prewarm"
        )
        return worker
    }

    private func configureCallbacks(for worker: Worker) {
        worker.connection.onRendererReady = { [weak self, weak worker] rendererId, pid in
            guard let self, let worker, self.workers[rendererId] === worker, !worker.isTerminating else { return }
            worker.isReady = true
            self.consecutivePrewarmFailures = 0
            self.prewarmRetryWorkItem?.cancel()
            self.prewarmRetryWorkItem = nil
            NSLog("Renderer ready: id=%@ pid=%d", rendererId, pid)
            #if DEBUG
            MetroManager.shared.reBroadcastConfig()
            #endif
            self.publishSnapshot()
        }

        worker.connection.onTabSurfaceUpdated = { [weak self, weak worker] tabIdString, contextId in
            guard let worker, let tabId = UUID(uuidString: tabIdString), self?.worker(for: tabId) === worker else { return }
            worker.surfaces[tabId] = contextId
            NotificationCenter.default.post(
                name: .rendererSurfaceUpdated,
                object: nil,
                userInfo: ["tabId": tabId, "contextId": contextId]
            )
        }

        worker.connection.onAccessibilityTree = { [weak self, weak worker] tree in
            guard let self, let worker, let tabId = UUID(uuidString: tree.tabID), self.worker(for: tabId) === worker else { return }
            self.publish(tree: tree)
        }

        worker.connection.onTabTitleChanged = { [weak self, weak worker] tabIdString, title, reloadKey in
            guard let self, let worker, let tabId = UUID(uuidString: tabIdString),
                  self.worker(for: tabId) === worker else { return }
            // Re-check renderer ownership after queueing. The BrowserViewModel
            // separately compares reloadKey with the tab's current content
            // generation, which also changes during a same-worker reload.
            let capturedEpoch = self.rendererEpoch[tabId] ?? 0
            Task { [weak self, weak worker] in
                guard let self, let worker,
                      Self.acceptsTabRendererMessage(
                          senderOwnsTab: self.worker(for: tabId) === worker,
                          capturedEpoch: capturedEpoch,
                          currentEpoch: self.rendererEpoch[tabId]
                      ) else { return }
                NotificationCenter.default.post(
                    name: .tabTitleChanged,
                    object: nil,
                    userInfo: ["tabId": tabId, "title": title, "reloadKey": reloadKey]
                )
            }
        }

        worker.connection.onTabNavigationRequest = { [weak self, weak worker] tabIdString, url, newTab in
            guard let worker, let tabId = UUID(uuidString: tabIdString), self?.worker(for: tabId) === worker else { return }
            NotificationCenter.default.post(
                name: .tabNavigationRequest,
                object: nil,
                userInfo: ["tabId": tabId, "url": url, "newTab": newTab]
            )
        }

        worker.connection.onTabConsoleLog = { tabIdString, level, message, source in
            if let tabId = UUID(uuidString: tabIdString) {
                DevToolsManager.shared.logFromRenderer(
                    tabId: tabId,
                    level: level,
                    message: message,
                    source: source
                )
            } else {
                let logLevel: DevToolsLogEntry.LogLevel
                switch level.lowercased() {
                case "debug": logLevel = .debug
                case "warn", "warning": logLevel = .warn
                case "error": logLevel = .error
                default: logLevel = .info
                }
                DevToolsManager.shared.log(
                    message,
                    level: logLevel,
                    source: "[Renderer] \(source)"
                )
            }
        }

        worker.connection.onHostEvent = RealmServiceBindings.shared.handlingDiscoveryEvents(on: worker.connection) { [weak self, weak worker] tabId in
            guard let self, let worker else { return false }
            return worker.id == self.systemWorkerId && self.worker(for: tabId) === worker
        } otherwise: { [weak self, weak worker] name, userInfoJSON, tab in
            guard let sender = worker, self?.workers[sender.id] === sender, !sender.isTerminating else { return }
            if self?.handleNativeActivity(name, json: userInfoJSON, tab: tab, worker: sender) == true { return }
            if name == "com.actrium.rendererCursor" {
                guard let self, let worker, let id = UUID(uuidString: tab), self.worker(for: id) === worker,
                      let payload = try? JSONDecoder().decode([String: String].self, from: Data(userInfoJSON.utf8)),
                      let value = payload["cursor"] else { return }
                let cursor = RendererCursor(rawValue: value) ?? .arrow
                NotificationCenter.default.post(name: .rendererCursor, object: nil, userInfo: ["tabId": id, "cursor": cursor])
                return
            }
            if name == "com.actrium.documentSelection" {
                guard let self, let worker, let id = UUID(uuidString: tab), self.worker(for: id) === worker,
                      let flag = try? JSONDecoder().decode([String: Bool].self, from: Data(userInfoJSON.utf8)),
                      let active = flag["active"] else { return }
                NotificationCenter.default.post(
                    name: .rendererDocumentSelection,
                    object: nil, userInfo: ["tabId": id, "active": active]
                )
                return
            }
            if name == GuestLocalStorageCall.requestEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker else { return }
                let connection = worker.connection
                worker.hostRequests.enqueue(for: tabId) {
                    guard self.worker(for: tabId) === worker else { return }
                    do {
                        if let reply = try await self.localStorage.reply(to: userInfoJSON, tabId: tabId),
                           self.worker(for: tabId) === worker {
                            try connection.sendHostEvent(
                                name: GuestLocalStorageCall.responseEvent, userInfoJSON: reply, tabId: tab
                            )
                        }
                    } catch {
                        AppLogger.reactNative.warning("Renderer local storage request could not be handled.")
                    }
                }
                return
            }
            if name == GuestFileImportCall.requestEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker else { return }
                worker.hostRequests.enqueue(for: tabId) { await self.handleFileImport(userInfoJSON, tabId: tabId, worker: worker) }
                return
            }
            if name == GuestFileAccessCall.requestEvent || name == GuestFileAccessCall.Cancellation.event {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker, userInfoJSON.utf8.count <= 4096 else { return }
                let data = Data(userInfoJSON.utf8)
                if name == GuestFileAccessCall.Cancellation.event {
                    guard let call = try? JSONDecoder().decode(GuestFileAccessCall.Cancellation.self, from: data) else { return }
                    self.fileImport.cancelAccess(call, tabId: tabId)
                } else if let call = try? JSONDecoder().decode(GuestFileAccessCall.self, from: data) {
                    self.handleFileAccess(call, tabId: tabId, worker: worker)
                }
                return
            }
            if name == GuestFileExportCall.requestEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker else { return }
                worker.hostRequests.enqueue(for: tabId) { await self.handleFileExport(userInfoJSON, tabId: tabId, worker: worker) }
                return
            }
            if name == GuestMenuCall.requestEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker else { return }
                let finish = worker.hostRequests.begin(for: tabId)
                // Start tracking outside the main dispatch queue so renderer events can cancel the menu.
                RunLoop.main.perform {
                    MainActor.assumeIsolated {
                        defer { finish() }
                        self.handleGuestMenu(userInfoJSON, tabId: tabId, worker: worker)
                    }
                }
                return
            }
            if name == "com.actrium.textInputFocus" {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker,
                      let data = userInfoJSON.data(using: .utf8),
                      let payload = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                      let focused = payload["focused"] as? Bool else { return }
                NotificationCenter.default.post(
                    name: .rendererTextInputFocusChanged,
                    object: nil,
                    userInfo: ["tabId": tabId, "focused": focused]
                )
                return
            }
            if name == "com.actrium.rendererCaret" {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker else { return }
                var userInfo: [String: Any] = ["tabId": tabId]
                if userInfoJSON != "null" {
                    guard let rect = try? JSONDecoder().decode(CGRect.self, from: Data(userInfoJSON.utf8)) else { return }
                    userInfo["rect"] = rect
                }
                NotificationCenter.default.post(
                    name: .rendererCaretUpdated, object: nil, userInfo: userInfo
                )
                return
            }
            if name == RealmServiceCall.requestEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker,
                      let request = try? JSONDecoder().decode(RealmServiceCall.self, from: Data(userInfoJSON.utf8)) else {
                    return
                }
                var uploadScope: RealmServiceUploadScope?
                if let upload = request.upload {
                    guard let scope = self.uploadScopes[tabId], scope.reloadKey == upload.reloadKey else {
                        self.sendRealmServiceReply(Self.staleUploadReply(id: request.id), tabId: tab, to: worker.connection)
                        return
                    }
                    uploadScope = scope
                }
                let requestEpoch = self.rendererEpoch[tabId] ?? 0
                worker.hostRequests.enqueue(for: tabId) { [weak self, weak worker, uploadScope] in
                    guard let self, let worker, self.worker(for: tabId) === worker,
                          Self.rendererEpochIsCurrent(capturedEpoch: requestEpoch, currentEpoch: self.rendererEpoch[tabId])
                    else { return }
                    let response: RealmServiceReply
                    do {
                        let file: RendererUploadFile?
                        if let upload = request.upload, let fileId = upload.fileId {
                            guard upload.action == .send, request.payload.isEmpty else {
                                throw RealmServiceError(message: "Invalid Service upload file reference.")
                            }
                            file = try self.fileImport.uploadFile(fileId, tabId: tabId, reloadKey: upload.reloadKey)
                        } else {
                            file = nil
                        }
                        let payload = try await RealmServiceBindings.shared.call(
                            request, tabId: tabId, uploadScope: uploadScope, file: file
                        )
                        response = RealmServiceReply(
                            id: request.id, payload: payload,
                            uploadId: request.upload?.action == .open ? request.id : nil
                        )
                    } catch {
                        AppLogger.reactNative.warning("Realm Service call failed: \(error.localizedDescription)")
                        response = RealmServiceReply(id: request.id, failure: RealmServiceFailure(serviceError: error))
                    }
                    guard self.worker(for: tabId) === worker,
                          Self.rendererEpochIsCurrent(capturedEpoch: requestEpoch, currentEpoch: self.rendererEpoch[tabId])
                    else { return }
                    let result = uploadScope?.isCurrent == false ? Self.staleUploadReply(id: request.id) : response
                    self.sendRealmServiceReply(result, tabId: tab, to: worker.connection)
                }
                return
            }
            if name == RealmServiceEventSubscription.requestEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker,
                      let request = try? JSONDecoder().decode(
                          RealmServiceEventSubscription.self, from: Data(userInfoJSON.utf8)
                      ) else { return }
                let requestEpoch = self.rendererEpoch[tabId] ?? 0
                worker.hostRequests.enqueue(for: tabId) { [weak self, weak worker] in
                    // The IPC ownership check happened before this task was
                    // queued. Re-check both worker and epoch before creating
                    // state; the same worker can later host a new renderer
                    // generation for this tab.
                    guard let self, let worker, self.worker(for: tabId) === worker,
                          Self.rendererEpochIsCurrent(
                              capturedEpoch: requestEpoch,
                              currentEpoch: self.rendererEpoch[tabId]
                          ) else { return }
                    let reply: RealmServiceEventReply
                    do {
                        try await RealmServiceBindings.shared.subscribe(request, tabId: tabId)
                        reply = RealmServiceEventReply(id: request.id)
                    } catch {
                        reply = RealmServiceEventReply(
                            id: request.id, failure: RealmServiceFailure(serviceError: error)
                        )
                    }
                    guard self.worker(for: tabId) === worker,
                          Self.rendererEpochIsCurrent(
                              capturedEpoch: requestEpoch,
                              currentEpoch: self.rendererEpoch[tabId]
                          ),
                          let data = try? JSONEncoder().encode(reply) else { return }
                    try? worker.connection.sendHostEvent(
                        name: RealmServiceEventSubscription.responseEvent,
                        userInfoJSON: String(decoding: data, as: UTF8.self),
                        tabId: tab
                    )
                }
                return
            }
            if name == RealmServiceEventSubscription.cancelEvent {
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      self.worker(for: tabId) === worker,
                      let request = try? JSONDecoder().decode(
                          RealmServiceEventSubscription.self, from: Data(userInfoJSON.utf8)
                      ) else { return }
                RealmServiceBindings.shared.unsubscribe(request.id, tabId: tabId)
                return
            }
            let localName: Notification.Name
            switch name {
            case "com.actro.openBookmark":
                localName = XPCNotificationBridge.openBookmark
            case "com.actro.openHistoryItem":
                localName = XPCNotificationBridge.openHistoryItem
            case "com.actro.deleteBookmark":
                localName = XPCNotificationBridge.deleteBookmark
            case "com.actro.deleteHistoryItem":
                localName = XPCNotificationBridge.deleteHistoryItem
            case "com.actro.restoreHistoryGroup":
                localName = XPCNotificationBridge.restoreHistoryGroup
            case "com.actro.clearHistory":
                localName = XPCNotificationBridge.clearHistory
            case "com.actrium.setHistoryPage":
                localName = XPCNotificationBridge.setHistoryPage
            case "com.actro.openURLFromStartPage":
                localName = XPCNotificationBridge.openURLFromStartPage
            case "com.actrium.capabilityPermissionRequest":
                localName = XPCNotificationBridge.capabilityPermissionRequest
            default:
                NSLog("Renderer host event rejected: %@", name)
                return
            }

            var userInfo: [AnyHashable: Any]?
            if let data = userInfoJSON.data(using: .utf8),
               let decoded = try? JSONSerialization.jsonObject(with: data) as? [String: Any] {
                userInfo = decoded
            }
            switch localName {
            case XPCNotificationBridge.openBookmark, XPCNotificationBridge.deleteBookmark,
                 XPCNotificationBridge.openHistoryItem, XPCNotificationBridge.deleteHistoryItem,
                 XPCNotificationBridge.clearHistory, XPCNotificationBridge.restoreHistoryGroup,
                 XPCNotificationBridge.setHistoryPage:
                guard let self, let worker, let tabId = UUID(uuidString: tab),
                      worker.id == self.systemWorkerId,
                      self.worker(for: tabId) === worker,
                      var scopedInfo = userInfo else { return }
                scopedInfo["tabId"] = tabId
                userInfo = scopedInfo
            case XPCNotificationBridge.capabilityPermissionRequest:
                guard let id = userInfo?["tabId"] as? String, let tabId = UUID(uuidString: id),
                      self?.worker(for: tabId) === sender else { return }
            default:
                break
            }
            NotificationCenter.default.post(
                name: localName,
                object: nil,
                userInfo: userInfo?.isEmpty == false ? userInfo : nil
            )
        }

        worker.connection.onTabCrash = { [weak self, weak worker] tabIdString, reason in
            guard let worker, let tabId = UUID(uuidString: tabIdString), self?.worker(for: tabId) === worker else { return }
            NotificationCenter.default.post(
                name: .rendererProcessCrashed,
                object: nil,
                userInfo: ["tabId": tabId, "reason": reason]
            )
        }

        worker.connection.onViewportApplied = { [weak self, weak worker] tabIdString, requestId, width, height in
            guard let worker, let tabId = UUID(uuidString: tabIdString), self?.worker(for: tabId) === worker else { return }
            // Sends are not gated on this ack (the `.hostUpdate` backlog
            // already coalesces per-tab frames), so it only feeds observers.
            NotificationCenter.default.post(
                name: .rendererViewportApplied,
                object: nil,
                userInfo: [
                    "tabId": tabId,
                    "requestId": requestId,
                    "width": width,
                    "height": height
                ]
            )
        }

        worker.connection.onDisconnected = { [weak self, weak worker] in
            guard let self, let worker, !worker.isTerminating else { return }
            let status = worker.process.isRunning
                ? -1
                : worker.process.terminationStatus
            self.handleTermination(of: worker, status: status)
        }
    }

    private func handleGuestMenu(_ json: String, tabId: UUID, worker: Worker) {
        do {
            let reply = try RendererGuestMenu.reply(to: json, isCurrent: { self.worker(for: tabId) === worker }) { call in
                guestMenu.show(call, tabId: tabId)
            }
            let data = try JSONEncoder().encode(reply)
            try worker.connection.sendHostEvent(
                name: GuestMenuCall.responseEvent, userInfoJSON: String(decoding: data, as: UTF8.self),
                tabId: tabId.uuidString
            )
        } catch {
            AppLogger.reactNative.error("Could not reply to guest menu request: \(error.localizedDescription)")
        }
    }

    private func handleFileImport(_ json: String, tabId: UUID, worker: Worker) async {
        do {
            let reply = try await fileImport.reply(to: json, tabId: tabId) { reloadKey in
                guard self.worker(for: tabId) === worker else { return nil }
                return self.fileImportWindow?(tabId, reloadKey)
            }
            guard let reply, self.worker(for: tabId) === worker else { return }
            try worker.connection.sendHostEvent(
                name: GuestFileImportCall.responseEvent, userInfoJSON: reply,
                tabId: tabId.uuidString
            )
        } catch {
            AppLogger.reactNative.error("Could not send file import result: \(error.localizedDescription)")
        }
    }

    private func handleFileAccess(_ call: GuestFileAccessCall, tabId: UUID, worker: Worker) {
        fileImport.startAccess(call, tabId: tabId) { [weak self, weak worker] reply, lease in
            guard let self, let worker, self.worker(for: tabId) === worker else { return }
            do {
                try await worker.connection.sendHostStreamEvent(
                    name: GuestFileAccessCall.responseEvent, tabId: tabId.uuidString,
                    retainedBytes: reply.data?.count ?? 0
                ) {
                    try withExtendedLifetime(lease) { try reply.encodedJSON() }
                }
            } catch {
                if !Task.isCancelled {
                    AppLogger.reactNative.error("Could not deliver selected file data: \(error.localizedDescription)")
                }
            }
        } immediate: { reply in
            do {
                try worker.connection.sendImmediateFileAccessReply(reply, tabId: tabId.uuidString)
            } catch {
                AppLogger.reactNative.error("Could not reply to selected file request: \(error.localizedDescription)")
            }
        }
    }

    private func handleFileExport(_ json: String, tabId: UUID, worker: Worker) async {
        do {
            guard worker === self.worker(for: tabId) else { return }
            let call = try JSONDecoder().decode(GuestFileExportCall.self, from: Data(json.utf8))
            let reply = await fileExport.reply(to: call, tabId: tabId, selectedFile: { id in
                try self.fileImport.file(id, tabId: tabId, reloadKey: call.reloadKey)
            }) { reloadKey in
                guard self.worker(for: tabId) === worker, call.action != "reference" || self.fileImportWindow?(tabId, reloadKey) != nil else { return nil }
                return self.fileExportWindow?(tabId, reloadKey)
            }
            guard self.worker(for: tabId) === worker else { return }
            let response = try JSONEncoder().encode(reply)
            try worker.connection.sendHostEvent(
                name: GuestFileExportCall.responseEvent, userInfoJSON: String(decoding: response, as: UTF8.self),
                tabId: tabId.uuidString
            )
        } catch {
            AppLogger.reactNative.error("Could not handle the file export request: \(error.localizedDescription)")
        }
    }

    private static func staleUploadReply(id: UUID) -> RealmServiceReply {
        RealmServiceReply(id: id, failure: RealmServiceFailure(
            code: "realm_service_upload_renderer_changed",
            message: "The tab reloaded. Start a new Service upload."
        ))
    }

    private func sendRealmServiceReply(_ reply: RealmServiceReply, tabId: String, to connection: IPCConnection) {
        do {
            let data = try JSONEncoder().encode(reply)
            try connection.sendHostEvent(
                name: RealmServiceCall.responseEvent, userInfoJSON: String(decoding: data, as: UTF8.self), tabId: tabId
            )
        } catch {
            AppLogger.reactNative.warning("Could not return a Realm Service reply: \(error.localizedDescription)")
        }
    }

    func matchesDocument(_ tabId: UUID, reloadKey: Int) -> Bool {
        uploadScopes[tabId]?.reloadKey == reloadKey
    }

    func hasOutstandingWork(for tabId: UUID, in worker: Worker) -> Bool {
        worker.hostRequests.isBusy(tabId) || worker.nativeActivities[tabId]?.isEmpty == false
            || fileImport.hasPendingAccess(tabId) || uploadScopes[tabId]?.hasActiveUploads == true
            || RealmServiceBindings.shared.hasActiveRendererWork(for: tabId)
    }

    func invalidateTabOperations(_ tabId: UUID) {
        guestMenu.cancel(tabId: tabId)
        localStorage.remove(tabId)
        fileImport.close(tabId: tabId)
        fileExport.cancel(tabId: tabId)
        // The renderer is going away (close or fingerprint replacement):
        // invalidate late results and cancel the tab's subscriptions without
        // touching any other tab.
        rendererEpoch[tabId, default: 0] &+= 1
        uploadScopes.removeValue(forKey: tabId)?.invalidate()
        RealmServiceBindings.shared.retireSubscriptions(for: tabId)
    }

    private func handleTermination(of worker: Worker, status: Int32) {
        guard workers[worker.id] != nil else { return }
        worker.isTerminating = true
        worker.connection.stop()

        let affectedTabs = worker.tabs
        for tabId in affectedTabs {
            invalidateTabOperations(tabId)
            tabWorkerMap.removeValue(forKey: tabId)
        }
        if let fingerprint = worker.fingerprint {
            fingerprintWorkerMap.removeValue(forKey: fingerprint)
        }
        if systemWorkerId == worker.id {
            systemWorkerId = nil
        }
        workers.removeValue(forKey: worker.id)
        runningProcessCount = workers.count
        publishSnapshot()

        // Publish the crash only after every Broker lookup has stopped pointing
        // at the dead process. Observers may synchronously request a replacement.
        for tabId in affectedTabs {
            NotificationCenter.default.post(
                name: .rendererProcessCrashed,
                object: nil,
                userInfo: [
                    "tabId": tabId,
                    "reason": "Renderer exited with status \(status)"
                ]
            )
        }
        if worker.isReady {
            ensureOnePrewarmedRenderer()
        } else {
            schedulePrewarmRetry()
        }
    }

    func terminate(_ worker: Worker, reason: String) {
        guard !worker.isTerminating else { return }
        worker.isTerminating = true
        publishSnapshot()
        worker.connection.terminate(reason: reason)
        if worker.process.isRunning {
            worker.process.terminate()
        } else {
            handleTermination(of: worker, status: worker.process.terminationStatus)
        }
    }

    func bind(tabId: UUID, to worker: Worker) {
        unloadedTabs.remove(tabId)
        worker.tabs.insert(tabId)
        worker.lastUsedAt = Date()
        tabWorkerMap[tabId] = worker.id
        publishSnapshot()
    }

    func publishSnapshot() {
        snapshot = RendererProcessPoolSnapshot(
            processes: workers.values.map { worker in
                let state: RendererProcessState
                if worker.isTerminating {
                    state = .terminating
                } else if worker.isReady {
                    state = .ready
                } else {
                    state = .starting
                }
                return RendererProcessSnapshot(
                    id: worker.id,
                    pid: worker.process.processIdentifier,
                    fingerprint: worker.fingerprint,
                    tabIDs: worker.tabs,
                    state: state
                )
            }
        )
    }

    func worker(for tabId: UUID) -> Worker? {
        guard let id = tabWorkerMap[tabId] else { return nil }
        return workers[id]
    }

    private func waitUntilReady(_ worker: Worker) async throws {
        let deadline = Date().addingTimeInterval(10)
        while !worker.isReady {
            guard worker.process.isRunning, !worker.isTerminating else {
                throw RendererProcessPoolError.rendererExited("process is not running")
            }
            guard Date() < deadline else {
                throw RendererProcessPoolError.rendererReadyTimeout
            }
            try await Task.sleep(for: .milliseconds(20))
        }
    }

    private func nextViewportRequestId() -> UInt32 {
        defer {
            viewportRequestId = viewportRequestId == UInt32.max
                ? 1
                : viewportRequestId + 1
        }
        return viewportRequestId
    }
}
