import Foundation

public struct RealmServiceCall: Codable, Sendable {
    public static let requestEvent = "com.actrium.realmService.request"
    public static let responseEvent = "com.actrium.realmService.response"
    /// Bounded IPC reply grace for ordinary RPCs in the macOS Renderer so a
    /// Host setup or deadline error arriving right after `timeoutMs` reaches
    /// the Guest instead of being dropped. Strictly below the Guest's 5s grace.
    public static let ordinaryReplyGraceMs = 3_000

    public struct Upload: Codable, Sendable {
        public enum Action: String, Codable, Sendable {
            case open, `continue`, send, close
        }

        public let action: Action
        public let reloadKey: Int
        public let id: UUID?
        public let streamId: String?
        public let chunkSize: Int?
        public let fileId: UUID?

        public init(action: Action, reloadKey: Int, id: UUID?, streamId: String?, chunkSize: Int?, fileId: UUID? = nil) {
            self.action = action
            self.reloadKey = reloadKey
            self.id = id
            self.streamId = streamId
            self.chunkSize = chunkSize
            self.fileId = fileId
        }
    }

    public let id: UUID
    public let route: String
    public let payload: Data
    public let timeoutMs: Int
    public let upload: Upload?
    public let topologyEdges: String?
    private let openDeadlineUptimeNanoseconds: UInt64?
    private let executionDeadlineUptimeNanoseconds: UInt64?

    public init(
        id: UUID, route: String, payload: Data, timeoutMs: Int, upload: Upload? = nil, topologyEdges: String? = nil,
        openDeadlineUptimeNanoseconds: UInt64? = nil,
        executionDeadlineUptimeNanoseconds: UInt64? = nil
    ) {
        self.id = id
        self.route = route
        self.payload = payload
        self.timeoutMs = timeoutMs
        self.upload = upload
        self.topologyEdges = topologyEdges
        self.openDeadlineUptimeNanoseconds = openDeadlineUptimeNanoseconds
        self.executionDeadlineUptimeNanoseconds = executionDeadlineUptimeNanoseconds
    }

    public func withOpenDeadline(_ deadline: DispatchTime) -> Self {
        guard upload?.action == .open else { return self }
        // Both native processes use the same system uptime clock.
        return Self(
            id: id, route: route, payload: payload, timeoutMs: timeoutMs,
            upload: upload, topologyEdges: topologyEdges, openDeadlineUptimeNanoseconds: deadline.uptimeNanoseconds,
            executionDeadlineUptimeNanoseconds: executionDeadlineUptimeNanoseconds
        )
    }

    public func withExecutionDeadline(_ deadline: DispatchTime) -> Self {
        guard upload == nil else { return self }
        // Both native processes use the same system uptime clock.
        return Self(
            id: id, route: route, payload: payload, timeoutMs: timeoutMs,
            upload: upload, topologyEdges: topologyEdges, openDeadlineUptimeNanoseconds: openDeadlineUptimeNanoseconds,
            executionDeadlineUptimeNanoseconds: deadline.uptimeNanoseconds
        )
    }

    public var executionDeadlineUptimeNs: UInt64? {
        upload == nil ? executionDeadlineUptimeNanoseconds : nil
    }

    public func remainingExecutionMilliseconds(now: DispatchTime = .now()) -> UInt64? {
        guard upload == nil else { return nil }
        guard let deadline = executionDeadlineUptimeNanoseconds else {
            return timeoutMs > 0 ? UInt64(timeoutMs) : nil
        }
        guard deadline > now.uptimeNanoseconds else { return nil }
        let delta = deadline - now.uptimeNanoseconds
        let remaining = min((delta + 999_999) / 1_000_000, UInt64(clamping: timeoutMs))
        return remaining > 0 ? remaining : nil
    }

    public func remainingOpenMilliseconds(now: DispatchTime = .now()) -> UInt64? {
        guard upload?.action == .open, let deadline = openDeadlineUptimeNanoseconds,
              deadline > now.uptimeNanoseconds else { return nil }
        let remaining = min((deadline - now.uptimeNanoseconds) / 1_000_000, UInt64(clamping: timeoutMs))
        return remaining > 0 ? remaining : nil
    }

    public func rendererReplyTimeoutMilliseconds(
        ordinaryReplyGraceMs: Int = Self.ordinaryReplyGraceMs
    ) -> Int {
        guard upload == nil else { return timeoutMs }
        return timeoutMs + max(0, ordinaryReplyGraceMs)
    }

    public func closingTimedOutOpen() -> Self? {
        guard let upload, upload.action == .open else { return nil }
        return Self(
            id: UUID(), route: "", payload: Data(), timeoutMs: timeoutMs,
            upload: .init(action: .close, reloadKey: upload.reloadKey, id: id, streamId: nil, chunkSize: nil)
        )
    }

    public func encodedForIPC() throws -> Data {
        let encoder = JSONEncoder()
        // A 7 MiB binary file encoded as Base64 must fit in one 10 MB frame.
        encoder.outputFormatting = [.withoutEscapingSlashes]
        return try encoder.encode(self)
    }
}

public struct RealmServiceFailure: Codable, Sendable {
    public let code: String
    public let message: String
    public let domain: String?
    public let details: [String: String]?

    public init(code: String, message: String, domain: String? = nil, details: [String: String]? = nil) {
        self.code = code
        self.message = message
        self.domain = domain
        self.details = details
    }

    public init(error: Error) {
        let source = error as NSError
        let details = source.userInfo.mapValues { $0 as? String ?? String(reflecting: $0) }
        self.init(code: String(source.code), message: source.localizedDescription, domain: source.domain, details: details)
    }
}

public struct RealmServiceReply: Codable, Sendable {
    public let id: UUID
    public let payload: Data?
    public let uploadId: UUID?
    public let error: String?
    public let failure: RealmServiceFailure?

    public init(id: UUID, payload: Data? = nil, error: String? = nil, uploadId: UUID? = nil) {
        self.id = id
        self.payload = payload
        self.uploadId = uploadId
        self.error = error
        self.failure = nil
    }

    public init(id: UUID, failure: RealmServiceFailure) {
        self.id = id
        self.payload = nil
        self.uploadId = nil
        self.error = failure.message
        self.failure = failure
    }
}

/// Tracks pending Renderer -> Host Realm Service call callbacks with bounded
/// reply grace for ordinary RPCs so Host setup/deadline errors arriving right
/// after `timeoutMs` still reach the Guest.
public final class RealmServicePendingCalls: @unchecked Sendable {
    private let lock = NSLock()
    private var callbacks: [UUID: (RealmServiceReply) -> Void] = [:]

    public init() {}

    public func register(
        request: RealmServiceCall,
        openDeadline: DispatchTime,
        ordinaryReplyGraceMs: Int = RealmServiceCall.ordinaryReplyGraceMs,
        queue: DispatchQueue = .main,
        reply: @escaping (RealmServiceReply) -> Void,
        onTimeout: @escaping () -> RealmServiceFailure
    ) {
        lock.lock()
        callbacks[request.id] = reply
        lock.unlock()
        let deadline: DispatchTime = if request.upload?.action == .open {
            openDeadline
        } else if let executionDeadlineUptimeNs = request.executionDeadlineUptimeNs {
            DispatchTime(uptimeNanoseconds: executionDeadlineUptimeNs)
                + .milliseconds(max(0, ordinaryReplyGraceMs))
        } else {
            .now() + .milliseconds(
                request.rendererReplyTimeoutMilliseconds(ordinaryReplyGraceMs: ordinaryReplyGraceMs)
            )
        }
        queue.asyncAfter(deadline: deadline) { [weak self] in
            guard let self else { return }
            self.lock.lock()
            let pending = self.callbacks.removeValue(forKey: request.id)
            self.lock.unlock()
            guard let pending else { return }
            pending(RealmServiceReply(id: request.id, failure: onTimeout()))
        }
    }

    @discardableResult
    public func complete(with response: RealmServiceReply) -> Bool {
        lock.lock()
        let pending = callbacks.removeValue(forKey: response.id)
        lock.unlock()
        guard let pending else {
            return false
        }
        pending(response)
        return true
    }
}
