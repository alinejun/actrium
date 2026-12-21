//
//  XPCNativeModules.swift
//  ActriumViewService
//
//  Native modules for React Native running in XPC service.
//  Uses DistributedNotificationCenter to communicate with host process.
//

import Foundation
import React
import ActriumIPC

private enum NativeHostTransport {
    static func post(name: String, userInfo: [String: Any] = [:]) {
        if RendererProcessController.sendHostEvent(name: name, userInfo: userInfo) {
            return
        }
        DistributedNotificationCenter.default().postNotificationName(
            NSNotification.Name(name),
            object: nil,
            userInfo: userInfo.isEmpty ? nil : userInfo,
            deliverImmediately: true
        )
    }
}

@objc(DocumentSelection)
final class DocumentSelection: NSObject {
    @objc func setAvailable(_ tabId: String, active: Bool) {
        RendererProcessController.sendHostEvent(name: "com.actrium.documentSelection",
                                               userInfo: ["active": active], tabId: tabId)
    }

    @objc static func requiresMainQueueSetup() -> Bool { false }
}

@objc(RealmService)
final class RealmService: RCTEventEmitter {
    private static weak var instance: RealmService?
    private var hasListeners = false

    override init() {
        super.init()
        RealmService.instance = self
    }

    static func emit(_ event: RealmServiceEvent, tabId: String) {
        DispatchQueue.main.async {
            guard let instance, instance.hasListeners else { return }
            instance.sendEvent(withName: "realmServiceEvent", body: [
                "tabId": tabId,
                "subscriptionId": event.subscriptionId.uuidString,
                "event": event.event,
                "payloadBase64": event.payload.base64EncodedString(),
            ])
        }
    }

    static func emitReplyChunk(_ chunk: RealmServiceReplyChunk, tabId: String) {
        DispatchQueue.main.async {
            guard let instance, instance.hasListeners else { return }
            var body = [
                "tabId": tabId,
                "subscriptionId": chunk.subscriptionId.uuidString,
                "streamId": chunk.streamId,
                "sequence": String(chunk.sequence),
                "payloadBase64": chunk.payloadBase64,
            ]
            if let failure = chunk.failure {
                body["error"] = failure.message
                body["errorCode"] = failure.code
            }
            instance.sendEvent(withName: "realmServiceEvent", body: body)
        }
    }

    static func topologyChanged(bindingId: String) {
        DispatchQueue.main.async {
            guard let instance, instance.hasListeners else { return }
            instance.sendEvent(withName: "realmDiscoveryProgress", body: ["topologyChanged": bindingId])
        }
    }

    @objc(setActiveTopology:edges:resolver:rejecter:)
    func setActiveTopology(
        _ tabId: String, edges: String,
        resolver resolve: @escaping RCTPromiseResolveBlock, rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        let request = RealmServiceCall(id: UUID(), route: "", payload: Data(), timeoutMs: 5_000, topologyEdges: edges)
        performCall(tabId, call: request, resolve: resolve, reject: reject)
    }

    @objc(call:route:payloadBase64:timeoutMs:resolver:rejecter:)
    func call(
        _ tabId: String,
        route: String,
        payloadBase64: String,
        timeoutMs: NSNumber,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        guard let payload = Data(base64Encoded: payloadBase64),
              (1...300_000).contains(timeoutMs.intValue) else {
            reject("invalid_service_call", "Invalid Service call arguments.", nil)
            return
        }
        let call = RealmServiceCall(id: UUID(), route: route, payload: payload, timeoutMs: timeoutMs.intValue)
        performCall(tabId, call: call, resolve: resolve, reject: reject)
    }

    @objc(upload:request:resolver:rejecter:)
    func upload(
        _ tabId: String,
        request: NSDictionary,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        let base64 = request["payloadBase64"] as? String ?? ""
        let fileId = (request["fileId"] as? String).flatMap(UUID.init(uuidString:))
        let maxBytes = 4 * ((GuestFileImportCall.maxBytes + 2) / 3)
        guard let rawAction = request["action"] as? String,
              let action = RealmServiceCall.Upload.Action(rawValue: rawAction),
              let reloadKey = (request["reloadKey"] as? NSNumber)?.intValue, reloadKey >= 0,
              let timeoutMs = (request["timeoutMs"] as? NSNumber)?.intValue,
              (1...300_000).contains(timeoutMs), base64.utf8.count <= maxBytes,
              request["fileId"] == nil || (fileId != nil && action == .send && request["payloadBase64"] == nil),
              let payload = Data(base64Encoded: base64) else {
            reject("invalid_service_upload", "Invalid Service upload arguments.", nil)
            return
        }
        let upload = RealmServiceCall.Upload(
            action: action, reloadKey: reloadKey, id: (request["uploadId"] as? String).flatMap(UUID.init(uuidString:)),
            streamId: request["streamId"] as? String, chunkSize: (request["chunkSize"] as? NSNumber)?.intValue,
            fileId: fileId
        )
        performCall(tabId, call: RealmServiceCall(
            id: UUID(), route: request["route"] as? String ?? "", payload: payload,
            timeoutMs: timeoutMs, upload: upload
        ), resolve: resolve, reject: reject)
    }

    private func performCall(
        _ tabId: String, call: RealmServiceCall,
        resolve: @escaping RCTPromiseResolveBlock, reject: @escaping RCTPromiseRejectBlock
    ) {
        DispatchQueue.main.async {
            RendererProcessController.callRealmService(tabId: tabId, call: call) { response in
                if let payload = response.payload {
                    var result = ["payloadBase64": payload.base64EncodedString()]
                    if let uploadId = response.uploadId { result["uploadId"] = uploadId.uuidString }
                    resolve(result)
                } else {
                    let error = response.failure.map { failure in
                        var userInfo: [String: Any] = [
                            NSLocalizedDescriptionKey: failure.message,
                            "code": failure.code,
                        ]
                        userInfo["details"] = failure.details
                        return NSError(domain: failure.domain ?? "RealmService", code: 1, userInfo: userInfo)
                    }
                    reject("realm_service_call_failed", response.error ?? "The Service call failed.", error)
                }
            }
        }
    }

    @objc(listDiscoveryTabs:resolver:rejecter:)
    func listDiscoveryTabs(
        _ tabId: String,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        requestDiscovery(tabId, operation: .listTabs, resolve: resolve, reject: reject)
    }

    @objc(discover:sourceTabId:sourceBindingId:requestId:resolver:rejecter:)
    func discover(
        _ tabId: String,
        sourceTabId: String,
        sourceBindingId: String,
        requestId: NSNumber,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        guard let source = UUID(uuidString: sourceTabId), let binding = UUID(uuidString: sourceBindingId) else {
            reject("invalid_discovery_source", "The selected application tab or Front ID is invalid.", nil)
            return
        }
        requestDiscovery(
            tabId, operation: .discover(sourceTabId: source, sourceBindingId: binding),
            progressId: requestId, resolve: resolve, reject: reject
        )
    }

    @objc(getApplicationAssurance:resolver:rejecter:)
    func getApplicationAssurance(
        _ input: NSDictionary,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        guard let source = Self.assuranceScope(input) else {
            reject("invalid_discovery_source", "The Discovery scope is invalid.", nil)
            return
        }
        requestDiscovery(source.tabId.uuidString, operation: .getApplicationAssurance(scope: source),
                         resolve: resolve, reject: reject)
    }

    @objc(queryActrAssuranceDetail:resolver:rejecter:)
    func queryActrAssuranceDetail(
        _ input: NSDictionary,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        guard let source = Self.assuranceScope(input),
              let review = input["reviewId"] as? String, let reviewId = UUID(uuidString: review),
              let actrId = input["actrId"] as? String, let digest = input["expectedStateDigestHex"] as? String else {
            reject("invalid_discovery_source", "The selected Actr assurance is invalid.", nil)
            return
        }
        requestDiscovery(
            source.tabId.uuidString,
            operation: .queryActrAssuranceDetail(
                scope: source, reviewId: reviewId, actrId: actrId, expectedStateDigestHex: digest
            ),
            resolve: resolve, reject: reject
        )
    }

    private static func assuranceScope(_ input: NSDictionary) -> RealmDiscoveryAssuranceScope? {
        guard let data = try? JSONSerialization.data(withJSONObject: input) else { return nil }
        return try? JSONDecoder().decode(RealmDiscoveryAssuranceScope.self, from: data)
    }

    private static func assuranceObject(_ value: some Encodable) -> Any? {
        guard let data = try? JSONEncoder().encode(value) else { return nil }
        return try? JSONSerialization.jsonObject(with: data)
    }

    private func requestDiscovery(
        _ tabId: String, operation: RealmDiscoveryRequest.Operation,
        progressId: NSNumber? = nil,
        resolve: @escaping RCTPromiseResolveBlock, reject: @escaping RCTPromiseRejectBlock
    ) {
        DispatchQueue.main.async {
            guard let client = RendererProcessController.discoveryClient(for: tabId) else {
                reject("discovery_tab_unavailable", "The ACTR Discovery tab is unavailable.", nil)
                return
            }
            client.request(tabId: tabId, operation: operation) { [weak self] reply in
                switch reply.payload {
                case .tabs(let tabs):
                    resolve(tabs.map {
                        [
                            "tabId": $0.tabId.uuidString,
                            "bindingId": $0.bindingId.uuidString,
                            "title": $0.title,
                            "realm": $0.realm,
                        ]
                    })
                case .snapshot(let snapshot):
                    resolve(Self.assuranceObject(snapshot))
                case .assurance(let review):
                    resolve(Self.assuranceObject(review))
                case .assuranceDetail(let detail):
                    resolve(Self.assuranceObject(detail))
                case .progress(let update):
                    guard let self, let progressId, self.hasListeners else { return }
                    self.sendEvent(withName: "realmDiscoveryProgress", body: [
                        "requestId": progressId, "update": Self.discoveryProgress(update),
                    ])
                case .failure(let failure):
                    reject(failure.code, failure.message, nil)
                }
            }
        }
    }

    private static func discoveryProgress(_ update: RealmDiscoveryProgress) -> [String: Any] {
        switch update {
        case .profile(let snapshot):
            return ["kind": "profile", "snapshot": assuranceObject(snapshot) ?? NSNull()]
        case .connected(let connection):
            return ["kind": "connected", "connection": assuranceObject(connection) ?? NSNull()]
        case .instances(let instances):
            return ["kind": "instances", "instances": assuranceObject(instances) ?? NSNull()]
        }
    }

    @objc(subscribeServiceEvents:events:resolver:rejecter:)
    func subscribeServiceEvents(
        _ tabId: String,
        events: [String],
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        guard !events.isEmpty, events.allSatisfy({ !$0.isEmpty }) else {
            reject("invalid_service_event", "A Service event subscription needs declared event names.", nil)
            return
        }
        let subscription = RealmServiceEventSubscription(id: UUID(), events: events)
        subscribe(tabId: tabId, subscription: subscription, resolve: resolve, reject: reject)
    }

    @objc(subscribeServiceStream:streamId:resolver:rejecter:)
    func subscribeServiceStream(
        _ tabId: String,
        streamId: String,
        resolver resolve: @escaping RCTPromiseResolveBlock,
        rejecter reject: @escaping RCTPromiseRejectBlock
    ) {
        guard RealmServiceEventSubscription.isValidStreamID(streamId) else {
            reject("invalid_service_stream_id", "Invalid Service DataStream ID.", nil)
            return
        }
        subscribe(tabId: tabId, subscription: RealmServiceEventSubscription(id: UUID(), streamId: streamId),
                  resolve: resolve, reject: reject)
    }

    private func subscribe(
        tabId: String,
        subscription: RealmServiceEventSubscription,
        resolve: @escaping RCTPromiseResolveBlock,
        reject: @escaping RCTPromiseRejectBlock
    ) {
        DispatchQueue.main.async {
            RendererProcessController.subscribeRealmServiceEvents(
                tabId: tabId, subscription: subscription
            ) { response in
                if let failure = response.failure {
                    reject(failure.code, failure.message, NSError(
                        domain: failure.domain ?? "RealmService", code: 1,
                        userInfo: [NSLocalizedDescriptionKey: failure.message]
                    ))
                } else {
                    resolve(subscription.id.uuidString)
                }
            }
        }
    }

    @objc(unsubscribeServiceEvents:subscriptionId:)
    func unsubscribeServiceEvents(_ tabId: String, subscriptionId: String) {
        guard let id = UUID(uuidString: subscriptionId) else { return }
        DispatchQueue.main.async {
            RendererProcessController.unsubscribeRealmServiceEvents(
                tabId: tabId, subscriptionId: id
            )
        }
    }

    override func supportedEvents() -> [String]! { ["realmServiceEvent", "realmDiscoveryProgress"] }
    override func startObserving() { hasListeners = true }
    override func stopObserving() { hasListeners = false }


    @objc override static func requiresMainQueueSetup() -> Bool { true }
}


@MainActor
final class RealmDiscoveryClient {
    private let connection: IPCHelperConnection
    private var requests: [UUID: (RealmDiscoveryReply) -> Void] = [:]

    init(connection: IPCHelperConnection) {
        self.connection = connection
    }

    func request(
        tabId: String, operation: RealmDiscoveryRequest.Operation, reply: @escaping (RealmDiscoveryReply) -> Void
    ) {
        let request = RealmDiscoveryRequest(id: UUID(), operation: operation)
        do {
            let data = try JSONEncoder().encode(request)
            try connection.sendHostEvent(
                name: RealmDiscoveryRequest.requestEvent,
                userInfoJSON: String(decoding: data, as: UTF8.self),
                tabId: tabId
            )
            requests[request.id] = reply
            let timeout = switch operation {
            case .listTabs: RealmDiscoveryRequest.timeout
            case .discover: RealmDiscoveryRequest.graphTimeout
            case .getApplicationAssurance, .queryActrAssuranceDetail: RealmDiscoveryRequest.assuranceTimeout
            }
            DispatchQueue.main.asyncAfter(deadline: .now() + timeout) { [weak self] in
                let failure = RealmServiceFailure(code: "discovery_timeout", message: "The ACTR discovery request timed out.")
                self?.requests.removeValue(forKey: request.id)?(
                    RealmDiscoveryReply(id: request.id, payload: .failure(failure))
                )
            }
        } catch {
            reply(RealmDiscoveryReply(id: request.id, payload: .failure(RealmServiceFailure(error: error))))
        }
    }

    func receive(name: String, json: String) -> Bool {
        guard name == RealmDiscoveryRequest.responseEvent else { return false }
        if let reply = try? JSONDecoder().decode(RealmDiscoveryReply.self, from: Data(json.utf8)) {
            if case .progress = reply.payload {
                requests[reply.id]?(reply)
            } else {
                requests.removeValue(forKey: reply.id)?(reply)
            }
        }
        return true
    }
}

// MARK: - Capability Permission Module

/// Requests a user decision from the trusted Native Front Host. The renderer
/// never persists authorization state itself.
@objc(CapabilityPermission)
class CapabilityPermission: NSObject {
    @objc
    func requestGrant(_ tabId: String, capability: String) {
        NativeHostTransport.post(
            name: "com.actrium.capabilityPermissionRequest",
            userInfo: ["tabId": tabId, "capability": capability]
        )
    }

    @objc
    static func requiresMainQueueSetup() -> Bool {
        return false
    }

    @objc
    static func moduleName() -> String! {
        return "CapabilityPermission"
    }
}

// MARK: - Tab Title Module

/// Runtime tab title update reported by a Guest, analogous to
/// `document.title`. The shell owns display and persistence; the renderer
/// forwards the title with its tab id and originating content generation.
@objc(TabTitle)
class TabTitle: NSObject {
    @objc
    func setTitle(_ title: String, tabId: String, reloadKey: NSNumber) {
        RendererProcessController.sendTitleChanged(
            title,
            tabId: tabId,
            reloadKey: reloadKey.intValue
        )
    }

    @objc
    static func requiresMainQueueSetup() -> Bool {
        return false
    }

    @objc
    static func moduleName() -> String! {
        return "TabTitle"
    }
}

// MARK: - StartPage Module

/// Native module for Start Page actions from React Native (XPC Service version)
@objc(StartPageModule)
class StartPageModule: NSObject {

    @objc
    func openURL(_ urlString: String?) {
        guard let urlString = urlString else {
            NSLog("[StartPageModule] URL is nil")
            return
        }

        NSLog("[StartPageModule] Opening URL: \(urlString)")

        NativeHostTransport.post(
            name: "com.actro.openURLFromStartPage",
            userInfo: ["url": urlString]
        )
    }

    @objc
    static func requiresMainQueueSetup() -> Bool {
        return false
    }

    @objc
    static func moduleName() -> String! {
        return "StartPageModule"
    }
}

// MARK: - History Module

/// Native module for history actions from React Native (XPC Service version)
@objc(HistoryModule)
class HistoryModule: NSObject {

    @objc
    func openHistoryItem(_ tabId: String, _ itemId: String) {
        RendererProcessController.sendHostEvent(
            name: "com.actro.openHistoryItem",
            userInfo: ["itemId": itemId],
            tabId: tabId
        )
    }

    @objc
    func deleteHistoryItem(_ tabId: String, _ itemId: String) {
        RendererProcessController.sendHostEvent(
            name: "com.actro.deleteHistoryItem",
            userInfo: ["itemId": itemId],
            tabId: tabId
        )
    }

    @objc
    func restoreGroup(_ tabId: String, _ groupId: String) {
        RendererProcessController.sendHostEvent(
            name: "com.actro.restoreHistoryGroup",
            userInfo: ["groupId": groupId],
            tabId: tabId
        )
    }

    @objc
    func clearHistory(_ tabId: String) {
        RendererProcessController.sendHostEvent(name: "com.actro.clearHistory", tabId: tabId)
    }

    @objc
    func setHistoryPage(_ tabId: String, _ page: NSNumber) {
        RendererProcessController.sendHostEvent(
            name: "com.actrium.setHistoryPage",
            userInfo: ["page": page],
            tabId: tabId
        )
    }

    @objc
    static func requiresMainQueueSetup() -> Bool {
        return false
    }

    @objc
    static func moduleName() -> String! {
        return "HistoryModule"
    }
}

// MARK: - Bookmarks Module

/// Native module for bookmark actions from React Native (XPC Service version)
@objc(BookmarksModule)
class BookmarksModule: NSObject {

    @objc
    func openBookmark(_ tabId: String, _ bookmarkId: String) {
        RendererProcessController.sendHostEvent(
            name: "com.actro.openBookmark",
            userInfo: ["bookmarkId": bookmarkId],
            tabId: tabId
        )
    }

    @objc
    func deleteBookmark(_ tabId: String, _ bookmarkId: String) {
        RendererProcessController.sendHostEvent(
            name: "com.actro.deleteBookmark",
            userInfo: ["bookmarkId": bookmarkId],
            tabId: tabId
        )
    }

    @objc
    static func requiresMainQueueSetup() -> Bool {
        return false
    }

    @objc
    static func moduleName() -> String! {
        return "BookmarksModule"
    }
}

// MARK: - Native Logger Module

/// Native logger module for React Native (XPC Service version)
/// Logs to stderr and optionally sends to host for DevTools Console
@objc(NativeLogger)
class NativeLogger: NSObject {

    // Remote log server for development
    private static let logServerURL = "http://localhost:9999/log"

    /// Write to shared IPC debug log file for cross-process log correlation
    private static func writeToIPCLog(_ message: String) {
        if RendererProcessController.isRendererProcess {
            return
        }
        let timestamp: String = {
            let now = Date()
            let formatter = DateFormatter()
            formatter.dateFormat = "HH:mm:ss.SSS"
            return formatter.string(from: now)
        }()
        let line = "[\(timestamp)] [JS] \(message)\n"

        // Write to shared IPC log file
        let logPath = "/tmp/actrium_ipc_debug.log"
        if let handle = FileHandle(forWritingAtPath: logPath) {
            handle.seekToEndOfFile()
            if let data = line.data(using: .utf8) {
                handle.write(data)
            }
            handle.closeFile()
        } else {
            FileManager.default.createFile(atPath: logPath, contents: line.data(using: .utf8))
        }
    }

    private static func sendToHost(level: String, source: String, message: String) {
        if RendererProcessController.sendConsoleLog(
            level: level,
            source: source,
            message: message
        ) {
            return
        }
        // Send log to host process for DevTools Console
        DistributedNotificationCenter.default().postNotificationName(
            NSNotification.Name("com.actro.xpcLog"),
            object: nil,
            userInfo: [
                "level": level,
                "source": source,
                "message": message
            ],
            deliverImmediately: true
        )
    }

    private static func sendToRemote(level: String, message: String) {
        // Disabled: Remote log server causes "Connection refused" noise when not running
        // The DevTools Console receives logs via DistributedNotificationCenter (sendToHost)
        // which is more reliable and doesn't require a separate server process
    }

    @objc
    func log(_ message: String) {
        NSLog("[JS] %@", message)
        NativeLogger.writeToIPCLog(message)
        NativeLogger.sendToHost(level: "info", source: "JS", message: message)
        NativeLogger.sendToRemote(level: "log", message: message)
    }

    @objc
    func warn(_ message: String) {
        NSLog("[JS WARN] %@", message)
        NativeLogger.sendToHost(level: "warn", source: "JS", message: message)
        NativeLogger.sendToRemote(level: "warn", message: message)
    }

    @objc
    func error(_ message: String) {
        NSLog("[JS ERROR] %@", message)
        NativeLogger.sendToHost(level: "error", source: "JS", message: message)
        NativeLogger.sendToRemote(level: "error", message: message)
    }

    @objc
    static func nativeLog(_ message: String) {
        NSLog("[Native] %@", message)
        sendToHost(level: "info", source: "Native", message: message)
        sendToRemote(level: "log", message: "[Native] \(message)")
    }

    @objc
    static func nativeWarn(_ message: String) {
        NSLog("[Native WARN] %@", message)
        sendToHost(level: "warn", source: "Native", message: message)
        sendToRemote(level: "warn", message: "[Native] \(message)")
    }

    @objc
    static func nativeError(_ message: String) {
        NSLog("[Native ERROR] %@", message)
        sendToHost(level: "error", source: "Native", message: message)
        sendToRemote(level: "error", message: "[Native] \(message)")
    }

    @objc
    static func requiresMainQueueSetup() -> Bool {
        return false
    }

    @objc
    static func moduleName() -> String! {
        return "NativeLogger"
    }
}
