import Foundation
import XCTest
@testable import ActriumIPC

final class RealmServiceReplyTests: XCTestCase {
    func testTopologySwitchPreservesEmptySelectionAcrossDeadlineAndIPC() throws {
        let change = RealmServiceCall(id: UUID(), route: "", payload: Data(), timeoutMs: 5_000, topologyEdges: "[]")
        let data = try JSONEncoder().encode(change.withExecutionDeadline(.now() + .seconds(5)))
        XCTAssertEqual(try JSONDecoder().decode(RealmServiceCall.self, from: data).topologyEdges, "[]")
        let graph = RealmDiscoverySnapshot(
            realm: "demo@example.com", frontPackage: "a", primaryPackage: "b", packages: [],
            activeEdges: [["example.com/A", "example.com/B"]]
        )
        let snapshot = try JSONDecoder().decode(RealmDiscoverySnapshot.self, from: JSONEncoder().encode(graph))
        XCTAssertEqual(snapshot.activeEdges, graph.activeEdges)
    }

    func testDiscoverySnapshotPreservesPublicAppFieldsAndSupportsOlderSnapshots() throws {
        let app = RealmDiscoveryApp(
            displayName: "Sample", providerId: "example.test", profileSequence: "9007199254740993",
            verifierUrl: "https://example.test/verifier/v1"
        )
        let snapshot = RealmDiscoverySnapshot(
            realm: "sample@example.test", frontPackage: "front", primaryPackage: "service", packages: [], app: app
        )
        let data = try JSONEncoder().encode(snapshot)
        let decoded = try JSONDecoder().decode(RealmDiscoverySnapshot.self, from: data)
        XCTAssertEqual(decoded.app, app)
        var object = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
        object.removeValue(forKey: "app")
        let legacy = try JSONSerialization.data(withJSONObject: object)
        XCTAssertNil(try JSONDecoder().decode(RealmDiscoverySnapshot.self, from: legacy).app)
    }

    func testFailurePreservesUpstreamCodeAndDetailsAcrossIPC() throws {
        let id = UUID()
        let failure = RealmServiceFailure(
            code: "delivery_uncertain",
            message: "Delivery uncertain for op-1: offline",
            details: ["operationId": "op-1", "cause": "offline"]
        )
        let reply = RealmServiceReply(id: id, failure: failure)
        let decoded = try JSONDecoder().decode(RealmServiceReply.self, from: JSONEncoder().encode(reply))

        XCTAssertEqual(decoded.id, id)
        XCTAssertEqual(decoded.error, failure.message)
        XCTAssertEqual(decoded.failure?.code, failure.code)
        XCTAssertEqual(decoded.failure?.details, failure.details)
    }

    func testDecodesLegacyMessageWithoutStructuredFailure() throws {
        let id = UUID()
        let json = Data(#"{"id":"\#(id.uuidString)","error":"offline"}"#.utf8)
        let decoded = try JSONDecoder().decode(RealmServiceReply.self, from: json)

        XCTAssertEqual(decoded.id, id)
        XCTAssertEqual(decoded.error, "offline")
        XCTAssertNil(decoded.failure)
    }

    func testPreservesNativeErrorDomainAndCustomDetails() {
        let source = NSError(
            domain: "TestTransport", code: 73,
            userInfo: [NSLocalizedDescriptionKey: "offline", "operationId": "op-1"]
        )
        let failure = RealmServiceFailure(error: source)

        XCTAssertEqual(failure.code, "73")
        XCTAssertEqual(failure.message, "offline")
        XCTAssertEqual(failure.domain, "TestTransport")
        XCTAssertEqual(failure.details?["operationId"], "op-1")
    }
}

extension RealmServiceReplyTests {
    func testAnUploadWithWorstCaseBase64FitsTheIPCFrame() throws {
        let id = UUID()
        let file = Data(repeating: 0xff, count: GuestFileImportCall.maxBytes)
        let call = RealmServiceCall(
            id: UUID(), route: "", payload: file, timeoutMs: 120_000,
            upload: .init(action: .send, reloadKey: 3, id: id, streamId: "upload", chunkSize: 16_384)
        )
        let encoded = try call.encodedForIPC()
        XCTAssertLessThan(encoded.count, IPCFrameLimits.maxFrameBytes)
        let decoded = try JSONDecoder().decode(RealmServiceCall.self, from: encoded)
        XCTAssertEqual(decoded.upload?.id, id)
        XCTAssertEqual(decoded.upload?.reloadKey, 3)
        XCTAssertEqual(decoded.payload, file)
    }
}

extension RealmServiceReplyTests {
    func testUploadOpenSharesOneDeadlineAndCanBeClosedWithItsOriginalID() throws {
        let id = UUID()
        let now = DispatchTime(uptimeNanoseconds: 1_000_000_000)
        let call = RealmServiceCall(
            id: id, route: "example.FileService.Open", payload: Data(), timeoutMs: 1_000,
            upload: .init(action: .open, reloadKey: 7, id: nil, streamId: nil, chunkSize: nil)
        ).withOpenDeadline(now + .milliseconds(1_000))
        let decoded = try JSONDecoder().decode(RealmServiceCall.self, from: call.encodedForIPC())
        XCTAssertEqual(decoded.remainingOpenMilliseconds(now: now + .milliseconds(999)), 1)
        XCTAssertNil(decoded.remainingOpenMilliseconds(now: now + .milliseconds(1_000)))
        let close = try XCTUnwrap(decoded.closingTimedOutOpen())
        XCTAssertNotEqual(close.id, id)
        XCTAssertEqual(close.upload?.action, .close)
        XCTAssertEqual(close.upload?.id, id)
        XCTAssertEqual(close.upload?.reloadKey, 7)
        XCTAssertNil(close.closingTimedOutOpen())
    }
}
