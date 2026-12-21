import Foundation

public struct RealmDiscoveryRequest: Codable, Sendable {
    public static let topologyEvent = "com.actrium.realmDiscovery.topologyChanged"
    public static let requestEvent = "com.actrium.realmDiscovery.request"
    public static let responseEvent = "com.actrium.realmDiscovery.response"
    public static let timeout: TimeInterval = 30
    public static let graphTimeout: TimeInterval = 60
    public static let assuranceTimeout: TimeInterval = 9

    public enum Operation: Codable, Sendable {
        case listTabs
        case discover(sourceTabId: UUID, sourceBindingId: UUID)
        case getApplicationAssurance(scope: RealmDiscoveryAssuranceScope)
        case queryActrAssuranceDetail(
            scope: RealmDiscoveryAssuranceScope, reviewId: UUID, actrId: String, expectedStateDigestHex: String
        )
    }

    public let id: UUID
    public let operation: Operation

    public init(id: UUID, operation: Operation) {
        self.id = id
        self.operation = operation
    }
}

public struct RealmDiscoveryTab: Codable, Sendable {
    public let tabId: UUID
    public let bindingId: UUID
    public let title: String
    public let realm: String

    public init(tabId: UUID, bindingId: UUID, title: String, realm: String) {
        self.tabId = tabId
        self.bindingId = bindingId
        self.title = title
        self.realm = realm
    }
}

public struct RealmDiscoveryApp: Codable, Equatable, Sendable {
    public let displayName: String
    public let providerId: String
    public let profileSequence: String
    public let verifierUrl: String?

    public init(displayName: String, providerId: String, profileSequence: String, verifierUrl: String?) {
        self.displayName = displayName
        self.providerId = providerId
        self.profileSequence = profileSequence
        self.verifierUrl = verifierUrl
    }
}

public struct RealmDiscoverySnapshot: Codable, Equatable, Sendable {
    public let app: RealmDiscoveryApp?
    public let realm: String
    public let frontPackage: String
    public let primaryPackage: String
    public let packages: [RealmDiscoveryPackage]
    public let activeEdges: [[String]]?
    public let connection: RealmDiscoveryConnection?
    public let instances: [RealmDiscoveryInstances]
    public let discoveryId: UUID?

    public init(
        realm: String, frontPackage: String, primaryPackage: String, packages: [RealmDiscoveryPackage],
        connection: RealmDiscoveryConnection? = nil, instances: [RealmDiscoveryInstances] = [],
        discoveryId: UUID? = nil, app: RealmDiscoveryApp? = nil, activeEdges: [[String]]? = nil
    ) {
        self.app = app
        self.realm = realm
        self.frontPackage = frontPackage
        self.primaryPackage = primaryPackage
        self.packages = packages
        self.activeEdges = activeEdges
        self.connection = connection
        self.instances = instances
        self.discoveryId = discoveryId
    }
}

public struct RealmDiscoveryPackage: Codable, Equatable, Sendable {
    public let reference: String
    public let actrType: String
    public let dependencies: [RealmDiscoveryDependency]

    public init(reference: String, actrType: String, dependencies: [RealmDiscoveryDependency]) {
        self.reference = reference
        self.actrType = actrType
        self.dependencies = dependencies
    }
}

public struct RealmDiscoveryDependency: Codable, Equatable, Sendable {
    public let alias: String
    public let targetPackage: String

    public init(alias: String, targetPackage: String) {
        self.alias = alias
        self.targetPackage = targetPackage
    }
}

public struct RealmDiscoveryInstances: Codable, Equatable, Sendable {
    public let actrType: String
    public let actrIds: [String]
    public let limitReached: Bool
    public let errorMessage: String?

    public init(actrType: String, actrIds: [String], limitReached: Bool = false, errorMessage: String? = nil) {
        self.actrType = actrType
        self.actrIds = actrIds
        self.limitReached = limitReached
        self.errorMessage = errorMessage
    }
}

public struct RealmDiscoveryConnection: Codable, Equatable, Sendable {
    public enum Kind: String, Codable, Sendable {
        case attach
        case rpc
    }

    public let frontId: String
    public let serviceId: String
    public let kind: Kind

    public init(frontId: String, serviceId: String, kind: Kind) {
        self.frontId = frontId
        self.serviceId = serviceId
        self.kind = kind
    }
}

public enum RealmDiscoveryProgress: Codable, Equatable, Sendable {
    case profile(RealmDiscoverySnapshot)
    case connected(RealmDiscoveryConnection)
    case instances(RealmDiscoveryInstances)
}

public struct RealmDiscoveryReply: Codable, Sendable {
    public enum Payload: Codable, Sendable {
        case tabs([RealmDiscoveryTab])
        case progress(RealmDiscoveryProgress)
        case snapshot(RealmDiscoverySnapshot)
        case assurance(RealmDiscoveryAssuranceReview)
        case assuranceDetail(RealmDiscoveryAssuranceDetail)
        case failure(RealmServiceFailure)
    }

    public let id: UUID
    public let payload: Payload

    public init(id: UUID, payload: Payload) {
        self.id = id
        self.payload = payload
    }
}

public struct RealmDiscoveryAssuranceScope: Codable, Equatable, Sendable {
    public let tabId: UUID
    public let sourceTabId: UUID
    public let sourceBindingId: UUID
    public let discoveryId: UUID

    public init(tabId: UUID, sourceTabId: UUID, sourceBindingId: UUID, discoveryId: UUID) {
        self.tabId = tabId
        self.sourceTabId = sourceTabId
        self.sourceBindingId = sourceBindingId
        self.discoveryId = discoveryId
    }
}

public struct RealmDiscoveryAssuranceFinding: Codable, Sendable {
    public let code: String
    public let result: String
    public let capabilityId: String?
}

public struct RealmDiscoveryApplicationHealth: Codable, Sendable {
    public let status: String
    public let unavailableCode: String?
    public let validUntilMs: UInt64?

    public init(unavailableCode: String) {
        self.status = "UNKNOWN"
        self.unavailableCode = unavailableCode
        self.validUntilMs = nil
    }
}

public struct RealmDiscoveryActrHealth: Codable, Sendable {
    public let actrId: String
    public let stateDigestHex: String?
    public let status: String
    public let findings: [RealmDiscoveryAssuranceFinding]
    public let unavailableCode: String?
    public let validUntilMs: UInt64?
}

public struct RealmDiscoveryAssuranceReview: Codable, Sendable {
    public let source: RealmDiscoveryAssuranceScope
    public let reviewId: UUID
    public let application: RealmDiscoveryApplicationHealth?
    public let rows: [RealmDiscoveryActrHealth]

    public init(
        source: RealmDiscoveryAssuranceScope, reviewId: UUID,
        application: RealmDiscoveryApplicationHealth?, rows: [RealmDiscoveryActrHealth]
    ) {
        self.source = source
        self.reviewId = reviewId
        self.application = application
        self.rows = rows
    }
}

public struct RealmDiscoveryAssuranceEvidence: Codable, Sendable {
    public struct Capability: Codable, Sendable {
        public let id: String
        public let optional: Bool
    }
    public let actrId: String
    public let stateDigestHex: String
    public let verifierUrl: String
    public let expiresAtMs: UInt64
    public let findings: [RealmDiscoveryAssuranceFinding]
    public let workloadProfile: String
    public let workloadVersion: String?
    public let requestedCapabilities: [Capability]
    public let components: [String]
}

public struct RealmDiscoveryAssuranceDetail: Codable, Sendable {
    public let reviewId: UUID
    public let evidence: RealmDiscoveryAssuranceEvidence

    public init(reviewId: UUID, evidence: RealmDiscoveryAssuranceEvidence) {
        self.reviewId = reviewId
        self.evidence = evidence
    }
}
