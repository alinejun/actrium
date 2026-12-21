import React from 'react';
import { afterEach, expect, jest, mock, test } from 'bun:test';
import type { DiscoveryProgressEvent } from './ActrDiscoveryPage';
import type {
  AssuranceBridge, AssuranceReview, AssuranceScope, AssuranceStatus,
} from './discovery-assurance';
import type { DiscoverySnapshot } from './discovery-graph';

type TestNode = {
  type: unknown;
  findAll(predicate: (node: TestNode) => boolean): TestNode[];
  children: (string | TestNode)[];
  findAllByType(type: string): TestNode[];
  props: {
    testID?: string;
    accessibilityLabel?: string;
    width?: number;
    height?: number;
    pointerEvents?: string;
    strokeDasharray?: number[];
    accessibilityRole?: string;
    style?: { backgroundColor?: string; left?: number; top?: number };
    onPress?: (event?: { nativeEvent: { locationX: number; locationY: number } }) => void | Promise<void>;
    onLayout?: (event: { nativeEvent: { layout: { width: number; height: number } } }) => void;
  };
};
type TestScreen = { root: TestNode; unmount(): void };
const { act, create } = require('react-test-renderer') as {
  act(run: () => void | Promise<void>): Promise<void>;
  create(element: React.ReactElement): TestScreen;
};

const sources = [
  { tabId: 'app-tab-a', bindingId: 'binding-a', title: 'First app', realm: 'first@localhost' },
  { tabId: 'app-tab-b', bindingId: 'binding-b', title: 'Second app', realm: 'second@localhost' },
];
let query: AssuranceBridge['getApplicationAssurance'];
let detail: AssuranceBridge['queryActrAssuranceDetail'];
let queryCount = 0;
let downstream: string[] | undefined;
const bridge = {
  listDiscoveryTabs: async () => sources,
  discover: async (_tab: string, sourceTabId: string, _binding: string, request: number): Promise<DiscoverySnapshot> => ({
    discoveryId: 'discovery-' + request,
    realm: sources.find(source => source.tabId === sourceTabId)!.realm,
    app: { displayName: 'Echo Chat', providerId: 'provider.example', profileSequence: '42' },
    frontPackage: 'a',
    primaryPackage: 'b',
    connection: { frontId: 'front-' + sourceTabId, serviceId: 'service-' + sourceTabId, kind: 'attach' },
    packages: [
      { reference: 'a', actrType: 'Front', dependencies: [{ alias: 'service', targetPackage: 'b' }] },
      { reference: 'b', actrType: 'Echo', dependencies: downstream ? [{ alias: 'worker', targetPackage: 'c' }] : [] },
      ...(downstream ? [{ reference: 'c', actrType: 'Worker', dependencies: [] }] : []),
    ],
    instances: [
      { actrType: 'Front', actrIds: [], limitReached: false },
      { actrType: 'Echo', actrIds: [], limitReached: false },
      ...(downstream ? [{ actrType: 'Worker', actrIds: downstream, limitReached: false }] : []),
    ],
  }),
  getApplicationAssurance: (scope: AssuranceScope) => {
    queryCount += 1;
    return query(scope);
  },
  queryActrAssuranceDetail: (input: Parameters<typeof detail>[0]) => detail(input),
};

const reactEnvironment = globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT?: boolean };
reactEnvironment.IS_REACT_ACT_ENVIRONMENT = true;
mock.module('react-native-svg', () => ({ default: 'Svg', Path: 'Path' }));
// The macOS renderer process never becomes the active application.
mock.module('react-native', () => ({
  Platform: { OS: 'macos' },
  AppState: { currentState: 'unknown', addEventListener: () => ({ remove() {} }) },
  Animated: {
    Value: class {},
    View: 'AnimatedView',
    timing: () => ({}),
    loop: () => ({ start() {}, stop() {} }),
  },
  NativeModules: { RealmService: bridge },
  NativeEventEmitter: class {
    addListener() { return { remove() {} }; }
  },
  StyleSheet: { create: <T,>(value: T) => value },
  View: 'View',
  Text: 'Text',
  ScrollView: 'ScrollView',
  Pressable: 'Pressable',
}));
const { discoveredPackages, summarizeDiscovery, topologyLayout, edgeSegments, linksAt } = await import('./discovery-graph');
// Capture the original components before mocking. The page can keep these
// wrappers for its whole lifetime, even when imports are bound only once.
const defaultWires = { ...await import('./DiscoveryWires') };
const windowsWires = await import('./DiscoveryWires.windows');
let activeWires: typeof defaultWires | typeof windowsWires = defaultWires;
mock.module('./DiscoveryWires', () => ({
  EdgeStroke: (props: Parameters<typeof defaultWires.EdgeStroke>[0]) => <activeWires.EdgeStroke {...props} />,
  EdgeOverlay: (props: Parameters<typeof defaultWires.EdgeOverlay>[0]) => <activeWires.EdgeOverlay {...props} />,
}));
const { ActrDiscoveryPage } = await import('./ActrDiscoveryPage');

let screen: TestScreen | undefined;
function texts(node = screen!.root) {
  return node.findAllByType('Text').map(text => text.children.join(''));
}

const line = (id: string) => screen!.root.findAllByType('View')
  .find(node => node.props.testID === id)?.props.style?.backgroundColor;

const red = '#ff837a';
const yellow = '#ffd36c';
const light = '#adf2b9';
const deep = '#17ad70';
const node = (id: string) => line('status-' + id);
const front = 'front-app-tab-a';
const service = 'service-app-tab-a';
const appColor = () => line('application-status');
const button = (id: string) => screen!.root.findAllByType('Pressable').find(n => n.props.testID === id);
async function tap(id: string) {
  const target = button(id);
  expect(target?.props.onPress).toBeFunction();
  await act(async () => target!.props.onPress!());
}

async function show(queryFn: AssuranceBridge['getApplicationAssurance']) {
  query = queryFn;
  queryCount = 0;
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" />);
  });
}

async function press(label: string) {
  const button = screen!.root.findAllByType('Pressable').find(node => texts(node).includes(label));
  expect(button?.props.onPress).toBeFunction();
  await act(async () => button!.props.onPress!());
}

afterEach(async () => {
  try {
    if (screen) await act(async () => screen?.unmount());
  } finally {
    activeWires = defaultWires;
    screen = undefined;
    downstream = undefined;
    jest.useRealTimers();
  }
});

function review(scope: AssuranceScope, status: AssuranceStatus, ttl = 5_000): AssuranceReview {
  const validUntilMs = Date.now() + ttl;
  return {
    source: scope,
    reviewId: 'review-' + scope.discoveryId,
    application: { status, validUntilMs },
    rows: [{
      actrId: 'front-' + scope.sourceTabId,
      status,
      validUntilMs,
      stateDigestHex: 'current-digest',
      findings: status === 'UNCONTROLLED'
        ? [{ code: 'POSSIBLE_EGRESS', capabilityId: 'net.https', result: 'UNCONTROLLED' }]
        : [],
    }],
  };
}

test('discovery uses application terminology without changing the underlying identifier', async () => {
  await show(async scope => graphReview(scope, []));
  expect(texts()).toContain('Choose an application tab');
  expect(texts()).toContain('first@localhost');
  await press('First app');
  await tap('inspect-app');
  expect(texts()).toContain('Application ID');
  expect(texts()).toContain('first@localhost');
  expect(texts().some(label => /\bRealm\b/i.test(label))).toBe(false);
  await press('Application Tabs');
  expect(texts()).toContain('Choose an application tab');
});

test('the empty discovery page explains how to open an application', async () => {
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{ ...bridge, listDiscoveryTabs: async () => [] }} />);
  });
  expect(texts()).toContain('Open an application in a tab to discover its ACTRs.');
});

test('an independent macOS renderer can discover an application without a Verifier', async () => {
  await show(async scope => ({
    ...review(scope, 'UNKNOWN'),
    rows: [],
    application: { status: 'UNKNOWN', unavailableCode: 'VERIFIER_NOT_CONFIGURED' },
  }));
  await press('First app');
  expect(appColor()).toBe(yellow);
  expect(node(front)).toBe(yellow);
  expect(node(service)).toBe(yellow);
  expect(texts()).not.toContain('Verifier application assurance');
  await tap('inspect-app');
  expect(texts()).toContain('This application has no Verifier to check package permissions.');
  await tap('edge-a-b');
  expect(texts()).toContain('Attach');
  expect(queryCount).toBe(1);
});

test('the Windows bridge supplies the whole graph and distinguishes the RPC connection from candidate instances', async () => {
  downstream = ['worker-one', 'worker-two'];
  let progress: ((event: DiscoveryProgressEvent) => void) | undefined;
  let finish: (() => void) | undefined;
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      listDiscoveryTabs: async () => [sources[0]],
      subscribeToProgress: listener => {
        progress = listener;
        return { remove() { progress = undefined; } };
      },
      discover: async (tabId, sourceTabId, bindingId, requestId) => {
        const snapshot = await bridge.discover(tabId, sourceTabId, bindingId, requestId);
        if (!snapshot.connection) throw new Error('The fixture requires a verified connection.');
        const connection = { ...snapshot.connection, kind: 'rpc' as const };
        progress?.({ requestId, update: {
          kind: 'profile', snapshot: { ...snapshot, discoveryId: undefined, connection: undefined, instances: [] },
        } });
        progress?.({ requestId, update: { kind: 'connected', connection } });
        for (const instances of snapshot.instances) {
          progress?.({ requestId, update: { kind: 'instances', instances } });
        }
        await new Promise<void>(resolve => { finish = resolve; });
        return { ...snapshot, connection };
      },
      getApplicationAssurance: async scope => ({
        ...review(scope, 'PRECHECK_CONTROLLED'),
        application: { status: 'UNKNOWN', unavailableCode: 'MEMBERS_UNCONFIRMED' },
      }),
    }} />);
  });
  await press('First app');
  expect(node('worker-one')).toBe(yellow);
  expect(node('worker-two')).toBe(yellow);
  expect(texts()).not.toContain('worker-one');
  await tap('edge-a-b');
  expect(texts()).toContain('RPC');
  await act(async () => finish?.());
  await tap('node-worker-two');
  expect(texts()).toContain('Discovered by type');
  await tap('inspect-app');
  expect(texts()).toContain('1/3 packages covered · 1/4 instances with signed conclusions');
  expect(texts()).toContain('Verifier application assurance');
  expect(texts()).toContain('Application members are unconfirmed');
});

test('a late round from another source cannot color the current nodes', async () => {
  let resolveOld!: () => void;
  await show(scope => {
    if (scope.sourceTabId === 'app-tab-a') {
      return new Promise(resolve => {
        resolveOld = () => resolve(review(scope, 'PRECHECK_CONTROLLED'));
      });
    }
    return Promise.resolve(review(scope, 'UNCONTROLLED'));
  });
  await press('First app');
  await press('Application Tabs');
  await press('Second app');
  await act(async () => resolveOld());
  expect(node('front-app-tab-b')).toBe(red);
  await tap('node-front-app-tab-b');
  expect(texts().filter(label => label === 'Uncontrolled')).toHaveLength(2);
});

test('expiry retracts color and closes open node details', async () => {
  jest.useFakeTimers();
  await show(async scope => review(scope, 'PRECHECK_CONTROLLED', 1_000));
  await press('First app');
  await tap('node-' + front);
  expect(texts()).toContain('Node details');
  await act(async () => {
    jest.advanceTimersByTime(1_000);
  });
  expect(line('detail-status')).toBeUndefined();
  expect(texts()).not.toContain('Node details');
  expect(node(front)).toBe(yellow);
  await tap('node-' + front);
  expect(texts()).toContain('The signed conclusion has expired');
});

test('signed findings stay visible after raw evidence is denied', async () => {
  detail = async () => {
    throw Object.assign(new Error('Denied'), { code: 'PERMISSION_DENIED' });
  };
  await show(async scope => review(scope, 'UNCONTROLLED'));
  await press('First app');
  await tap('node-' + front);
  await press('Show evidence');
  expect(texts()).toContain('Capability may send data outside the Actr system · net.https');
  expect(texts()).toContain('You do not have access to this evidence');
});

test('a reconnection invalidates colors and details on the next poll', async () => {
  jest.useFakeTimers();
  await show(async scope => {
    if (queryCount === 1) return review(scope, 'PRECHECK_CONTROLLED', 20_000);
    throw Object.assign(new Error('Reconnected'), { code: 'discovery_service_changed' });
  });
  await press('First app');
  await tap('node-' + front);
  expect(texts()).toContain('Node details');
  await act(async () => {
    jest.advanceTimersByTime(10_000);
  });
  expect(queryCount).toBe(2);
  expect(line('detail-status')).toBeUndefined();
  expect(texts()).not.toContain('Node details');
  expect(appColor()).toBe(yellow);
  await tap('inspect-app');
  expect(texts()).toContain('The Service connection changed. Refresh the graph.');
});

test('distinguishes Controlled from Precheck Controlled and explains missing Host evidence', async () => {
  await show(async scope => {
    const validUntilMs = Date.now() + 5_000;
    return {
      source: scope,
      reviewId: 'review-' + scope.discoveryId,
      application: { status: 'PRECHECK_CONTROLLED', validUntilMs },
      rows: [
        {
          actrId: 'front-' + scope.sourceTabId,
          status: 'PRECHECK_CONTROLLED',
          validUntilMs,
          stateDigestHex: 'front-digest',
          findings: [{ code: 'UNVERIFIED_HOST_EVIDENCE', result: 'PRECHECK_CONTROLLED' }],
        },
        {
          actrId: 'service-' + scope.sourceTabId,
          status: 'CONTROLLED',
          validUntilMs,
          stateDigestHex: 'service-digest',
          findings: [],
        },
      ],
    };
  });
  await press('First app');
  expect(node(front)).toBe(light);
  expect(node(service)).toBe(deep);
  expect(appColor()).toBe(light);
  await tap('node-' + front);
  expect(texts()).toContain('Package declarations passed precheck; Host runtime was not independently verified');
});

test('renders a complete local precheck while the Verifier leaves membership unconfirmed', async () => {
  let round = 0;
  await show(async scope => {
    round += 1;
    if (round === 2) {
      throw Object.assign(new Error('Reconnected'), { code: 'discovery_service_changed' });
    }
    const validUntilMs = Date.now() + 5_000;
    return {
      source: scope,
      reviewId: 'review-' + scope.discoveryId,
      application: { status: 'UNKNOWN', unavailableCode: 'MEMBERS_UNCONFIRMED', validUntilMs: null },
      rows: [
        {
          actrId: 'front-' + scope.sourceTabId,
          status: 'CONTROLLED',
          validUntilMs,
          stateDigestHex: 'front-digest',
          findings: [],
        },
        {
          actrId: 'service-' + scope.sourceTabId,
          status: 'PRECHECK_CONTROLLED',
          validUntilMs,
          stateDigestHex: 'service-digest',
          findings: [{ code: 'UNVERIFIED_HOST_EVIDENCE', result: 'PRECHECK_CONTROLLED' }],
        },
      ],
    };
  });
  await press('First app');
  expect(appColor()).toBe(light);
  await tap('inspect-app');
  expect(texts()).toContain('Application members are unconfirmed');
  expect(texts()).toContain('2/2 packages covered · 2/2 instances with signed conclusions');
  expect(texts().filter(label => label === 'Precheck Controlled')).toHaveLength(2);

  // Switching to another source tab invalidates the previous coverage.
  await press('Application Tabs');
  await press('Second app');
  expect(texts()).not.toContain('2/2 packages covered · 2/2 instances with signed conclusions');
  expect(appColor()).toBe(yellow);
  await tap('inspect-app');
  expect(texts()).toContain('The Service connection changed. Refresh the graph.');
});

function graphReview(scope: AssuranceScope, nodes: [string, AssuranceStatus][]): AssuranceReview {
  const result = review(scope, 'PRECHECK_CONTROLLED');
  return {
    ...result,
    application: { status: 'UNKNOWN', unavailableCode: 'MEMBERS_UNCONFIRMED' },
    rows: [
      ['front-' + scope.sourceTabId, 'PRECHECK_CONTROLLED'],
      ['service-' + scope.sourceTabId, 'PRECHECK_CONTROLLED'],
      ...nodes,
    ].map(([actrId, status]) => ({
      actrId,
      status: status as AssuranceStatus,
      stateDigestHex: 'digest-' + actrId,
      validUntilMs: Date.now() + 5_000,
      findings: status === 'UNCONTROLLED'
        ? [{ code: 'POSSIBLE_EGRESS', capabilityId: 'net.https', result: 'UNCONTROLLED' }]
        : [],
    })),
  };
}

test('topology refresh keeps both inactive replicas inspectable and excludes them from status', async () => {
  downstream = ['worker-one', 'worker-two'];
  let notify: ((event: DiscoveryProgressEvent) => void) | undefined;
  let rounds = 0;
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      ...bridge,
      subscribeToProgress(listener) { notify = listener; return { remove() { notify = undefined; } }; },
      discover: async (...args) => {
        const snapshot = await bridge.discover(...args);
        for (const p of snapshot.packages) p.actrType = 'example.com/' + p.actrType + '@2.0.0';
        for (const row of snapshot.instances) row.actrType = 'example.com/' + row.actrType + '@2.0.0';
        snapshot.activeEdges = [['example.com/Front', 'example.com/Echo']];
        if (++rounds === 1) snapshot.activeEdges.push(['example.com/Echo', 'example.com/Worker']);
        return snapshot;
      },
      getApplicationAssurance: async scope => graphReview(scope, [
        ['worker-one', 'UNCONTROLLED'], ['worker-two', 'PRECHECK_CONTROLLED'],
      ]),
    }} />);
  });
  await press('First app');
  expect(appColor()).toBe(red);
  await act(async () => { notify?.({ topologyChanged: 'binding-b' }); });
  expect(rounds).toBe(1);
  await act(async () => { notify?.({ topologyChanged: 'binding-a' }); });
  expect(rounds).toBe(2);
  expect(appColor()).toBe(light);
  expect(node('worker-one')).toBe(red);
  expect(node('worker-two')).toBe(light);
  expect(texts().filter(text => text.startsWith('Inactive · Worker'))).toHaveLength(2);
  expect(button('edge-b-c-0-1')).toBeDefined();
  await tap('edge-b-c');
  expect(texts()).toContain('Inactive');
  await tap('inspect-app');
  expect(texts()).toContain('2/2 packages covered · 2/2 instances with signed conclusions');
});

test('a red transitive node colors the application and links to its signed finding', async () => {
  downstream = ['worker-one'];
  await show(async scope => graphReview(scope, [['worker-one', 'UNCONTROLLED']]));
  await press('First app');
  expect(appColor()).toBe(red);
  expect(node('worker-one')).toBe(red);
  await tap('inspect-app');
  expect(texts()).toContain('3/3 packages covered · 3/3 instances with signed conclusions');
  await press('View finding · c · worker-one');
  expect(texts()).toContain('Capability may send data outside the Actr system · net.https');
});

test('an undiscovered package stays in the graph and leaves the application pending', async () => {
  downstream = [];
  await show(async scope => graphReview(scope, []));
  await press('First app');
  expect(texts()).toContain('Worker');
  expect(appColor()).toBe(yellow);
  expect(node('missing-c')).toBe(yellow);
  await tap('node-missing-c');
  expect(texts()).toContain('No instances discovered');
  await tap('inspect-app');
  expect(texts()).toContain('2/3 packages covered · 2/2 instances with signed conclusions');
  expect(texts().filter(label => label === 'Unknown').length).toBeGreaterThan(1);
  expect(node(front)).toBe(light);
  expect(node(service)).toBe(light);
});

test('two instances of the same package have distinct IDs and either can color the application', async () => {
  downstream = ['worker-one', 'worker-two', 'worker-two'];
  await show(async scope => graphReview(scope, [['worker-one', 'PRECHECK_CONTROLLED'], ['worker-two', 'UNCONTROLLED']]));
  await press('First app');
  expect(node('worker-one')).toBe(light);
  expect(node('worker-two')).toBe(red);
  expect(texts()).toContain('Worker · 1');
  expect(texts()).toContain('Worker · 2');
  expect(appColor()).toBe(red);
  await tap('inspect-app');
  expect(texts()).toContain('3/3 packages covered · 4/4 instances with signed conclusions');
  await tap('node-worker-two');
  expect(texts()).toContain('worker-two');
  expect(texts()).toContain('Capability may send data outside the Actr system · net.https');
});

test('a red unpinned candidate, expired claim, or limited lookup cannot count as complete', async () => {
  downstream = ['worker-one'];
  const scope = { tabId: 'system', sourceTabId: 'app-tab-a', sourceBindingId: 'binding-a', discoveryId: 'discovery-1' };
  const snapshot = await bridge.discover('system', 'app-tab-a', 'binding-a', 1);
  const packages = discoveredPackages(snapshot);
  const result = graphReview(scope, [['worker-one', 'UNCONTROLLED']]);
  const now = Date.now();
  expect(summarizeDiscovery(packages, result.rows, now).health.status).toBe('UNCONTROLLED');
  result.rows[2].findings.push({ code: 'UNVERIFIED_PACKAGE_ARTIFACT', result: 'UNKNOWN' });
  expect(summarizeDiscovery(packages, result.rows, now).health.status).toBe('UNKNOWN');
  result.rows[2].findings.length = 0;
  result.rows[2].status = 'PRECHECK_CONTROLLED';
  expect(summarizeDiscovery(packages, result.rows, now).health.status).toBe('PRECHECK_CONTROLLED');
  snapshot.instances[2].limitReached = true;
  expect(summarizeDiscovery(discoveredPackages(snapshot), result.rows, now).health.status).toBe('UNKNOWN');
  snapshot.instances[2].limitReached = false;
  expect(summarizeDiscovery(packages, result.rows, now + 5_000).health.status).toBe('UNKNOWN');
});

test('precheck and connection have independent colors and inspectable targets', async () => {
  downstream = ['worker-one'];
  await show(async scope => graphReview(scope, [['worker-one', 'UNCONTROLLED']]));
  await press('First app');
  expect(node(front)).toBe(light);
  expect(node('worker-one')).toBe(red);
  await tap('edge-a-b');
  expect(texts()).toContain(front);
  expect(texts()).toContain(service);
  expect(texts()).toContain('Attach');
  await tap('edge-b-c');
  expect(texts()).toContain('b → c');
  expect(texts()).toContain('Declared by the Application Profile. No live connection has been confirmed.');
  await tap('node-worker-one');
  expect(texts()).toContain('worker-one');
  await press('Raw JSON');
  expect(texts().some(text => text.includes('"kind": "attach"'))).toBe(true);
  await press('Application Tabs');
  await press('Second app');
  expect(texts()).not.toContain(front);
  expect(texts()).not.toContain('worker-one');
});

test('a profile without a connection keeps cycles and never authenticates candidates', async () => {
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      listDiscoveryTabs: bridge.listDiscoveryTabs,
      discover: async (...args) => {
        const snapshot = await bridge.discover(...args);
        snapshot.packages[1].dependencies.push({ alias: 'back', targetPackage: 'a' });
        snapshot.instances[1].actrIds.push('candidate');
        return { ...snapshot, connection: undefined, discoveryId: undefined };
      },
    }} />);
  });
  await press('First app');
  await tap('node-candidate');
  expect(texts()).toContain('Discovered by type');
  await tap('edge-b-a');
  expect(texts()).toContain('b → a');
  expect(texts()).toContain('back');
  expect(texts()).not.toContain('Authenticated channel');
  await tap('node-candidate');
  expect(texts()).toContain('Primary Service');
  await tap('inspect-app');
  expect(texts()).toContain('Application details');
});

test('unconfirmed package membership stays unknown and refresh closes inspection', async () => {
  downstream = ['worker'];
  await show(async scope => {
    const result = graphReview(scope, [['worker', 'PRECHECK_CONTROLLED']]);
    result.rows[2].findings.push({ code: 'UNVERIFIED_PACKAGE_ARTIFACT', result: 'UNKNOWN' });
    return result;
  });
  await press('First app');
  expect(node('worker')).toBe(yellow);
  expect(appColor()).toBe(yellow);
  await tap('edge-a-b');
  await press('Raw JSON');
  await press('Refresh');
  expect(texts()).not.toContain('Hide JSON');
  expect(texts()).not.toContain(front);
});

test('discovery progress and lookup failure never imply an RPC error', async () => {
  let progress: ((event: DiscoveryProgressEvent) => void) | undefined;
  let finish!: () => void;
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      listDiscoveryTabs: bridge.listDiscoveryTabs,
      subscribeToProgress: listener => {
        progress = listener;
        return { remove() { progress = undefined; } };
      },
      discover: async (...args) => {
        const snapshot = await bridge.discover(...args);
        progress?.({ requestId: args[3], update: {
          kind: 'profile', snapshot: { ...snapshot, instances: [], connection: undefined, discoveryId: undefined },
        } });
        await new Promise<void>(resolve => { finish = resolve; });
        snapshot.instances[1].errorMessage = 'Lookup timed out';
        return { ...snapshot, discoveryId: undefined };
      },
    }} />);
  });
  await press('First app');
  expect(node('missing-a')).toBe(yellow);
  await tap('node-missing-a');
  expect(texts()).toContain('Discovering instances…');
  await act(async () => finish());
  expect(appColor()).toBe(yellow);
  await tap('node-' + service);
  expect(texts()).toContain('Lookup timed out');
  expect(texts()).toContain('Authenticated endpoint');
});

test('a missing Verifier does not imply that a channel was authenticated', async () => {
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      ...bridge,
      discover: async (...args) => ({ ...await bridge.discover(...args), connection: undefined }),
      getApplicationAssurance: async () => { throw Object.assign(new Error(), { code: 'VERIFIER_NOT_CONFIGURED' }); },
    }} />);
  });
  await press('First app');
  expect(appColor()).toBe(yellow);
  await tap('inspect-app');
  expect(texts()).toContain('This application has no Verifier to check package permissions.');
  await tap('edge-a-b');
  expect(texts()).not.toContain('Authenticated channel');
});

test('the outer view shows only names, colors and controls, with metadata in the drawer', async () => {
  await show(async scope => graphReview(scope, []));
  await press('First app');
  expect(texts()).toContain('Echo Chat');
  for (const field of [front, service, 'first@localhost', 'provider.example', 'Raw JSON', 'Application details']) {
    expect(texts()).not.toContain(field);
  }
  await tap('inspect-app');
  expect(texts()).toContain('first@localhost');
  expect(texts()).toContain('provider.example');
  expect(texts()).toContain('42');
  await press('Close');
  expect(texts()).not.toContain('Application details');
  await press('−');
  await press('Fit');
  await press('+');
  expect(appColor()).toBe(light);
});

test('the legend and accessible names follow the four protocol results', async () => {
  await show(async scope => graphReview(scope, []));
  await press('First app');
  const keys = screen!.root.findAllByType('View').filter(view => view.props.testID?.startsWith('key-'));
  expect(keys.map(({ props }) => [props.testID, props.accessibilityLabel, props.style?.backgroundColor])).toEqual([
    ['key-CONTROLLED', 'Controlled', deep],
    ['key-PRECHECK_CONTROLLED', 'Precheck Controlled', light],
    ['key-UNKNOWN', 'Unknown', yellow],
    ['key-UNCONTROLLED', 'Uncontrolled', red],
  ]);
  for (const key of keys) expect(texts()).toContain(key.props.accessibilityLabel!);
});

test('signed unknown findings keep their reason and cannot mask an uncontrolled node', async () => {
  downstream = ['worker'];
  let risk = false;
  await show(async scope => {
    const result = graphReview(scope, [['worker', risk ? 'UNCONTROLLED' : 'PRECHECK_CONTROLLED']]);
    result.rows[0].status = 'UNKNOWN';
    result.rows[0].findings.push({ code: 'UNCLASSIFIED_CAPABILITY', result: 'UNKNOWN' });
    return result;
  });
  await press('First app');
  expect(node(front)).toBe(yellow);
  expect(appColor()).toBe(yellow);
  await tap('node-' + front);
  expect(texts()).toContain('Capability has no classification');
  expect(texts()).not.toContain('Application members are unconfirmed');
  await press('Close');
  risk = true;
  await press('Refresh');
  expect(appColor()).toBe(red);
});

test('an unsupported bridge status cannot produce a controlled summary', async () => {
  await show(async scope => {
    const result = graphReview(scope, []);
    result.rows[0].status = 'UNRECOGNIZED' as AssuranceStatus;
    return result;
  });
  await press('First app');
  expect(node(front)).toBe(yellow);
  expect(appColor()).toBe(yellow);
  await tap('node-' + front);
  expect(texts()).toContain('The signed conclusion could not be verified');
});

test('native conclusions are yellow, while all verified nodes give a dark green summary', async () => {
  let native = true;
  await show(async scope => {
    const result = graphReview(scope, []);
    result.rows[0].status = 'CONTROLLED';
    result.rows[1].status = native ? 'UNKNOWN' : 'CONTROLLED';
    if (native) result.rows[1].findings.push({ code: 'NATIVE_RUNTIME', result: 'UNKNOWN' });
    return result;
  });
  await press('First app');
  expect(node(service)).toBe(yellow);
  expect(appColor()).toBe(yellow);
  await tap('node-' + service);
  expect(texts()).toContain('Native workload');
  await press('Close');
  native = false;
  await press('Refresh');
  expect(appColor()).toBe(deep);
});

test('layers follow dependencies independent of profile order and keep shared and cyclic links', async () => {
  downstream = ['worker'];
  const snapshot = await bridge.discover('system', 'app-tab-a', 'binding-a', 1);
  snapshot.packages.unshift({ reference: 'd', actrType: 'Leaf', dependencies: [{ alias: 'back', targetPackage: 'b' }] });
  snapshot.packages.push({ reference: 'e', actrType: 'Cache', dependencies: [{ alias: 'leaf', targetPackage: 'd' }] });
  snapshot.packages.find(p => p.reference === 'b')!.dependencies.push({ alias: 'cache', targetPackage: 'e' });
  snapshot.packages.find(p => p.reference === 'c')!.dependencies.push({ alias: 'leaf', targetPackage: 'd' });
  const { groups, paths } = topologyLayout(discoveredPackages(snapshot), snapshot.connection);
  const y = (name: string) => groups.find(g => g.item.reference === name)!.y;
  expect(y('a')).toBeLessThan(y('b'));
  expect(y('b')).toBeLessThan(y('c'));
  expect(y('c')).toBe(y('e'));
  expect(y('c')).toBeLessThan(y('d'));
  expect(paths.filter(p => p.link.target === 'd')).toHaveLength(2);
  expect(paths.filter(p => p.link.connected)).toHaveLength(1);
  expect(paths.some(p => p.link.source === 'd' && p.link.target === 'b')).toBe(true);
});

test('raw evidence is requested only on demand and a stale response cannot follow selection', async () => {
  let resolve!: () => void;
  let calls = 0;
  detail = async input => {
    calls++;
    await new Promise<void>(finish => { resolve = finish; });
    return { reviewId: input.reviewId, evidence: {
      actrId: front, stateDigestHex: input.expectedStateDigestHex, verifierUrl: 'https://example.test',
      expiresAtMs: Date.now() + 10_000, workloadProfile: 'keel', findings: [], requestedCapabilities: [], components: [],
    } };
  };
  await show(async scope => graphReview(scope, []));
  await press('First app');
  await tap('node-' + front);
  expect(calls).toBe(0);
  const showButton = screen!.root.findAllByType('Pressable').find(n => texts(n).includes('Show evidence'));
  await act(() => { void showButton!.props.onPress!(); });
  expect(calls).toBe(1);
  await tap('node-' + service);
  await act(async () => resolve());
  expect(texts()).not.toContain('keel');
  expect(texts()).toContain(service);
});

test('a shared type never duplicates an ActrId or replaces its connected package', async () => {
  const snapshot = await bridge.discover('system', 'app-tab-a', 'binding-a', 1);
  snapshot.packages[1].actrType = 'Front';
  snapshot.instances = [{ actrType: 'Front', actrIds: [front, service, 'third'], limitReached: false }];
  const items = discoveredPackages(snapshot);
  expect(items.flatMap(item => item.instances.map(i => i.id))).toEqual([front, service]);
  const summary = summarizeDiscovery(items, [], Date.now());
  expect(summary.shared).toEqual([{ references: ['a', 'b'], ids: ['third'] }]);
  expect(summary.totalInstances).toBe(3);
  expect(items[1].instances[0]).toEqual({ id: service, connected: true });
});

async function showSnapshot(snapshot: DiscoverySnapshot, rows: [string, AssuranceStatus][] = []) {
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      ...bridge, discover: async () => snapshot,
      getApplicationAssurance: async scope => graphReview(scope, rows),
    }} />);
  });
  await press('First app');
}

test('two downstream references share a lookup without claiming candidates in profile order', async () => {
  downstream = ['worker1', 'worker2', 'worker1'];
  const snapshot = await bridge.discover('system', 'app-tab-a', 'binding-a', 1);
  snapshot.packages.push({ ...snapshot.packages[2], reference: 'other' });
  snapshot.packages[1].dependencies.push({ alias: 'other', targetPackage: 'other' });
  const rows: [string, AssuranceStatus][] = [['worker1', 'PRECHECK_CONTROLLED'], ['worker2', 'PRECHECK_CONTROLLED']];
  const review = graphReview({ tabId: 'system', sourceTabId: 'app-tab-a', sourceBindingId: 'binding-a', discoveryId: '1' }, rows);
  for (const packages of [snapshot.packages, [...snapshot.packages].reverse()]) {
    const items = discoveredPackages({ ...snapshot, packages });
    const summary = summarizeDiscovery(items, review.rows, Date.now());
    expect(summary.totalInstances).toBe(4);
    expect(summary.currentConclusions).toBe(4);
    expect(summary.coveredPackages).toBe(2);
    expect(summary.health.status).toBe('UNKNOWN');
    expect(summary.shared).toEqual([{ references: ['c', 'other'], ids: ['worker1', 'worker2'] }]);
    for (const item of items.slice(2)) {
      expect(item.shared).toBe(summary.shared[0]);
      expect(item.instances).toHaveLength(0);
    }
  }
  await showSnapshot(snapshot, rows);
  expect(appColor()).toBe(yellow);
  expect(screen!.root.findAllByType('Pressable').filter(n => n.props.testID === 'node-worker1')).toHaveLength(1);
  for (const reference of ['c', 'other']) {
    await tap('node-missing-' + reference);
    expect(texts()).toContain('Shared candidates · membership unconfirmed');
    expect(texts()).not.toContain('No instances discovered');
    await press('Shared candidate · worker1');
    expect(texts()).toContain('c, other');
  }
});

async function layeredSnapshot(width: number, replicas: number) {
  const snapshot = await bridge.discover('system', 'app-tab-a', 'binding-a', 1);
  const names = (prefix: string) => Array.from({ length: width }, (_, i) => prefix + i);
  const deps = (prefix: string) => names(prefix).map(alias => ({ alias, targetPackage: alias }));
  snapshot.packages[1].dependencies = deps('P');
  for (const reference of [...names('P'), ...names('W')]) {
    snapshot.packages.push({ reference, actrType: reference, dependencies: reference.startsWith('P') ? deps('W') : [] });
    snapshot.instances.push({ actrType: reference, limitReached: false,
      actrIds: Array.from({ length: replicas }, (_, i) => reference + '-' + i) });
  }
  return snapshot;
}

test('Windows paints the overlay after both hit areas without drawing native borders', async () => {
  activeWires = windowsWires;
  await showSnapshot(await bridge.discover('system', 'app-tab-a', 'binding-a', 1));
  const layers = screen!.root.findAll(n => n.type === 'Svg' ||
    (n.type === 'Pressable' && n.props.accessibilityLabel === 'Authenticated connection'));
  expect(layers.map(n => n.type)).toEqual(['Pressable', 'Pressable', 'Svg', 'Svg']);
  for (const hit of layers.slice(0, 2)) {
    const strokes = hit.findAll(n => n.type === windowsWires.EdgeStroke);
    expect(strokes).toHaveLength(1);
    expect(strokes[0].children).toHaveLength(0);
  }
  expect(layers[2].findAllByType('Path')[0].props).toMatchObject({ fill: 'none' });
  await tap('edge-a-b');
  expect(texts()).toContain('Attach');
});

test('the default renderer keeps native borders, arrows and both hit areas', async () => {
  await showSnapshot(await bridge.discover('system', 'app-tab-a', 'binding-a', 1));
  expect(screen!.root.findAllByType('Svg')).toHaveLength(0);
  expect(button('edge-a-b')!.findAllByType('View')).toHaveLength(2);
  const hits = screen!.root.findAllByType('Pressable').filter(n =>
    n.props.accessibilityLabel === 'Authenticated connection');
  expect(hits).toHaveLength(2);
  const arrows = screen!.root.findAllByType('View').flatMap(({ props: { style } }) =>
    Array.isArray(style) && style[0]?.borderTopWidth === 7 ? [style[1]] : []);
  expect(arrows).toEqual([{ left: 96, top: 165 }]);
  await tap('edge-a-b');
  expect(texts()).toContain('Attach');
});

async function drawWindows(snapshot: DiscoverySnapshot, zoom: number) {
  const graph = topologyLayout(discoveredPackages(snapshot), snapshot.connection);
  const segments = edgeSegments(graph.paths, zoom);
  await act(() => { screen = create(<windowsWires.EdgeOverlay segments={segments} />); });
  return screen!.root.findAllByType('Svg');
}

test('Windows joins aligned strokes and draws one centered arrow per target', async () => {
  downstream = [];
  const snapshot = await bridge.discover('system', 'app-tab-a', 'binding-a', 1);
  const surfaces = await drawWindows(snapshot, 0.8);
  expect(surfaces).toHaveLength(4);
  const strokes = surfaces.filter(n => n.props.width === 2);
  expect(strokes).toHaveLength(2);
  expect(strokes.map(n => n.findAllByType('Path')[0].props.strokeDasharray)).toEqual([undefined, [4, 4]]);
  const arrows = surfaces.filter(n => n.props.width === 12);
  expect(arrows).toHaveLength(2);
  expect(arrows[0].props.style).toMatchObject({ left: 101 * 0.8 - 6, top: 172 * 0.8 - 9 });
  expect(arrows[0].findAllByType('Path')[0].props).toMatchObject({ d: 'M6 9 L0 0 H12 Z', fill: '#95a8c7' });
});

test('Windows bounds native surfaces and shares overlapping wires on a large graph', async () => {
  const surfaces = await drawWindows(await layeredSnapshot(10, 32), 1.8);
  expect(surfaces.length).toBeLessThan(320);
  expect(surfaces.filter(n => n.props.width === 12 && n.props.height === 9)).toHaveLength(21);
  for (const { props } of surfaces) {
    expect(Math.max(props.width!, props.height!)).toBeLessThanOrEqual(1024);
    expect(props.pointerEvents).toBe('none');
  }
  const horizontal = surfaces.filter(n => n.props.height === 2);
  // The ten groups in each row span nine gaps between group centers.
  const span = 9 * (32 * (186 + 16) + 24) * 1.8;
  const rows = new Set(horizontal.map(n => n.props.style!.top));
  expect(rows.size).toBe(2);
  for (const top of rows) {
    const row = horizontal.filter(n => n.props.style!.top === top);
    expect(row.reduce((sum, n) => sum + n.props.width!, 0)).toBe(Math.ceil(span));
    for (const [index, tile] of row.entries()) {
      expect(tile.props.style!.left).toBeCloseTo(row[0].props.style!.left! + index * 1024);
    }
  }
});

test('long dashed segments have bounded drawing cost on a 10 by 10 graph with 32 replicas per package', async () => {
  const snapshot = await layeredSnapshot(10, 32);
  const graph = topologyLayout(discoveredPackages(snapshot), snapshot.connection);
  expect(graph.paths).toHaveLength(111);
  const segments = edgeSegments(graph.paths, 0.65);
  expect(segments.some(s => s.rect.width > 30_000)).toBe(true);
  await showSnapshot(snapshot);
  const canvas = screen!.root.findAllByType('View').find(n => n.props.testID === 'discovery-topology')!;
  await act(() => canvas.props.onLayout!({ nativeEvent: { layout: { width: 960, height: 720 } } }));
  const strokes = screen!.root.findAllByType('View').length;
  // Two stroke views per segment, one arrow per path, plus cards, groups and controls.
  expect(strokes).toBeLessThanOrEqual(2 * segments.length + graph.paths.length + 642 + 64);
});

test('overlapping hit rectangles expose every dependency, including a fully occluded edge', async () => {
  const snapshot = await layeredSnapshot(2, 1);
  const graph = topologyLayout(discoveredPackages(snapshot), snapshot.connection);
  for (const zoom of [0.65, 1, 1.8]) {
    const segments = edgeSegments(graph.paths, zoom);
    for (const { link, rect } of segments.filter(s => s.last && s.link.source.startsWith('P'))) {
      const hits = linksAt(segments, { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 });
      expect(hits).toHaveLength(2);
      expect(hits).toContainEqual({ kind: 'Link', source: link.source, target: link.target });
    }
  }
  await showSnapshot(snapshot);
  const segments = edgeSegments(graph.paths, 1);
  const obscured = segments.find(s => s.last && s.link.source === 'P0' && s.link.target === 'W0')!;
  const x = obscured.rect.left + 10, y = obscured.rect.top + 19;
  // Simulate native z-order: dispatch to the last rectangle covering the pointer.
  const top = [...segments].reverse().find(({ rect }) => x >= rect.left && x <= rect.left + rect.width
    && y >= rect.top && y <= rect.top + rect.height)!;
  expect(top.link.source).toBe('P1');
  const onPress = button('edge-' + top.link.source + '-' + top.link.target)!.props.onPress!;
  await act(() => { onPress({ nativeEvent: { locationX: x - top.rect.left, locationY: y - top.rect.top } }); });
  expect(texts()).toContain('Choose a connection');
  await press('P0 → W0');
  expect(texts()).toContain('P0 → W0');
  expect(texts()).not.toContain('Choose a connection');
});

test('an open dependency inspector follows authentication during discovery', async () => {
  let publish!: (event: DiscoveryProgressEvent) => void;
  let finish!: () => void;
  await act(async () => {
    screen = create(<ActrDiscoveryPage tabId="system" bridge={{
      ...bridge, subscribeToProgress: listener => { publish = listener; return { remove() {} }; },
      discover: async (...args) => {
        const snapshot = await bridge.discover(...args);
        publish({ requestId: args[3], update: { kind: 'profile', snapshot: {
          ...snapshot, discoveryId: undefined, connection: undefined, instances: [],
        } } });
        await new Promise<void>(resolve => { finish = resolve; });
        return snapshot;
      },
      getApplicationAssurance: async scope => graphReview(scope, []),
    }} />);
  });
  await press('First app');
  await tap('edge-a-b');
  expect(texts().some(text => text.includes('No live connection'))).toBe(true);
  await act(async () => finish());
  expect(texts()).toContain('Attach');
  expect(texts()).toContain(front);
  expect(texts()).toContain(service);
  expect(texts().some(text => text.includes('No live connection'))).toBe(false);
});

function polledReview(scope: AssuranceScope) {
  return { ...review(scope, 'PRECHECK_CONTROLLED', 40_000), reviewId: 'round-' + queryCount };
}

const validEvidence: typeof detail = async input => ({
  reviewId: input.reviewId,
  evidence: { actrId: input.actrId, stateDigestHex: input.expectedStateDigestHex,
    verifierUrl: 'https://example.test', expiresAtMs: Date.now() + 30_000,
    workloadProfile: 'keel', findings: [], requestedCapabilities: [], components: [] },
});

test('accepted evidence survives new review IDs but expires at its own deadline', async () => {
  jest.useFakeTimers();
  detail = validEvidence;
  await show(async scope => polledReview(scope));
  await press('First app');
  await tap('node-' + front);
  await press('Show evidence');
  for (const count of [2, 3]) {
    await act(async () => { jest.advanceTimersByTime(10_000); });
    expect(queryCount).toBe(count);
    expect(texts()).toContain('keel');
    expect(texts()).not.toContain('Show evidence');
  }
  await act(async () => { jest.advanceTimersByTime(10_000); });
  expect(texts()).not.toContain('keel');
  expect(texts()).toContain('Show evidence');
});

test('a late evidence response from a prior review cannot replace a newer request', async () => {
  jest.useFakeTimers();
  let release!: () => void;
  detail = async input => {
    if (input.reviewId === 'round-1') await new Promise<void>(resolve => { release = resolve; });
    const result = await validEvidence(input);
    result.evidence.workloadProfile = input.reviewId;
    return result;
  };
  await show(async scope => polledReview(scope));
  await press('First app');
  await tap('node-' + front);
  const first = screen!.root.findAllByType('Pressable').find(n => texts(n).includes('Show evidence'))!;
  await act(() => { void first.props.onPress!(); });
  await act(async () => { jest.advanceTimersByTime(10_000); });
  await press('Show evidence');
  await act(async () => release());
  expect(texts()).toContain('round-2');
  expect(texts()).not.toContain('round-1');
});

test('a changed digest closes the inspector even with unexpired evidence', async () => {
  jest.useFakeTimers();
  detail = validEvidence;
  await show(async scope => {
    const result = polledReview(scope);
    if (queryCount > 1) result.rows[0].stateDigestHex = 'new-state';
    return result;
  });
  await press('First app');
  await tap('node-' + front);
  await press('Show evidence');
  expect(texts()).toContain('keel');
  await act(async () => { jest.advanceTimersByTime(10_000); });
  expect(texts()).not.toContain('Node details');
  await tap('node-' + front);
  expect(texts()).toContain('Show evidence');
  expect(texts()).not.toContain('keel');
});
