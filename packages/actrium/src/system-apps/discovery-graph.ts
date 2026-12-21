import { effectiveHealth, type AssuranceStatus, type Health, type NodeHealth } from './discovery-assurance';

type ProfilePackage = {
  reference: string;
  actrType: string;
  dependencies: { alias: string; targetPackage: string }[];
};

export type InstanceLookup = {
  actrType: string;
  actrIds: string[];
  limitReached: boolean;
  errorMessage?: string;
};

export type DiscoveryConnection = { frontId: string; serviceId: string; kind: 'attach' | 'rpc' };

export type DiscoverySnapshot = {
  realm: string;
  app?: { displayName?: string; providerId?: string; profileSequence?: string; verifierUrl?: string | null };
  discoveryId?: string;
  frontPackage: string;
  primaryPackage: string;
  packages: ProfilePackage[];
  activeEdges?: [string, string][];
  connection?: DiscoveryConnection;
  instances: InstanceLookup[];
};

type Instance = { id: string; connected: boolean };
type SharedCandidates = { references: string[]; ids: string[] };
export type DiscoveredPackage = ProfilePackage & {
  active: boolean;
  activeTargets?: Set<string>;
  role?: 'Front Actr' | 'Primary Service';
  lookup?: InstanceLookup;
  instances: Instance[];
  shared?: SharedCandidates;
};

export function discoveredPackages(snapshot: DiscoverySnapshot): DiscoveredPackage[] {
  const lookups = new Map(snapshot.instances.map(lookup => [lookup.actrType, lookup]));
  const references = new Map(snapshot.packages.map(item => [item.reference, item]));
  // Only topology uses unversioned identities. Lookup and proof checks stay exact.
  const type = (value: string) => value.split('@')[0];
  const selected = new Map<string, Set<string>>();
  for (const [from, to] of snapshot.activeEdges ?? []) {
    if (!selected.has(from)) selected.set(from, new Set());
    selected.get(from)!.add(to);
  }
  const active = new Set([type(references.get(snapshot.frontPackage)?.actrType ?? '')]);
  for (const from of active) {
    for (const to of selected.get(from) ?? []) active.add(to);
  }
  // Order the selected packages first and keep the remaining signed references,
  // including shared dependencies, disconnected entries, and cycles.
  const ordered = new Set([snapshot.frontPackage, snapshot.primaryPackage, ...references.keys()]);
  // Type lookup cannot distinguish two signed references of the same type.
  // Authenticated endpoints have their own binding and are never candidates.
  const endpoints = new Set([snapshot.connection?.frontId, snapshot.connection?.serviceId]);
  const byType = new Map<string, string[]>();
  for (const item of references.values()) {
    const refs = byType.get(item.actrType) ?? [];
    refs.push(item.reference);
    byType.set(item.actrType, refs);
  }
  const candidates = new Map<string, SharedCandidates>();
  for (const [type, refs] of byType) {
    const ids = [...new Set(lookups.get(type)?.actrIds)].filter(id => !endpoints.has(id));
    candidates.set(type, { references: refs.sort(), ids });
  }
  return Array.from(ordered, reference => {
    const item = references.get(reference)!;
    const lookup = lookups.get(item.actrType);
    const front = reference === snapshot.frontPackage;
    const primary = reference === snapshot.primaryPackage;
    const connectedId = front ? snapshot.connection?.frontId : primary ? snapshot.connection?.serviceId : undefined;
    const matches = candidates.get(item.actrType)!;
    const shared = matches.references.length > 1 && matches.ids.length ? matches : undefined;
    const ids = connectedId ? [connectedId] : [];
    if (!shared) ids.push(...matches.ids);
    return {
      ...item,
      active: !snapshot.activeEdges || active.has(type(item.actrType)),
      activeTargets: snapshot.activeEdges && new Set(item.dependencies.map(dep => dep.targetPackage).filter(target =>
        selected.get(type(item.actrType))?.has(type(references.get(target)?.actrType ?? '')))),
      role: front ? 'Front Actr' : primary ? 'Primary Service' : undefined,
      lookup, shared,
      instances: ids.map(id => ({ id, connected: id === connectedId })),
    };
  });
}

export function summarizeDiscovery(
  packages: DiscoveredPackage[], rows: readonly NodeHealth[], now: number,
) {
  const byId = new Map(rows.map(row => [row.actrId, row]));
  const instances = new Map<string, Health>();
  const uncontrolled: { id: string; packageReference: string }[] = [];
  const activePackages = packages.filter(item => item.active);
  const activeIds = new Set(activePackages.flatMap(item => [
    ...item.instances.map(instance => instance.id), ...item.shared?.ids ?? [],
  ]));
  let currentConclusions = 0;
  let coveredPackages = 0;
  const shared = new Set<SharedCandidates>();
  function record(id: string, requirePackageProof: boolean) {
    const known = instances.get(id);
    if (known) return known;
    const row = byId.get(id);
    const current = row?.stateDigestHex && (row.validUntilMs ?? 0) > now;
    if (current && activeIds.has(id)) currentConclusions += 1;
    const unconfirmed = requirePackageProof && row?.findings.some(finding =>
      finding.code === 'UNVERIFIED_PACKAGE_ARTIFACT' || finding.code === 'NATIVE_RUNTIME',
    );
    const result = effectiveHealth(row, now);
    const health: Health = current && !unconfirmed ? result : {
      status: 'UNKNOWN', unavailableCode: result.unavailableCode
        ?? (current && unconfirmed ? 'PACKAGE_UNCONFIRMED' : undefined),
    };
    instances.set(id, health);
    return health;
  }
  for (const item of packages) {
    if (item.shared) shared.add(item.shared);
    for (const { id, connected } of item.instances) {
      // Authenticated endpoints are bound by the channel. Type-only
      // candidates need package proof to affect the application verdict.
      if (record(id, !connected).status === 'UNCONTROLLED' && item.active) uncontrolled.push({ id, packageReference: item.reference });
    }
    if (item.active && item.lookup && !item.lookup.errorMessage && !item.lookup.limitReached && item.instances.length > 0
      && item.instances.every(({ id }) => instances.get(id)?.status !== 'UNKNOWN')) {
      coveredPackages += 1;
    }
  }
  // Preserve the per-node conclusion for inspection without crediting any
  // particular reference or treating ambiguous candidates as proven members.
  for (const group of shared) {
    for (const id of group.ids) record(id, false);
  }
  const results = Array.from(activeIds, id => instances.get(id)?.status);
  let status: AssuranceStatus = 'UNKNOWN';
  if (uncontrolled.length) status = 'UNCONTROLLED';
  else if (!activePackages.some(item => item.shared) && activePackages.length > 0 && coveredPackages === activePackages.length) {
    status = results.includes('PRECHECK_CONTROLLED') ? 'PRECHECK_CONTROLLED' : 'CONTROLLED';
  }
  return {
    activeIds, instanceHealth: instances, shared: [...shared], health: { status },
    coveredPackages, currentConclusions, totalInstances: activeIds.size, totalPackages: activePackages.length, uncontrolled,
  };
}

export type Summary = ReturnType<typeof summarizeDiscovery>;

export type LinkId = { kind: 'Link'; source: string; target: string };
export type Inspection =
  | { kind: 'Overview' }
  | { kind: 'Node'; reference: string; id?: string }
  | { kind: 'Candidate'; id: string }
  | { kind: 'Links'; links: LinkId[] }
  | LinkId;

type Link = LinkId & { connected: boolean; active: boolean };
export type Point = { x: number; y: number };
export const cardWidth = 186;
export const cardHeight = 64;
const pitch = cardWidth + 16;
const level = cardHeight + 76;

// Keep packages in signed order within each layer. Back edges and shared
// dependencies are routed outside the rows instead of duplicating a subtree.
export function topologyLayout(packages: DiscoveredPackage[], connection?: DiscoveryConnection) {
  const links: Link[] = [];
  const byRef = new Map(packages.map(item => [item.reference, item]));
  const outgoing = new Map<string, Map<string, Link>>();
  for (const item of packages) {
    const targets = new Map<string, Link>();
    outgoing.set(item.reference, targets);
    const add = (target: string, connected = false) => {
      if (!byRef.has(target)) return;
      let link = targets.get(target);
      if (!link) {
        link = { kind: 'Link', source: item.reference, target, connected, active: item.active && (item.activeTargets?.has(target) ?? true) };
        links.push(link);
        targets.set(target, link);
      }
    };
    if (connection && item.role === 'Front Actr' && packages[1]?.role === 'Primary Service') {
      add(packages[1].reference, true);
    }
    for (const dep of item.dependencies) add(dep.targetPackage);
  }

  const layers: DiscoveredPackage[][] = [];
  const seen = new Set<string>();
  function place(item: DiscoveredPackage, depth: number) {
    if (seen.has(item.reference)) return;
    seen.add(item.reference);
    (layers[depth] ??= []).push(item);
  }
  if (packages[0]) place(packages[0], 0);
  if (packages[1]) place(packages[1], 1);
  for (let i = 0; i < layers.length; i++) {
    for (const item of layers[i]) {
      for (const target of outgoing.get(item.reference)!.keys()) place(byRef.get(target)!, i + 1);
    }
  }
  for (const item of packages) place(item, layers.length);

  const size = (item: DiscoveredPackage) => Math.max(1, item.instances.length) * pitch;
  const widths = layers.map(row => row.reduce((n, item) => n + size(item) + 24, 0) - 24);
  const width = Math.max(pitch, ...widths);
  const groups = layers.flatMap((row, i) => {
    let left = (width - widths[i]) / 2;
    return row.map(item => {
      const group = { item, x: left, y: 32 + i * level, width: size(item) };
      left += group.width + 24;
      return group;
    });
  });
  const positions = new Map(groups.map(group => [group.item.reference, group]));
  let side = width;
  const paths = links.flatMap(link => {
    const from = positions.get(link.source)!;
    const to = positions.get(link.target)!;
    // For a tab graph, branch the common dependency wire to each concrete
    // instance. Only the actual Front/Service pair has an authenticated link.
    const expand = from.item.activeTargets !== undefined;
    const sources = expand ? Math.max(1, from.item.instances.length) : 1;
    const targets = expand ? Math.max(1, to.item.instances.length) : 1;
    const adjacent = to.y === from.y + level;
    if (!adjacent) side += 28;
    const path = (source: number, target: number) => {
      const connected = link.connected && source === 0 && target === 0;
      const a = { x: from.x + (expand ? (source + 0.5) * pitch : (connected ? pitch : from.width) / 2), y: from.y + cardHeight };
      const b = { x: to.x + (expand ? (target + 0.5) * pitch : (connected ? pitch : to.width) / 2), y: to.y };
      const y = (a.y + b.y) / 2;
      const points = adjacent ? [a, { x: a.x, y }, { x: b.x, y }, b]
        : [a, { x: a.x, y: a.y + 22 }, { x: side, y: a.y + 22 },
          { x: side, y: b.y - 22 }, { x: b.x, y: b.y - 22 }, b];
      return { link: { ...link, connected, sourceIndex: source, targetIndex: target }, points };
    };
    return [
      ...Array.from({ length: targets }, (_, index) => path(0, index)),
      ...Array.from({ length: sources - 1 }, (_, index) => path(index + 1, 0)),
    ];
  });
  return { groups, paths, width: side + 16, height: Math.max(1, layers.length) * level };
}

// One hit rectangle per non-empty segment. All coordinates here are in the
// zoomed canvas, independent of scrolling and the surrounding inspector.
export function edgeSegments(paths: ReturnType<typeof topologyLayout>['paths'], zoom: number) {
  return paths.flatMap(({ link, points }) => points.slice(1).flatMap((to, index) => {
    const from = points[index];
    const vertical = from.x === to.x;
    const length = Math.abs(vertical ? from.y - to.y : from.x - to.x) * zoom;
    if (!length) return [];
    const rect = {
      left: Math.min(from.x, to.x) * zoom - (vertical ? 10 : 0),
      top: Math.min(from.y, to.y) * zoom - (vertical ? 0 : 10),
      width: vertical ? 20 : length, height: vertical ? length : 20,
    };
    return [{ link, rect, vertical, last: index === points.length - 2, index }];
  }));
}

export function linksAt(segments: ReturnType<typeof edgeSegments>, { x, y }: Point): LinkId[] {
  const hits = new Map<string, Link>();
  for (const { link, rect } of segments) {
    if (x >= rect.left && x <= rect.left + rect.width && y >= rect.top && y <= rect.top + rect.height) {
      hits.set(JSON.stringify([link.source, link.target]), link);
    }
  }
  return Array.from(hits.values(), ({ source, target }) => ({ kind: 'Link', source, target }));
}
