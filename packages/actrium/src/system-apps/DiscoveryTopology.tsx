import React, { useMemo, useRef, useState } from 'react';
import { Platform, Pressable, ScrollView, StyleSheet, Text, View } from 'react-native';
import { EdgeOverlay, EdgeStroke } from './DiscoveryWires';
import { assuranceStatuses, type AssuranceStatus, type Health } from './discovery-assurance';
import {
  cardHeight, cardWidth, edgeSegments, linksAt, topologyLayout,
  type DiscoveredPackage, type DiscoveryConnection, type Inspection, type Summary,
} from './discovery-graph';

export const appearance = {
  CONTROLLED: { color: '#17ad70', fill: '#103d30', label: 'Controlled' },
  PRECHECK_CONTROLLED: { color: '#adf2b9', fill: '#253e32', label: 'Precheck Controlled' },
  UNKNOWN: { color: '#ffd36c', fill: '#403523', label: 'Unknown' },
  UNCONTROLLED: { color: '#ff837a', fill: '#3c242a', label: 'Uncontrolled' },
} satisfies Record<AssuranceStatus, { color: string; fill: string; label: string }>;

export function Indicator({ health, id }: { health?: Health; id: string }) {
  const tone = appearance[health?.status ?? 'UNKNOWN'] ?? appearance.UNKNOWN;
  return <View testID={id} accessibilityLabel={tone.label}
    style={{ width: 12, height: 12, borderRadius: 6, backgroundColor: tone.color }} />;
}

type Props = {
  packages: DiscoveredPackage[];
  connection?: DiscoveryConnection;
  summary: Summary;
  inspect(value: Inspection): void;
};

function Edges({ paths, zoom, inspect }: Pick<ReturnType<typeof topologyLayout>, 'paths'> &
  { zoom: number; inspect: Props['inspect'] }) {
  const segments = useMemo(() => edgeSegments(paths, zoom), [paths, zoom]);
  return <>
    {segments.map(({ link, rect, vertical, last, index }) => {
      const label = link.connected ? 'Authenticated connection' : link.source + ' → ' + link.target;
      return (
        <Pressable key={JSON.stringify([link.source, link.target, link.sourceIndex, link.targetIndex, index])} accessible={last} accessibilityRole="button"
          accessibilityLabel={link.active ? label : label + ' · Inactive'} onPress={event => {
            // Resolve all paths under the pointer, including those occluded
            // by this segment. Keyboard activation selects the named edge.
            const point = event?.nativeEvent;
            const hits = point && Number.isFinite(point.locationX) && Number.isFinite(point.locationY)
              ? linksAt(segments, { x: rect.left + point.locationX, y: rect.top + point.locationY }) : [];
            inspect(hits.length > 1 ? { kind: 'Links', links: hits }
              : { kind: 'Link', source: link.source, target: link.target });
          }}
          testID={last ? 'edge-' + link.source + '-' + link.target + (link.sourceIndex || link.targetIndex ? '-' + link.sourceIndex + '-' + link.targetIndex : '') : undefined}
          style={[styles.segment, rect, !link.active && styles.inactive]}>
          <EdgeStroke vertical={vertical} connected={link.connected} />
        </Pressable>
      );
    })}
    <EdgeOverlay segments={segments} />
  </>;
}

export function DiscoveryTopology({ packages, connection, summary, inspect }: Props) {
  const { activeIds } = summary;
  const [size, setSize] = useState({ width: 0, height: 0 });
  const [manual, setManual] = useState<number>();
  const graph = useMemo(() => topologyLayout(packages, connection), [packages, connection]);
  const vertical = useRef<ScrollView>(null);
  const horizontal = useRef<ScrollView>(null);
  const offset = useRef({ x: 0, y: 0 });
  const drag = useRef({ x: 0, y: 0 });
  const desktop = Platform.OS === 'macos' || Platform.OS === 'windows';
  const fit = size.width && size.height
    ? Math.max(0.65, Math.min(1, (size.width - 12) / graph.width, (size.height - 12) / graph.height))
    : 1;
  const zoom = manual ?? fit;
  return (
    <View style={styles.canvas}>
      <View testID="discovery-topology" style={styles.canvas}
        onLayout={event => { const { width, height } = event.nativeEvent.layout; setSize({ width, height }); }}
        onStartShouldSetResponderCapture={({ nativeEvent }) => {
          drag.current = { x: nativeEvent.pageX + offset.current.x, y: nativeEvent.pageY + offset.current.y };
          return false;
        }}
        onMoveShouldSetResponderCapture={({ nativeEvent }) => desktop && (
          Math.abs(drag.current.x - offset.current.x - nativeEvent.pageX) > 5 ||
          Math.abs(drag.current.y - offset.current.y - nativeEvent.pageY) > 5)}
        onResponderMove={({ nativeEvent }) => {
          horizontal.current?.scrollTo({ x: drag.current.x - nativeEvent.pageX, animated: false });
          vertical.current?.scrollTo({ y: drag.current.y - nativeEvent.pageY, animated: false });
        }}>
        <ScrollView ref={vertical} style={styles.canvas} nestedScrollEnabled contentContainerStyle={styles.vertical}
          scrollEventThrottle={16} onScroll={e => { offset.current.y = e.nativeEvent.contentOffset.y; }}>
          <ScrollView ref={horizontal} horizontal nestedScrollEnabled contentContainerStyle={styles.center}
            style={{ height: graph.height * zoom, flexGrow: 0, flexShrink: 0 }}
            scrollEventThrottle={16} onScroll={e => { offset.current.x = e.nativeEvent.contentOffset.x; }}>
            <View style={{ width: graph.width * zoom, height: graph.height * zoom }}>
              <Edges paths={graph.paths} zoom={zoom} inspect={inspect} />
              {graph.groups.map(({ item, x, y, width }) => {
                const many = item.instances.length > 1;
                const nodes = item.instances.length ? item.instances : [undefined];
                const name = item.actrType.split('/').pop()?.split('@')[0] || item.reference;
                return (
                  <View key={item.reference} style={[styles.group, many && styles.cluster, {
                    left: x * zoom, top: y * zoom, width: width * zoom, height: cardHeight * zoom,
                  }]}>
                    {nodes.map((instance, index) => {
                      const id = instance?.id;
                      const health = id ? summary.instanceHealth.get(id) : undefined;
                      const tone = appearance[health?.status ?? 'UNKNOWN'] ?? appearance.UNKNOWN;
                      const title = !id && item.shared ? item.reference : many ? name + ' · ' + (index + 1) : name;
                      const key = id ?? 'missing-' + item.reference;
                      return (
                        <Pressable key={key} testID={'node-' + key} accessibilityRole="button"
                          accessibilityLabel={[title, item.role, id, tone.label, !item.active && 'Inactive'].filter(Boolean).join(', ')}
                          onPress={() => inspect({ kind: 'Node', reference: item.reference, id })}
                          style={[styles.card, !item.active && styles.inactive, { width: cardWidth * zoom, height: cardHeight * zoom,
                            borderStyle: id ? 'solid' : 'dashed', borderColor: tone.color, backgroundColor: tone.fill }]}>
                          <Indicator id={'status-' + key} health={health} />
                          <Text numberOfLines={2} style={[styles.name, { fontSize: Math.max(11, 15 * zoom) }]}>{item.active ? title : 'Inactive · ' + title}</Text>
                        </Pressable>
                      );
                    })}
                  </View>
                );
              })}
            </View>
          </ScrollView>
          {summary.shared.map(group => (
            <View key={JSON.stringify(group.references)} style={styles.candidates}>
              <Text style={styles.caption}>Shared candidates · {group.references.join(', ')}</Text>
              <View style={styles.legend}>
                {group.ids.map((id, index) => {
                  const health = summary.instanceHealth.get(id);
                  return (
                    <Pressable key={id} accessibilityRole="button" accessibilityLabel={'Shared candidate ' + id}
                      testID={'node-' + id} style={styles.row} onPress={() => inspect({ kind: 'Candidate', id })}>
                      <Indicator id={'status-' + id} health={health} />
                      <Text style={styles.caption}>{activeIds.has(id) ? 'Candidate' : 'Inactive · Candidate'} {index + 1}</Text>
                    </Pressable>
                  );
                })}
              </View>
            </View>
          ))}
        </ScrollView>
      </View>
      <View style={styles.tools}>
        <View style={styles.legend}>
          {assuranceStatuses.map(status => (
            <View key={status} style={styles.row}>
              <Indicator health={{ status }} id={'key-' + status} />
              <Text style={styles.caption}>{appearance[status].label}</Text>
            </View>
          ))}
        </View>
        <View style={styles.row}>
          <Pressable accessibilityRole="button" accessibilityLabel="Zoom out"
            onPress={() => setManual(Math.max(0.6, zoom - 0.2))}><Text style={styles.control}>−</Text></Pressable>
          <Pressable accessibilityRole="button" accessibilityLabel="Fit topology"
            onPress={() => setManual(undefined)}><Text style={styles.control}>Fit</Text></Pressable>
          <Pressable accessibilityRole="button" accessibilityLabel="Zoom in"
            onPress={() => setManual(Math.min(1.8, zoom + 0.2))}><Text style={styles.control}>+</Text></Pressable>
        </View>
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  inactive: { opacity: 0.45 },
  canvas: { flex: 1, minWidth: 0, minHeight: 0 },
  vertical: { flexGrow: 1, justifyContent: 'center' },
  center: { flexGrow: 1, justifyContent: 'center', alignItems: 'center' },
  group: { position: 'absolute', flexDirection: 'row', justifyContent: 'space-around' },
  cluster: { backgroundColor: '#2a3344', borderRadius: 10 },
  card: { borderRadius: 10, borderWidth: 1.5, paddingHorizontal: 10, gap: 9, flexDirection: 'row', alignItems: 'center' },
  name: { flex: 1, color: '#f3f6fa', fontWeight: '600' },
  candidates: { gap: 10, padding: 16 },
  segment: { position: 'absolute', alignItems: 'center', justifyContent: 'center' },
  tools: { flexDirection: 'row', flexWrap: 'wrap', justifyContent: 'space-between', alignItems: 'center', gap: 12, padding: 16 },
  legend: { flexDirection: 'row', flexWrap: 'wrap', gap: 14 },
  row: { flexDirection: 'row', alignItems: 'center', gap: 6 },
  caption: { color: '#c5cfdf', fontSize: 12 },
  control: { paddingHorizontal: 12, paddingVertical: 8, backgroundColor: '#293142', borderRadius: 6, fontSize: 14, color: '#ecf2fb' },
});
