import React from 'react';
import { StyleSheet, View } from 'react-native';
import type { edgeSegments } from './discovery-graph';

type Segments = ReturnType<typeof edgeSegments>;
const wire = '#95a8c7';

export type EdgeStrokeProps = { vertical: boolean; connected: boolean };

export function EdgeStroke({ vertical, connected }: EdgeStrokeProps) {
  // Clip one uniform native border to a single side.
  return <View pointerEvents="none" style={vertical ? styles.verticalStroke : styles.horizontalStroke}>
    <View style={[styles.stroke, connected ? styles.solid : styles.dashed]} />
  </View>;
}

export function EdgeOverlay({ segments }: { segments: Segments }) {
  return <>{segments.filter(segment => segment.last).map(({ link, rect }) => (
    <View key={JSON.stringify([link.source, link.target, link.sourceIndex, link.targetIndex])} pointerEvents="none"
      style={[styles.arrow, { left: rect.left + rect.width / 2 - 5, top: rect.top + rect.height - 7 }, !link.active && { opacity: 0.35 }]} />
  ))}</>;
}

const styles = StyleSheet.create({
  verticalStroke: { width: 2, height: '100%', overflow: 'hidden' },
  horizontalStroke: { height: 2, width: '100%', overflow: 'hidden' },
  stroke: { position: 'absolute', top: 0, left: 0, right: -6, bottom: -6, borderWidth: 2, borderColor: wire },
  solid: { borderStyle: 'solid' },
  dashed: { borderStyle: 'dashed' },
  arrow: { position: 'absolute', borderLeftWidth: 5, borderRightWidth: 5, borderTopWidth: 7,
    borderLeftColor: 'transparent', borderRightColor: 'transparent', borderTopColor: wire },
});
