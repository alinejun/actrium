import React, { useMemo } from 'react';
import Svg, { Path } from 'react-native-svg';
import type { EdgeStrokeProps } from './DiscoveryWires';
import type { edgeSegments } from './discovery-graph';

type Segments = ReturnType<typeof edgeSegments>;
type Run = { start: number; end: number; center: number; vertical: boolean; solid: boolean; active: boolean };

const wire = '#95a8c7';
// Keep each RNW surface narrow and restart the dash pattern on a full period.
const tileLength = 1024;

// Keep the original Pressables for hit testing. Paint shared runs only once.
export function EdgeStroke(_props: EdgeStrokeProps) {
  return null;
}

function drawing(segments: Segments) {
  const lines = new Map<string, Run[]>();
  const arrows = new Map<string, { x: number; y: number; active: boolean }>();
  for (const { rect, vertical, last, link } of segments) {
    const center = vertical ? rect.left + rect.width / 2 : rect.top + rect.height / 2;
    const start = vertical ? rect.top : rect.left;
    const end = start + (vertical ? rect.height : rect.width);
    const key = [vertical, center, link.connected, link.active].join('/');
    const runs = lines.get(key) ?? [];
    runs.push({ start, end: last ? end - 8 : end, center, vertical, solid: link.connected, active: link.active });
    lines.set(key, runs);
    if (last) arrows.set(center + '/' + end, { x: center, y: end, active: link.active });
  }
  const merged: Run[] = [];
  for (const runs of lines.values()) {
    let current: Run | undefined;
    for (const run of runs.sort((a, b) => a.start - b.start)) {
      if (current && run.start <= current.end + 0.001) {
        current.end = Math.max(current.end, run.end);
      } else {
        current = run;
        merged.push(run);
      }
    }
  }
  return { merged, arrows };
}

function tiles({ start, end, center, vertical, solid, active }: Run) {
  const result = [];
  for (let offset = start; offset < end; offset += tileLength) {
    const length = Math.min(tileLength, Math.ceil(end - offset));
    const left = vertical ? center - 1 : offset;
    const top = vertical ? offset : center - 1;
    result.push(
      <Svg key={[vertical, solid, active, left, top].join('/')} pointerEvents="none"
        style={{ position: 'absolute', left, top }} width={vertical ? 2 : length} height={vertical ? length : 2}>
        <Path d={vertical ? `M1 0 V${length}` : `M0 1 H${length}`} stroke={active ? wire : '#485267'}
          fill="none" strokeWidth={2} strokeDasharray={solid ? undefined : [4, 4]} />
      </Svg>,
    );
  }
  return result;
}

export function EdgeOverlay({ segments }: { segments: Segments }) {
  const { merged, arrows } = useMemo(() => drawing(segments), [segments]);
  return <>
    {merged.flatMap(tiles)}
    {Array.from(arrows, ([key, { x, y, active }]) => (
      <Svg key={key} width={12} height={9} pointerEvents="none"
        style={{ position: 'absolute', left: x - 6, top: y - 9 }}>
        <Path d="M6 9 L0 0 H12 Z" fill={active ? wire : '#485267'} />
      </Svg>
    ))}
  </>;
}
