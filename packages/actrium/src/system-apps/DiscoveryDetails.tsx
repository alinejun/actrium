import React, { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Pressable, ScrollView, StyleSheet, Text, View } from 'react-native';
import {
  assuranceError, assuranceReasons, type AssuranceBridge, type AssuranceEvidence, type AssuranceScope,
  type Health, type NodeHealth,
} from './discovery-assurance';
import type { DiscoveredPackage, DiscoverySnapshot, Inspection, Summary } from './discovery-graph';
import { appearance, Indicator } from './DiscoveryTopology';

type Props = {
  selection: Inspection;
  snapshot: DiscoverySnapshot;
  packages: DiscoveredPackage[];
  summary: Summary;
  title: string;
  application: Health;
  reason?: string;
  error?: string;
  discovering: boolean;
  row?: NodeHealth;
  scope?: AssuranceScope;
  reviewId?: string;
  bridge?: Partial<AssuranceBridge>;
  inspect(value?: Inspection): void;
};

function Field({ label, value }: { label: string; value?: string | null }) {
  return value ? <View style={styles.field}>
    <Text style={styles.label}>{label}</Text><Text selectable style={styles.text}>{value}</Text>
  </View> : null;
}

function Verdict({ health, code }: { health: Health; code?: string }) {
  const reason = code ?? health.unavailableCode;
  return <>
    <View style={styles.row}>
      <Indicator id="detail-status" health={health} />
      <Text style={styles.text}>{(appearance[health.status] ?? appearance.UNKNOWN).label}</Text>
    </View>
    {reason && <Text selectable style={styles.text}>{assuranceReasons[reason] ?? reason}</Text>}
  </>;
}

function Evidence({ row, scope, reviewId, bridge }: Pick<Props, 'row' | 'scope' | 'reviewId' | 'bridge'>) {
  const [evidence, setEvidence] = useState<AssuranceEvidence>();
  const [error, setError] = useState<string>();
  const [loading, setLoading] = useState(false);
  // Polls invalidate pending authorizations, not already accepted evidence.
  // Scope, ActrId and state digest are part of the component key below.
  const activeReview = useRef(reviewId);
  useLayoutEffect(() => {
    activeReview.current = reviewId;
    setLoading(false);
    setError(undefined);
    return () => { activeReview.current = undefined; };
  }, [reviewId]);
  useEffect(() => {
    if (!evidence) return;
    const timer = setTimeout(() => setEvidence(undefined), Math.max(0, evidence.expiresAtMs - Date.now()));
    return () => clearTimeout(timer);
  }, [evidence]);
  if (!row?.stateDigestHex || !scope || !reviewId || !bridge?.queryActrAssuranceDetail) return null;
  const query = async () => {
    if (!row.stateDigestHex || !bridge.queryActrAssuranceDetail) return;
    setLoading(true);
    setError(undefined);
    try {
      const result = await bridge.queryActrAssuranceDetail({
        ...scope, reviewId, actrId: row.actrId, expectedStateDigestHex: row.stateDigestHex,
      });
      if (activeReview.current !== reviewId) return;
      const value = result.evidence;
      if (result.reviewId !== reviewId || value.actrId !== row.actrId
        || value.stateDigestHex !== row.stateDigestHex || value.expiresAtMs <= Date.now()) {
        setError('STATE_CHANGED');
      } else setEvidence(value);
    } catch (failure) {
      if (activeReview.current === reviewId) setError(assuranceError(failure));
    } finally {
      if (activeReview.current === reviewId) setLoading(false);
    }
  };
  return evidence ? <>
    <Field label="Runtime" value={[evidence.workloadProfile, evidence.workloadVersion].filter(Boolean).join(' · ')} />
    <Field label="Requested permissions" value={evidence.requestedCapabilities.map(capability =>
      capability.id + (capability.optional ? ' (optional)' : '')).join('\n')} />
    <Field label="Components" value={evidence.components.join(', ')} />
    <Field label="State digest" value={evidence.stateDigestHex} />
    <Field label="Verifier" value={evidence.verifierUrl} />
    <Field label="Evidence valid until" value={new Date(evidence.expiresAtMs).toLocaleString()} />
  </> : <>
    {error && <Text accessibilityRole="alert" style={styles.text}>{assuranceReasons[error] ?? error}</Text>}
    <Pressable accessibilityRole="button" disabled={loading} onPress={query}>
      <Text style={styles.action}>{loading ? 'Checking access…' : 'Show evidence'}</Text>
    </Pressable>
  </>;
}

function Contents(props: Props) {
  const { snapshot, title, selection, summary, application, reason, packages, row, inspect } = props;
  const { app, connection } = snapshot;
  if (selection.kind === 'Overview') return <>
    <Field label="Application" value={title} />
    <Field label="Application ID" value={snapshot.realm} />
    <Field label="Provider" value={app?.providerId} />
    <Field label="Profile sequence" value={app?.profileSequence} />
    <Field label="Verifier" value={app?.verifierUrl} />
    <Text style={styles.label}>Local summary of verified node results</Text>
    <Verdict health={summary.health} />
    <Text style={styles.text}>
      {summary.coveredPackages}/{summary.totalPackages} packages covered · {summary.currentConclusions}/{summary.totalInstances} instances with signed conclusions
    </Text>
    {summary.uncontrolled.map(({ id, packageReference }) => (
      <Pressable key={id} accessibilityRole="button"
        onPress={() => inspect({ kind: 'Node', reference: packageReference, id })}>
        <Text style={styles.action}>View finding · {packageReference} · {id}</Text>
      </Pressable>
    ))}
    {packages.map(item => {
      const issue = item.lookup?.errorMessage || (item.lookup?.limitReached ? 'Instance lookup limit reached'
        : item.shared ? 'Shared candidates · membership unconfirmed'
        : !item.instances.length ? (item.lookup ? 'No instances discovered' : 'Instances unchecked') : undefined);
      return issue && <Pressable key={item.reference} accessibilityRole="button"
        onPress={() => inspect({ kind: 'Node', reference: item.reference })}>
        <Text style={styles.action}>{item.reference} · {issue}</Text>
      </Pressable>;
    })}
    <Text style={styles.label}>Verifier application assurance</Text>
    <Verdict health={application} code={reason} />
    <Field label="Discovery" value={props.error} />
  </>;
  if (selection.kind === 'Links') return <>
    <Text style={styles.label}>Choose a connection</Text>
    {selection.links.map(link => (
      <Pressable key={JSON.stringify(link)} accessibilityRole="button" onPress={() => inspect(link)}>
        <Text style={styles.action}>{link.source} → {link.target}</Text>
      </Pressable>
    ))}
  </>;
  if (selection.kind === 'Link') {
    const source = packages.find(item => item.reference === selection.source);
    const aliases = source?.dependencies.filter(dep => dep.targetPackage === selection.target).map(dep => dep.alias);
    const connected = selection.source === snapshot.frontPackage && selection.target === snapshot.primaryPackage;
    return <>
      <Field label="Packages" value={selection.source + ' → ' + selection.target} />
      <Field label="Topology" value={source?.active && (source.activeTargets?.has(selection.target) ?? true) ? 'Active' : 'Inactive'} />
      <Field label="Declared dependencies" value={aliases?.join(', ')} />
      {connected && connection ? <>
        <Field label="Authenticated channel" value={connection.kind === 'rpc' ? 'RPC' : 'Attach'} />
        <Field label="From" value={connection.frontId} />
        <Field label="To" value={connection.serviceId} />
      </> : <Text style={styles.text}>Declared by the Application Profile. No live connection has been confirmed.</Text>}
    </>;
  }

  const evidence = row && <Evidence key={JSON.stringify([props.scope, row.actrId, row.stateDigestHex])} {...props} />;
  const findings = row?.findings.map(({ code, capabilityId }, i) => (
    <Text selectable key={i} style={styles.text}>
      {assuranceReasons[code] ?? code}{capabilityId ? ' · ' + capabilityId : ''}
    </Text>
  ));
  if (selection.kind === 'Candidate') {
    const shared = summary.shared.find(group => group.ids.includes(selection.id));
    if (!shared) return null;
    return <>
      <Verdict health={summary.instanceHealth.get(selection.id)!} />
      {findings}
      <Field label="ActrId" value={selection.id} />
      <Field label="Possible packages" value={shared.references.join(', ')} />
      <Text style={styles.text}>The package reference for this candidate is unconfirmed.</Text>
      {evidence}
    </>;
  }

  const item = packages.find(p => p.reference === selection.reference);
  if (!item) return null;
  const instance = item.instances.find(i => i.id === selection.id);
  const health = instance && summary.instanceHealth.get(instance.id);
  const missing = item.shared ? 'Shared candidates · membership unconfirmed'
    : props.discovering ? 'Discovering instances…'
    : item.lookup?.errorMessage || (item.lookup ? 'No instances discovered' : 'Instances unchecked');
  return <>
    {!instance && !item.instances.length && <Verdict health={{ status: 'UNKNOWN' }} />}
    {health && <Verdict health={health} code={health.unavailableCode ??
      (!row && health.status === 'UNKNOWN' && reason !== 'MEMBERS_UNCONFIRMED' ? reason : undefined)} />}
    {findings}
    {item.shared?.ids.map(id => (
      <Pressable key={id} accessibilityRole="button" onPress={() => inspect({ kind: 'Candidate', id })}>
        <Text style={styles.action}>Shared candidate · {id}</Text>
      </Pressable>
    ))}
    <Field label="Package" value={item.reference} />
    <Field label="Version" value={item.actrType.split('@')[1]} />
    <Field label="Role" value={item.role ?? 'Service'} />
    <Field label="Actr type" value={item.actrType} />
    <Field label="ActrId" value={instance?.id} />
    <Field label="Topology" value={item.active ? 'Active' : 'Inactive'} />
    <Field label="Discovery" value={instance ? (instance.connected ? 'Authenticated endpoint' : 'Discovered by type')
      : item.instances.length ? undefined : missing} />
    <Field label="Lookup" value={item.lookup?.limitReached ? 'Instance lookup limit reached' :
      item.instances.length ? item.lookup?.errorMessage : undefined} />
    <Field label="Declared dependencies" value={item.dependencies.map(dep => dep.alias + ' → ' + dep.targetPackage).join('\n')} />
    <Field label="Valid until" value={row?.validUntilMs ? new Date(row.validUntilMs).toLocaleString() : undefined} />
    {evidence}
  </>;
}

export function DiscoveryDetails(props: Props) {
  const [raw, setRaw] = useState(false);
  return (
    <View style={styles.drawer}>
      <View style={styles.header}>
        <Text accessibilityRole="header" style={styles.title}>
          {props.selection.kind === 'Overview' ? 'Application details' : (props.selection.kind === 'Node' || props.selection.kind === 'Candidate') ? 'Node details' : 'Connection details'}
        </Text>
        <Pressable accessibilityRole="button" onPress={() => props.inspect()}><Text style={styles.action}>Close</Text></Pressable>
      </View>
      <ScrollView contentContainerStyle={styles.content}>
        <Contents {...props} />
        <Pressable accessibilityRole="button" accessibilityState={{ expanded: raw }} onPress={() => setRaw(!raw)}>
          <Text style={styles.action}>{raw ? 'Hide JSON' : 'Raw JSON'}</Text>
        </Pressable>
        {raw && <Text selectable style={styles.text}>{JSON.stringify(props.snapshot, null, 2)}</Text>}
      </ScrollView>
    </View>
  );
}

const styles = StyleSheet.create({
  drawer: { width: 350, maxWidth: '100%', backgroundColor: '#1c2432', borderLeftWidth: 1, borderColor: '#344156' },
  header: { flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', padding: 18 },
  title: { fontSize: 18, fontWeight: '600', color: '#f5f7fb' },
  content: { padding: 18, paddingTop: 4, gap: 16 },
  field: { gap: 4 },
  row: { flexDirection: 'row', alignItems: 'center', gap: 8 },
  label: { fontSize: 12, color: '#a1b0c6', fontWeight: '600' },
  text: { fontSize: 14, lineHeight: 21, color: '#e0e7ef', flexShrink: 1 },
  action: { fontSize: 14, color: '#a8ccff', paddingVertical: 7 },
});
