import { describe, expect, test } from 'bun:test';
import { FRONT_CAPABILITIES, type FrontCapability } from './capabilities';
import {
  computeFrontCapabilities,
  computeServiceCapabilities,
  FRONT_CAPABILITY_DEFINITIONS,
  HOST_SUPPORTED_CAPABILITIES,
  type CapabilityDefinition,
  type OsPermission,
  type FrontCapabilityDefinitions,
  type FrontCapabilityInput,
} from './capability-model';

const all = new Set<FrontCapability>(FRONT_CAPABILITIES);
const allOsPermissions = new Set<OsPermission>([
  'camera',
  'microphone',
  'location',
  'notifications',
]);

const base: FrontCapabilityInput = {
  declared: ['service', 'host:assets'],
  hostSupported: all,
  guestKind: 'js',
  grants: new Set<string>(),
  platform: allOsPermissions,
  session: { state: 'active', allowedCapabilities: all },
  audience: 'third_party',
};

function withDefinitions(
  patches: Partial<Record<FrontCapability, Partial<CapabilityDefinition>>>
): FrontCapabilityDefinitions {
  const definitions = { ...FRONT_CAPABILITY_DEFINITIONS };
  for (const [capability, patch] of Object.entries(patches)) {
    const key = capability as FrontCapability;
    definitions[key] = { ...definitions[key], ...patch };
  }
  return definitions;
}

/**
 * Policy tests need capabilities that are actually implemented; the Host's
 * real table only marks `service.call` and `host:clipboard.write` so. Override
 * a copy instead of mutating the production definitions.
 */
function withImplemented(
  ...capabilities: FrontCapability[]
): FrontCapabilityDefinitions {
  return withDefinitions(
    Object.fromEntries(
      capabilities.map((capability) => [capability, { implemented: true }])
    )
  );
}

describe('computeFrontCapabilities', () => {
  test('expands module shorthands to method-level capabilities', () => {
    expect(
      computeFrontCapabilities(base, withImplemented('host:assets.read'))
    ).toEqual(['service.call', 'service.on', 'host:assets.read']);
  });

  test('drops capabilities that require a grant until granted', () => {
    const definitions = withImplemented('host:clipboard.write');
    expect(
      computeFrontCapabilities(
        { ...base, declared: ['host:clipboard.write'] },
        definitions
      )
    ).toEqual([]);
    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['host:clipboard.write'],
          grants: new Set(['host:clipboard.write']),
        },
        definitions
      )
    ).toEqual(['host:clipboard.write']);
    // Module grants are not expanded; only canonical method grants count.
    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['host:clipboard'],
          grants: new Set(['host:clipboard']),
        },
        definitions
      )
    ).toEqual([]);
  });

  test('accepts a method grant for a module shorthand', () => {
    expect(
      computeFrontCapabilities({
        ...base,
        declared: ['host:clipboard'],
        grants: new Set(['host:clipboard.write']),
      })
    ).toEqual(['host:clipboard.write']);
  });

  test('a grant for one method does not authorize another method', () => {
    const definitions = withDefinitions({
      'service.tell': {
        implemented: true,
        requiresGrant: 'user',
      },
      'service.on': {
        implemented: false,
      },
    });

    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['service'],
          grants: new Set(['service.call']),
        },
        definitions
      )
    ).toEqual(['service.call']);

    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['service'],
          grants: new Set(['service.tell']),
        },
        definitions
      )
    ).toEqual(['service.call', 'service.tell']);

    // A module grant must not silently cover future methods.
    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['service'],
          grants: new Set(['service']),
        },
        definitions
      )
    ).toEqual(['service.call']);
  });

  test('drops capabilities the host does not support', () => {
    expect(
      computeFrontCapabilities({
        ...base,
        declared: ['service'],
        hostSupported: new Set(['host:clipboard']),
      })
    ).toEqual([]);
  });

  test('drops capabilities the OS platform or session does not allow', () => {
    const definitions = withImplemented('host:camera.capturePhoto');
    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['host:camera.capturePhoto'],
          grants: new Set(['host:camera.capturePhoto']),
          platform: new Set<OsPermission>(),
        },
        definitions
      )
    ).toEqual([]);
    expect(
      computeFrontCapabilities({
        ...base,
        declared: ['service'],
        session: { state: 'active', allowedCapabilities: new Set(['host:assets']) },
      })
    ).toEqual([]);
    expect(
      computeFrontCapabilities({
        ...base,
        declared: ['service'],
        session: { state: 'detached', allowedCapabilities: all },
      })
    ).toEqual([]);
  });

  test('maps the legacy actr.call alias to service.call', () => {
    expect(
      computeFrontCapabilities({ ...base, declared: ['actr.call'] })
    ).toEqual(['service.call']);
  });

  test('deduplicates a capability declared through aliases', () => {
    expect(
      computeFrontCapabilities({ ...base, declared: ['service.call', 'actr.call'] })
    ).toEqual(['service.call']);
  });

  test('accepts contract module ids in hostSupported', () => {
    expect(
      computeFrontCapabilities({
        ...base,
        declared: ['service'],
        hostSupported: new Set(['host:service']),
      })
    ).toEqual(['service.call', 'service.on']);
  });

  test('silently drops unknown capabilities', () => {
    expect(
      computeFrontCapabilities({ ...base, declared: ['unknown:thing'] })
    ).toEqual([]);
  });

  test('keeps third-party capabilities for the system audience', () => {
    expect(
      computeFrontCapabilities({
        ...base,
        declared: ['service'],
        audience: 'system',
      })
    ).toEqual(['service.call', 'service.on']);
  });
});

describe('capability model data', () => {
  test('every front capability has a definition', () => {
    for (const capability of FRONT_CAPABILITIES) {
      expect(FRONT_CAPABILITY_DEFINITIONS[capability]?.name).toBe(capability);
    }
  });

  test('host:net.request is broker-mediated and requires a user grant', () => {
    expect(FRONT_CAPABILITY_DEFINITIONS['host:net.request'].requiresGrant).toBe(
      'user'
    );
    expect(FRONT_CAPABILITY_DEFINITIONS['host:net.request'].requiresBroker).toBe(
      true
    );
  });

  test('only OS-backed capabilities declare a platform permission', () => {
    expect(
      FRONT_CAPABILITY_DEFINITIONS['host:clipboard.write'].osPermission
    ).toBeUndefined();
    expect(
      FRONT_CAPABILITY_DEFINITIONS['host:camera.capturePhoto'].osPermission
    ).toBe('camera');
    expect(
      FRONT_CAPABILITY_DEFINITIONS['host:microphone.record'].osPermission
    ).toBe('microphone');
  });

  test('host:navigate.navigate is available without a grant', () => {
    expect(
      computeFrontCapabilities(
        { ...base, declared: ['host:navigate.navigate'] },
        withImplemented('host:navigate.navigate')
      )
    ).toEqual(['host:navigate.navigate']);
  });

  test('host:external-link.open requires a user grant', () => {
    expect(
      FRONT_CAPABILITY_DEFINITIONS['host:external-link.open'].requiresGrant
    ).toBe('user');
    const definitions = withImplemented('host:external-link.open');
    expect(
      computeFrontCapabilities(
        { ...base, declared: ['host:external-link.open'] },
        definitions
      )
    ).toEqual([]);
    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['host:external-link.open'],
          grants: new Set(['host:external-link.open']),
        },
        definitions
      )
    ).toEqual(['host:external-link.open']);
  });

  test('only implemented capabilities count as host-supported', () => {
    expect(HOST_SUPPORTED_CAPABILITIES).toEqual(new Set([
      'service.call',
      'service.on',
      'host:service-stream.send',
      'host:service-stream.closeUpload',
      'host:service-stream.register',
      'host:service-stream.unregister',
      'host:service-stream.onChunk',
      'host:clipboard.write',
      'host:tab.setActiveTopology',
      'host:tab.setTitle',
      'host:file-import.pick',
      'host:file-import.openPreview',
      'host:file-import.release',
      'host:file-import.read',
      'host:file-import.thumbnail',
      'host:file-export.save',
      'host:local-storage.getItem',
      'host:local-storage.setItem',
      'host:local-storage.removeItem',
      'host:local-storage.replaceItems',
      'host:speech.recognize',
      'host:speech.onInterimResult',
      'host:speech.stop',
      'host:speech.onStateChange',
      'host:tts.speak',
      'host:tts.stop',
    ]));
    for (const capability of FRONT_CAPABILITIES) {
      if (HOST_SUPPORTED_CAPABILITIES.has(capability)) continue;
      expect(FRONT_CAPABILITY_DEFINITIONS[capability].implemented).toBe(false);
    }
  });

  test('placeholder capabilities never enter the effective set', () => {
    const placeholders = FRONT_CAPABILITIES.filter(
      (capability) => !FRONT_CAPABILITY_DEFINITIONS[capability].implemented
    );

    // A caller that reports everything as host-supported still cannot make a
    // placeholder callable; `implemented` is enforced by the function itself.
    expect(
      computeFrontCapabilities({
        ...base,
        declared: [...placeholders, 'host:clipboard.write'],
        hostSupported: all,
        grants: new Set([...placeholders, 'host:clipboard.write']),
      })
    ).toEqual(['host:clipboard.write']);
  });

  test('third-party effective sets never include system capabilities', () => {
    const definitions = withImplemented('system:diagnostics.view');

    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['system:diagnostics.view', 'system:diagnostics'],
          grants: new Set(['system:diagnostics.view']),
        },
        definitions
      )
    ).toEqual([]);

    expect(
      computeFrontCapabilities(
        {
          ...base,
          declared: ['system:diagnostics.view'],
          grants: new Set(['system:diagnostics.view']),
          audience: 'system',
        },
        definitions
      )
    ).toEqual(['system:diagnostics.view']);
  });
});

describe('computeServiceCapabilities', () => {
  const declared = [
    'workspace:read-write',
    'actr:call:notes.example:index-worker:1',
    'shell:bookmarks',
  ];

  test('intersects declared, host-supported, policy and session', () => {
    expect(
      computeServiceCapabilities({
        declared,
        hostSupported: new Set(declared),
        policy: new Set(declared),
        session: new Set(declared),
      })
    ).toEqual(declared);
  });

  test('drops malformed service capabilities', () => {
    const malformed = [
      'workspace:write',
      'net:http://insecure.example',
      'actr:call:notes.example:index-worker',
      'shell:unknown',
    ];
    expect(
      computeServiceCapabilities({
        declared: malformed,
        hostSupported: new Set(malformed),
        policy: new Set(malformed),
        session: new Set(malformed),
      })
    ).toEqual([]);
  });

  test('drops capabilities missing from policy or session', () => {
    expect(
      computeServiceCapabilities({
        declared,
        hostSupported: new Set(declared),
        policy: new Set(['workspace:read-write']),
        session: new Set(declared),
      })
    ).toEqual(['workspace:read-write']);
  });
});
