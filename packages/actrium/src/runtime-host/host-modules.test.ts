import { describe, expect, test } from 'bun:test';
import { createHostModuleDispatch } from 'keel/contract';

import { contract } from './contract';
import type { FileImportPickInput, FileImportPickOutput } from './contract';
import type { FrontCapability } from './capabilities';
import { decodeBase64, encodeBase64 } from './base64';
import { createHostModules, type ActrCall, type HostModules } from './host-modules';
import { createTestServiceEventSource } from './service-events.test-utils';
import { NativeServiceStreams } from './service-streams';

const input = { route: 'echo.EchoService.Echo', payloadBase64: 'AAEC' };

function createTestHostModules(options?: {
  callActr?: ActrCall;
  serviceCallReplyGraceMs?: number;
  hasServiceCapability?: boolean;
  hasServiceOnCapability?: boolean;
  serviceEventSource?: ReturnType<typeof createTestServiceEventSource>['source'];
  serviceStreams?: NativeServiceStreams;
  authorizeCapability?: (capability: FrontCapability) => Promise<void>;
  onCapabilityRevoked?: (capability: FrontCapability, listener: () => void) => () => void;
  trackServiceEventSubscription?: (cleanup: () => void) => () => void;
  writeClipboardText?: (text: string) => Promise<void>;
  setActiveTopology?: Parameters<typeof createHostModules>[0]['setActiveTopology'];
  setTabTitle?: (title: string) => void;
  openFilePreview?: (fileId: string, reference?: boolean, name?: string) => Promise<void>;
  releaseCachedFile?: (id: string, reference?: boolean) => Promise<void>;
  pickFiles?: (input: FileImportPickInput) => Promise<FileImportPickOutput>;
  saveFile?: HostModules['host:file-export']['save'];
  recognizeSpeech?: Parameters<typeof createHostModules>[0]['recognizeSpeech'];
  onVoiceUnavailable?: (message: string) => void;
}): HostModules {
  return createHostModules({
    hasServiceCapability: options?.hasServiceCapability ?? true,
    hasServiceOnCapability: options?.hasServiceOnCapability ?? true,
    callActr: options?.callActr ?? (async () => ({ success: true, payloadBase64: 'AAEC' })),
    serviceCallReplyGraceMs: options?.serviceCallReplyGraceMs,
    serviceEventSource: options?.serviceEventSource,
    serviceStreams: options?.serviceStreams,
    authorizeCapability: options?.authorizeCapability ?? (async () => {}),
    onCapabilityRevoked: options?.onCapabilityRevoked,
    trackServiceEventSubscription: options?.trackServiceEventSubscription,
    writeClipboardText: options?.writeClipboardText ?? (async () => {}),
    setTabTitle: options?.setTabTitle,
    setActiveTopology: options?.setActiveTopology,
    openFilePreview: options?.openFilePreview,
    releaseCachedFile: options?.releaseCachedFile,
    pickFiles: options?.pickFiles,
    saveFile: options?.saveFile,
    recognizeSpeech: options?.recognizeSpeech,
    onVoiceUnavailable: options?.onVoiceUnavailable,
  });
}

test('lets the native renderer arbitrate an upload RPC at its timeout boundary', async () => {
  const uploadId = '12345678-1234-1234-1234-123456789abc';
  const modules = createTestHostModules({
    callActr: async (request) => {
      expect(request.timeoutMs).toBe(1);
      expect(request.upload).toEqual({ action: 'open' });
      await Bun.sleep(10);
      return { success: true, payloadBase64: 'AAEC', uploadId };
    },
  });
  await expect(modules['host:service'].call({ ...input, timeoutMs: 1, upload: { action: 'open' } }))
    .resolves.toEqual({ payloadBase64: 'AAEC', uploadId });
});

test('keeps the JS timeout for ordinary Service RPCs', async () => {
  const modules = createTestHostModules({
    callActr: async () => {
      await Bun.sleep(20);
      return { success: true, payloadBase64: 'AAEC' };
    },
  });
  await expect(modules['host:service'].call({ ...input, timeoutMs: 1 })).rejects.toThrow('timed out');
});

test('lets a native Host return a Service setup error after the RPC budget', async () => {
  const message = 'No usable RPC channel: WebRTC setup failed';
  const modules = createTestHostModules({
    serviceCallReplyGraceMs: 100,
    callActr: async (request) => {
      expect(request.timeoutMs).toBe(1);
      await Bun.sleep(15);
      return { success: false, message };
    },
  });
  await expect(modules['host:service'].call({ ...input, timeoutMs: 1 })).rejects.toThrow(message);
});

test('keeps a watchdog for a native Host that never returns a Service reply', async () => {
  const modules = createTestHostModules({
    serviceCallReplyGraceMs: 5,
    callActr: () => new Promise(() => {}),
  });
  await expect(modules['host:service'].call({ ...input, timeoutMs: 1 }))
    .rejects.toThrow('The Host did not reply to the Service call.');
});

test('rejects stream subscription and cleanup when the native bridge is missing', async () => {
  const streams = createTestHostModules()['host:service-stream'];
  const unavailable = 'The native Service DataStream bridge is unavailable.';
  expect(() => streams.onChunk(() => {})).toThrow(unavailable);
  await expect(streams.unregister({ streamId: 'reply' })).rejects.toThrow(unavailable);
});

test('revoking a pending Service stream releases the late native subscription', async () => {
  let complete!: (id: string) => void;
  let revoke!: () => void;
  const released: string[] = [];
  const stopWatching = { calls: 0 };
  const bridge = new NativeServiceStreams('tab', {
    subscribeServiceStream: () => new Promise((resolve) => { complete = resolve; }),
    unsubscribeServiceEvents: (_tab, id) => { released.push(id); },
  }, () => () => {});
  const modules = createTestHostModules({
    serviceStreams: bridge,
    onCapabilityRevoked: (capability, listener) => {
      expect(capability).toBe('host:service-stream.register');
      revoke = listener;
      return () => { stopWatching.calls += 1; };
    },
  });
  const registration = modules['host:service-stream'].register({ streamId: 'reply' });
  await Promise.resolve();
  expect(revoke).toBeFunction();
  revoke();
  complete('late');
  await expect(registration).rejects.toThrow('cancelled');
  expect(released).toEqual(['late']);
  expect(stopWatching.calls).toBe(1);
});

test('Service stream revocation stops delivery and removes the watcher on unregister', async () => {
  let listener: ((event: unknown) => void) | undefined;
  const watchers = new Set<() => void>();
  const released: string[] = [];
  const received: string[] = [];
  let attempt = 0;
  const bridge = new NativeServiceStreams('tab', {
    subscribeServiceStream: async () => String(++attempt),
    unsubscribeServiceEvents: (_tab, id) => { released.push(id); },
  }, (callback) => {
    listener = callback;
    return () => { listener = undefined; };
  });
  const modules = createTestHostModules({
    serviceStreams: bridge,
    onCapabilityRevoked: (_capability, revoke) => {
      watchers.add(revoke);
      return () => { watchers.delete(revoke); };
    },
  });
  const stream = modules['host:service-stream'];
  const input = { streamId: 'reply' };
  const stop = stream.onChunk(({ sequence }) => received.push(sequence));
  const event = { ...input, tabId: 'tab', subscriptionId: '1', sequence: '1', payloadBase64: '' };
  await stream.register(input);
  listener?.(event);
  expect(watchers.size).toBe(2);
  for (const revoke of watchers) revoke();
  listener?.({ ...event, sequence: '2' });
  await stream.register(input);
  await stream.unregister(input);
  expect(received).toEqual(['1']);
  expect(released).toEqual(['1', '2']);
  expect(watchers.size).toBe(0);
  stop?.();
});

test('checks the runtime grant before subscribing or unregistering a Service stream', async () => {
  let emit!: (event: unknown) => void;
  const received: string[] = [];
  const releases: string[] = [];
  const bridge = new NativeServiceStreams('tab', {
    subscribeServiceStream: async () => 'id',
    unsubscribeServiceEvents: (_tab, id) => { releases.push(id); },
  }, (listener) => {
    emit = listener;
    return () => {};
  });
  const stream = createTestHostModules({ serviceStreams: bridge, authorizeCapability: async (capability) => {
    if (capability !== 'host:service-stream.register') throw new Error('denied');
  } })['host:service-stream'];
  const stop = stream.onChunk((chunk) => received.push(chunk.sequence));
  await stream.register({ streamId: 'reply' });
  emit({ tabId: 'tab', subscriptionId: 'id', streamId: 'reply', sequence: '1', payloadBase64: '' });
  await expect(stream.unregister({ streamId: 'reply' })).rejects.toThrow('denied');
  expect(received).toEqual([]);
  expect(releases).toEqual([]);
  stop?.();
  bridge.dispose();
  expect(releases).toEqual(['id']);
});

test('synchronous Service stream revocation prevents native startup', async () => {
  let attempts = 0;
  const bridge = new NativeServiceStreams('tab', {
    subscribeServiceStream: async () => String(++attempts),
    unsubscribeServiceEvents: () => {},
  }, () => () => {});
  const modules = createTestHostModules({
    serviceStreams: bridge,
    onCapabilityRevoked: (_capability, revoke) => {
      revoke();
      return () => {};
    },
  });
  await expect(modules['host:service-stream'].register({ streamId: 'reply' })).rejects.toThrow('cancelled');
  expect(attempts).toBe(0);
});

test('file export authorizes the save and preserves cancellation', async () => {
  const calls: unknown[] = [];
  const modules = createTestHostModules({
    authorizeCapability: async (name) => { calls.push(name); },
    saveFile: async (input) => { calls.push(input); return { saved: false }; },
  });
  const file = { action: 'finish' as const, name: 'history.zip', transfer: 1, offset: 3 };
  await expect(modules['host:file-export'].save(file)).resolves.toEqual({ saved: false });
  expect(calls).toEqual(['host:file-export.save', file]);
});

test('reference export checks picker and export grants before saving', async () => {
  const calls: string[] = [];
  const modules = createTestHostModules({
    authorizeCapability: async name => { calls.push(name); },
    saveFile: async input => { calls.push(input.action); return { saved: true }; },
  });
  const file = { action: 'reference' as const, fileId: '7b59786d-f4f5-4656-b79f-cc92bb1f44ec' };
  await expect(modules['host:file-export'].save(file)).resolves.toEqual({ saved: true });
  expect(calls).toEqual(['host:file-import.pick', 'host:file-export.save', 'reference']);
});

describe('host:service implementation', () => {
  test('rejects calls when the service capability is not declared', async () => {
    let called = false;
    const hostModules = createHostModules({
      hasServiceCapability: false,
      hasServiceOnCapability: false,
      callActr: async () => {
        called = true;
        return { success: true, payloadBase64: 'AAEC' };
      },
      authorizeCapability: async () => {},
      writeClipboardText: async () => {},
    });

    await expect(hostModules['host:service'].call(input)).rejects.toThrow(
      'service capability'
    );
    expect(called).toBe(false);
  });

  test('returns the response payload and forwards the route', async () => {
    let captured: {
      route: string;
      payloadBase64: string;
      timeoutMs: number;
    } | null = null;
    const hostModules = createHostModules({
      hasServiceCapability: true,
      hasServiceOnCapability: true,
      callActr: async (request) => {
        captured = request;
        return { success: true, payloadBase64: 'AAEC' };
      },
      authorizeCapability: async () => {},
      writeClipboardText: async () => {},
    });

    await expect(hostModules['host:service'].call(input)).resolves.toEqual({
      payloadBase64: 'AAEC',
    });
    expect(captured).toMatchObject({
      route: 'echo.EchoService.Echo',
      timeoutMs: 30_000,
    });
  });

  test('propagates gateway errors', async () => {
    const hostModules = createHostModules({
      hasServiceCapability: true,
      hasServiceOnCapability: true,
      callActr: async () => ({ success: false, message: 'gateway down' }),
      authorizeCapability: async () => {},
      writeClipboardText: async () => {},
    });

    await expect(hostModules['host:service'].call(input)).rejects.toThrow(
      'gateway down'
    );
  });

  test('times out a call that never resolves', async () => {
    const hostModules = createHostModules({
      hasServiceCapability: true,
      hasServiceOnCapability: true,
      callActr: () => new Promise(() => {}),
      authorizeCapability: async () => {},
      writeClipboardText: async () => {},
    });

    await expect(
      hostModules['host:service'].call({ ...input, timeoutMs: 10 })
    ).rejects.toThrow('timed out');
  });

  test('rejects a success response without a payload', async () => {
    const hostModules = createHostModules({
      hasServiceCapability: true,
      hasServiceOnCapability: true,
      callActr: async () => ({ success: true }),
      authorizeCapability: async () => {},
      writeClipboardText: async () => {},
    });

    await expect(hostModules['host:service'].call(input)).rejects.toThrow(
      'Service call failed'
    );
  });

  test('fails closed for tell until implemented', async () => {
    const hostModules = createTestHostModules();

    await expect(hostModules['host:service'].tell(input)).rejects.toThrow(
      'not implemented'
    );
  });

  test('rejects service.on without the service.on capability', () => {
    const hostModules = createTestHostModules({
      hasServiceOnCapability: false,
      serviceEventSource: createTestServiceEventSource(['notes.v1.changed'])
        .source,
    });

    expect(() => hostModules['host:service'].on(() => {})).toThrow(
      'service.on capability'
    );
  });

  test('rejects service.on when no event source is available', () => {
    const hostModules = createTestHostModules({
      serviceEventSource: undefined,
    });

    expect(() => hostModules['host:service'].on(() => {})).toThrow(
      'Service event source is not available'
    );
  });

  test('delivers service events through the event source after authorization', async () => {
    const { source, emit, subscriberCount } = createTestServiceEventSource([
      'notes.v1.changed',
    ]);
    const hostModules = createTestHostModules({ serviceEventSource: source });

    const received: { event: string; payloadBase64: string }[] = [];
    const unsubscribe = hostModules['host:service'].on((event) => {
      received.push(event);
    });

    // Authorization resolves on the next microtask; events before that are dropped.
    emit({ event: 'notes.v1.changed', payloadBase64: 'AAEC' });
    expect(received).toEqual([]);

    await Promise.resolve();
    emit({ event: 'notes.v1.changed', payloadBase64: 'AAEC' });
    expect(received).toEqual([
      { event: 'notes.v1.changed', payloadBase64: 'AAEC' },
    ]);

    unsubscribe?.();
    expect(subscriberCount()).toBe(0);
    emit({ event: 'notes.v1.changed', payloadBase64: 'AAEC' });
    expect(received).toHaveLength(1);
  });

  test('unsubscribes the transport when service.on is revoked', async () => {
    let subscriptions = 0;
    let revoke!: () => void;
    const hostModules = createTestHostModules({
      serviceEventSource: {
        subscribe: () => {
          subscriptions += 1;
          return () => { subscriptions -= 1; };
        },
      },
      onCapabilityRevoked: (_capability, listener) => {
        revoke = listener;
        return () => {};
      },
    });
    hostModules['host:service'].on(() => {});
    await Promise.resolve();

    expect(subscriptions).toBe(1);
    revoke();
    expect(subscriptions).toBe(0);
  });

  test('engine teardown removes both transport and revocation listeners', async () => {
    let transportSubscriptions = 0;
    const revocationListeners = new Set<() => void>();
    const trackedCleanups = new Set<() => void>();
    const hostModules = createTestHostModules({
      serviceEventSource: {
        subscribe: () => {
          transportSubscriptions += 1;
          return () => { transportSubscriptions -= 1; };
        },
      },
      onCapabilityRevoked: (_capability, listener) => {
        revocationListeners.add(listener);
        return () => { revocationListeners.delete(listener); };
      },
      trackServiceEventSubscription: (cleanup) => {
        trackedCleanups.add(cleanup);
        return () => { trackedCleanups.delete(cleanup); };
      },
    });
    const unsubscribe = hostModules['host:service'].on(() => {});
    await Promise.resolve();
    expect(transportSubscriptions).toBe(1);
    expect(revocationListeners.size).toBe(1);
    expect(trackedCleanups.size).toBe(1);

    for (const cleanup of [...trackedCleanups]) cleanup();
    expect(transportSubscriptions).toBe(0);
    expect(revocationListeners.size).toBe(0);
    expect(trackedCleanups.size).toBe(0);

    unsubscribe?.();
    expect(transportSubscriptions).toBe(0);
  });

  test('unsubscribes when service.on authorization is rejected', async () => {
    const { source, emit, subscriberCount } = createTestServiceEventSource([
      'notes.v1.changed',
    ]);
    const hostModules = createTestHostModules({
      serviceEventSource: source,
      authorizeCapability: async () => {
        throw new Error('permission_denied');
      },
    });

    const received: { event: string; payloadBase64: string }[] = [];
    hostModules['host:service'].on((event) => {
      received.push(event);
    });

    // Denial must not briefly open and then close an unauthorized transport.
    expect(subscriberCount()).toBe(0);
    await Promise.resolve();
    expect(subscriberCount()).toBe(0);
    emit({ event: 'notes.v1.changed', payloadBase64: 'AAEC' });
    expect(received).toEqual([]);
  });

  test('cancelling pending service.on authorization never opens the transport', async () => {
    const { source, subscriberCount } = createTestServiceEventSource([
      'notes.v1.changed',
    ]);
    let approve!: () => void;
    const hostModules = createTestHostModules({
      serviceEventSource: source,
      authorizeCapability: () => new Promise<void>((resolve) => {
        approve = resolve;
      }),
    });

    const unsubscribe = hostModules['host:service'].on(() => {});
    expect(subscriberCount()).toBe(0);
    unsubscribe?.();
    approve();
    await Promise.resolve();

    expect(subscriberCount()).toBe(0);
  });

  test('revocation after authorization resolution never opens the transport', async () => {
    let subscribeCalls = 0;
    let revoked = false;
    const hostModules = createTestHostModules({
      serviceEventSource: {
        subscribe: () => {
          subscribeCalls += 1;
          return () => {};
        },
      },
      onCapabilityRevoked: (_capability, listener) => {
        if (revoked) listener();
        return () => {};
      },
    });

    // The authorization promise resolves on a later microtask. The snapshot is
    // revoked before that continuation starts, so attaching the listener must
    // synchronously observe the latest state and prevent subscription startup.
    // Count starts, not net subscriptions: cleanup after an already-opened
    // transport would otherwise hide the regression.
    hostModules['host:service'].on(() => {});
    revoked = true;
    await Promise.resolve();

    expect(subscribeCalls).toBe(0);
  });
});

function encodeVarint(value: number): number[] {
  const out: number[] = [];
  let remaining = value;
  while (remaining >= 0x80) {
    out.push((remaining & 0x7f) | 0x80);
    remaining >>>= 7;
  }
  out.push(remaining);
  return out;
}

function encodeUtf8Ascii(text: string): number[] {
  return Array.from(text, (char) => char.charCodeAt(0) & 0xff);
}

// Minimal protobuf wire encoding for the documented upload chunk request:
//   message UploadChunk {
//     string filename = 1;
//     uint32 sequence = 2;
//     bytes  chunk    = 3;
//     bool   eos      = 4;
//   }
function encodeUploadChunk(input: {
  filename: string;
  sequence: number;
  chunk: Uint8Array;
  eos: boolean;
}): Uint8Array {
  const name = encodeUtf8Ascii(input.filename);
  const header = [
    0x0a, ...encodeVarint(name.length), ...name,
    0x10, ...encodeVarint(input.sequence),
    0x1a, ...encodeVarint(input.chunk.byteLength),
  ];
  const trailer = [0x20, input.eos ? 1 : 0];
  const out = new Uint8Array(header.length + input.chunk.byteLength + trailer.length);
  out.set(header, 0);
  out.set(input.chunk, header.length);
  out.set(trailer, header.length + input.chunk.byteLength);
  return out;
}

describe('host:file-import + fixed route call (attachment upload, plan B)', () => {
  const MAX_REQUEST_BYTES = 64 * 1024;
  const CHUNK_SIZE = 48 * 1024;

  test('uploads complete serialized protobuf requests within the 64 KiB bound', async () => {
    const payload = Uint8Array.from(
      { length: CHUNK_SIZE + 10 },
      (_, index) => index % 256
    );
    const files = [{ name: 'report.bin', base64: encodeBase64(payload) }];
    const calls: Array<{ route: string; requestBytes: number }> = [];
    const dispatch = createHostModuleDispatch(contract, createHostModules({
      hasServiceCapability: true,
      hasServiceOnCapability: false,
      callActr: async ({ route, payloadBase64 }) => {
        const request = decodeBase64(payloadBase64);
        expect(request.byteLength).toBeLessThanOrEqual(MAX_REQUEST_BYTES);
        calls.push({ route, requestBytes: request.byteLength });
        return { success: true, payloadBase64: '' };
      },
      authorizeCapability: async () => {},
      writeClipboardText: async () => {},
      pickFiles: async () => ({ files }),
    }));

    const picked = (await dispatch['host:file-import'].pick({ cache: false })) as FileImportPickOutput;
    const file = picked.files[0];
    if (!('base64' in file)) throw new Error('expected raw file bytes');
    const bytes = decodeBase64(file.base64);
    // The Guest owns chunking: encode each slice as a complete protobuf request
    // (filename/sequence/EOS envelope included) so the decoded serialized
    // request, not just the raw slice, stays within the 64 KiB per-call bound.
    let sequence = 1;
    for (let offset = 0; offset < bytes.byteLength; offset += CHUNK_SIZE) {
      const slice = bytes.subarray(offset, Math.min(offset + CHUNK_SIZE, bytes.byteLength));
      const request = encodeUploadChunk({
        filename: file.name,
        sequence,
        chunk: slice,
        eos: offset + CHUNK_SIZE >= bytes.byteLength,
      });
      await dispatch['host:service'].call({
        route: 'ask.AskService.UploadChunk',
        payloadBase64: encodeBase64(request),
      });
      sequence += 1;
    }

    expect(calls.map((call) => call.route)).toEqual([
      'ask.AskService.UploadChunk',
      'ask.AskService.UploadChunk',
    ]);
    // The first request carries a full chunk plus the protobuf envelope, so it
    // is larger than the raw slice yet still within the decoded request bound;
    // the trailing request holds the final 10-byte remainder.
    expect(calls[0].requestBytes).toBeGreaterThan(CHUNK_SIZE);
    expect(calls[0].requestBytes).toBeLessThanOrEqual(MAX_REQUEST_BYTES);
    expect(calls[1].requestBytes).toBeGreaterThan(10);
    expect(calls[1].requestBytes).toBeLessThanOrEqual(MAX_REQUEST_BYTES);
  });

  test('a raw 64 KiB slice overflows the bound once the protobuf envelope is added', () => {
    // Sizing by the raw slice alone is wrong: the platform bounds the decoded
    // serialized request, so the envelope pushes a 64 KiB slice over the limit.
    const request = encodeUploadChunk({
      filename: 'report.bin',
      sequence: 1,
      chunk: new Uint8Array(MAX_REQUEST_BYTES),
      eos: false,
    });
    expect(request.byteLength).toBeGreaterThan(MAX_REQUEST_BYTES);
  });
});

describe('host:clipboard implementation', () => {
  test('writes text through the host adapter', async () => {
    let written = '';
    const hostModules = createTestHostModules({
      writeClipboardText: async (text) => {
        written = text;
      },
    });

    await hostModules['host:clipboard'].writeText({ text: 'hello' });
    expect(written).toBe('hello');
  });

  test('rejects writes when authorization fails', async () => {
    let called = false;
    const hostModules = createTestHostModules({
      authorizeCapability: async () => {
        throw new Error('permission_required: host:clipboard.write');
      },
      writeClipboardText: async () => {
        called = true;
      },
    });

    await expect(
      hostModules['host:clipboard'].writeText({ text: 'hello' })
    ).rejects.toThrow('permission_required');
    expect(called).toBe(false);
  });

  test('dispatches through the contract boundary', async () => {
    let written = '';
    const dispatch = createHostModuleDispatch(
      contract,
      createTestHostModules({
        writeClipboardText: async (text) => {
          written = text;
        },
      })
    );

    await dispatch['host:clipboard'].writeText({ text: 'hello' });
    expect(written).toBe('hello');
    expect(() => dispatch['host:clipboard'].writeText({ text: 1 })).toThrow(
      'Boundary input validation failed'
    );
  });
});

describe('host:tab implementation', () => {
  test('topology selection is authorized before forwarding directed edges to this tab', async () => {
    const calls: unknown[] = [];
    const host = createTestHostModules({
      authorizeCapability: async name => { calls.push(name); },
      setActiveTopology: async edges => { calls.push(edges); },
    })['host:tab'];
    await host.setActiveTopology({ edges: [['example.com/A', 'example.com/B']] });
    expect(calls).toEqual(['host:tab.setActiveTopology', [['example.com/A', 'example.com/B']]]);
  });

  test('updates the tab title through the host adapter', async () => {
    let title = '';
    const hostModules = createTestHostModules({
      setTabTitle: (value) => {
        title = value;
      },
    });

    await hostModules['host:tab'].setTitle({ title: 'Inbox' });
    expect(title).toBe('Inbox');
  });

  test('rejects title updates when authorization fails', async () => {
    let called = false;
    const hostModules = createTestHostModules({
      authorizeCapability: async () => {
        throw new Error('permission_required: host:tab.setTitle');
      },
      setTabTitle: () => {
        called = true;
      },
    });

    await expect(
      hostModules['host:tab'].setTitle({ title: 'Inbox' })
    ).rejects.toThrow('permission_required');
    expect(called).toBe(false);
  });

  test('fails closed when the host tab title adapter is unavailable', async () => {
    const hostModules = createTestHostModules();

    await expect(
      hostModules['host:tab'].setTitle({ title: 'Inbox' })
    ).rejects.toThrow('unavailable');
  });
});

describe('host:file-import implementation', () => {
  test('authorizes before opening the selected native picker', async () => {
    const calls: unknown[] = [];
    const files = [{ name: 'photo.heic', base64: 'AAEC' }];
    const dispatch = createHostModuleDispatch(contract, createTestHostModules({
      authorizeCapability: async (capability) => { calls.push(capability); },
      pickFiles: async ({ source, multiple }) => {
        calls.push({ source, multiple });
        return { files };
      },
    }));
    await expect(dispatch['host:file-import'].pick({ source: 'photos', multiple: true })).resolves.toEqual({ files });
    expect(calls).toEqual(['host:file-import.pick', { source: 'photos', multiple: true }]);
  });

  test('does not open a native picker when authorization fails', async () => {
    let opened = false;
    const modules = createTestHostModules({
      authorizeCapability: async () => { throw new Error('permission_denied'); },
      pickFiles: async () => { opened = true; return { files: [] }; },
    });
    await expect(modules['host:file-import'].pick({})).rejects.toThrow('permission_denied');
    expect(opened).toBe(false);
  });
});

test('reports unavailable voice features only when called', async () => {
  const notices: string[] = [];
  const modules = createTestHostModules({
    onVoiceUnavailable: message => notices.push(message),
  });
  const stopListening = modules['host:speech'].onStateChange(() => {});
  expect(notices).toEqual([]);

  await expect(modules['host:speech'].recognize({})).rejects.toThrow('Speech recognition is unavailable.');
  await expect(modules['host:tts'].speak({ text: 'Hello' })).rejects.toThrow('Text-to-speech is unavailable.');
  expect(notices).toEqual(['Speech recognition is unavailable.', 'Text-to-speech is unavailable.']);

  stopListening?.();
});

describe('host:speech implementation', () => {
  test('stopping a request during Guest authorization prevents capture after late approval', async () => {
    const grant = Promise.withResolvers<void>();
    let recognitions = 0;
    const modules = createTestHostModules({
      authorizeCapability: () => grant.promise,
      recognizeSpeech: async () => { recognitions += 1; return { text: 'hello' }; },
    });
    const outcome = Promise.resolve(modules['host:speech'].recognize({})).then(
      (result) => ({ result }),
      (error: unknown) => ({ error }),
    );
    await modules['host:speech'].stop();
    grant.resolve();
    expect(await outcome).toMatchObject({ error: { message: 'Speech recognition was cancelled.' } });
    expect(recognitions).toBe(0);
    await expect(modules['host:speech'].recognize({})).resolves.toEqual({ text: 'hello' });
  });

  test('sends interim results only to subscribers on the Guest that started the session', async () => {
    const first = createTestHostModules({
      recognizeSpeech: async (_input, interim) => {
        interim?.({ text: 'interim' });
        return { text: 'final' };
      },
    });
    const second = createTestHostModules();
    const own: unknown[] = [];
    const other: unknown[] = [];
    const unsubscribe = first['host:speech'].onInterimResult((result) => own.push(result));
    second['host:speech'].onInterimResult((result) => other.push(result));

    await expect(first['host:speech'].recognize({})).resolves.toEqual({ text: 'final' });
    expect(own).toEqual([{ text: 'interim' }]);
    expect(other).toEqual([]);
    unsubscribe?.();
    await first['host:speech'].recognize({});
    expect(own).toHaveLength(1);
  });

  test('validates the request, authorizes the Guest and returns only text', async () => {
    const calls: unknown[] = [];
    const dispatch = createHostModuleDispatch(contract, createTestHostModules({
      authorizeCapability: async (capability) => { calls.push(capability); },
      recognizeSpeech: async (input) => {
        calls.push(input);
        return { text: '\u4f60\u597d', nativeDetails: 'internal' };
      },
    }));

    expect(() => dispatch['host:speech'].recognize({ locale: 'invalid/locale' })).toThrow('locale');
    expect(() => dispatch['host:speech'].recognize([])).toThrow('must be an object');
    expect(calls).toEqual([]);
    await expect(dispatch['host:speech'].recognize({ locale: 'zh-CN' })).resolves.toEqual({ text: '\u4f60\u597d' });
    expect(calls).toEqual(['host:speech.recognize', { locale: 'zh-CN' }]);
  });

  test('does not start the recognizer when authorization fails', async () => {
    let started = false;
    const modules = createTestHostModules({
      authorizeCapability: async () => { throw new Error('permission_denied'); },
      recognizeSpeech: async () => { started = true; return { text: 'hello' }; },
    });

    await expect(modules['host:speech'].recognize({})).rejects.toThrow('permission_denied');
    expect(started).toBe(false);
  });
});

describe('placeholder host modules', () => {
  const placeholderCalls: ReadonlyArray<{
    capability: string;
    call: (hostModules: HostModules) => unknown;
  }> = [
    {
      capability: 'host:assets.read',
      call: (hostModules) =>
        hostModules['host:assets'].read({ path: 'assets/a.png' }),
    },
    {
      capability: 'host:notifications.show',
      call: (hostModules) =>
        hostModules['host:notifications'].show({ title: 'Hi' }),
    },
    {
      capability: 'host:camera.capturePhoto',
      call: (hostModules) => hostModules['host:camera'].capturePhoto(),
    },
    {
      capability: 'host:microphone.record',
      call: (hostModules) =>
        hostModules['host:microphone'].record({ durationMs: 1000 }),
    },
    {
      capability: 'host:location.getCurrentPosition',
      call: (hostModules) =>
        hostModules['host:location'].getCurrentPosition(),
    },
    {
      capability: 'host:external-link.open',
      call: (hostModules) =>
        hostModules['host:external-link'].open({
          url: 'https://example.com',
        }),
    },
    {
      capability: 'host:navigate.navigate',
      call: (hostModules) =>
        hostModules['host:navigate'].navigate({ path: '/settings' }),
    },
    {
      capability: 'host:share.share',
      call: (hostModules) => hostModules['host:share'].share({ text: 'hello' }),
    },
    {
      capability: 'host:net.request',
      call: (hostModules) =>
        hostModules['host:net'].request({ url: 'https://example.com' }),
    },
  ];

  test('the implementation map matches the active contract', () => {
    expect(() =>
      createHostModuleDispatch(contract, createTestHostModules())
    ).not.toThrow();
  });

  for (const { capability, call } of placeholderCalls) {
    test(`${capability} throws instead of resolving`, async () => {
      const hostModules = createTestHostModules();
      // The stubs reject asynchronously; wrapping also lets the type stay
      // honest for implementations that are allowed to return synchronously.
      await expect(Promise.resolve().then(() => call(hostModules))).rejects.toThrow(
        `${capability} is not implemented`
      );
    });
  }
});

test('preview checks its own capability before invoking the native adapter', async () => {
  const calls: string[] = [];
  const modules = createTestHostModules({
    authorizeCapability: async capability => { calls.push(capability); throw Error('denied'); },
    openFilePreview: async () => { calls.push('native'); },
  });
  await expect(modules['host:file-import'].openPreview({
    fileId: '12345678-1234-1234-1234-123456789abc', reference: true,
  })).rejects.toThrow('denied');
  expect(calls).toEqual(['host:file-import.openPreview']);
});

test('document preview does not request read access or return native text to the Guest', async () => {
  const calls: string[] = [];
  const fileId = '12345678-1234-1234-1234-123456789abc';
  const modules = createTestHostModules({
    authorizeCapability: async capability => { calls.push(capability); },
    openFilePreview: async (id, reference) => {
      expect([id, reference]).toEqual([fileId, true]);
      calls.push('display');
    },
  });
  const reply = await modules['host:file-import'].openPreview({ fileId, reference: true });
  expect(reply).toBeUndefined();
  expect(calls).toEqual(['host:file-import.openPreview', 'display']);
});

test('preview titles use native picker metadata and expire with the reference', async () => {
  const fileId = '12345678-1234-1234-1234-123456789abc';
  const names: Array<string | undefined> = [];
  const modules = createTestHostModules({
    pickFiles: async () => ({ files: [{ fileId, name: 'draft.PDF', type: 'application/pdf', size: 100 }] }),
    openFilePreview: async (_id, _reference, name) => { names.push(name); },
    releaseCachedFile: async () => {},
  })['host:file-import'];
  await modules.pick({ reference: true });
  await modules.openPreview({ fileId: fileId.toUpperCase(), reference: true });
  await modules.release({ fileId, reference: true });
  await modules.openPreview({ fileId, reference: true });
  expect(names).toEqual(['draft.PDF', undefined]);
});
