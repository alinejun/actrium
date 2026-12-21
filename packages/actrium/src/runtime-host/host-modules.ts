import type { HostModulesImplementation } from 'keel/contract';

import type {
  ActriumContract,
  ClipboardWriteTextInput,
  TabSetTitleInput,
  LocalStorageKeyInput,
  LocalStorageReplaceInput,
  LocalStorageSetInput,
  FileImportPickInput,
  FileImportPickOutput,
  FileReadInput,
  ServiceCallInput,
  ServiceEvent,
  ServiceTellInput,
  SpeechInterimHandler,
  SpeechRecognizeInput,
  SpeechRecognizeOutput,
  SpeechStateHandler,
} from './contract';
import type { ServiceUploadFile, ServiceUploadId } from './contract';
import type { FrontCapability } from './capabilities';
import type { LocalStorageCall } from './local-storage';
import type { ServiceEventSource } from './service-events';
import type { NativeServiceStreams } from './service-streams';
import type { GuestTTS } from './guest-tts';

export type ServiceCallRequest = ServiceCallInput;

export type ServiceCallResult = {
  success: boolean;
  payloadBase64?: string;
  uploadId?: string;
  message?: string;
};

export type ActrCall = (request: {
  requestId: string;
  route: string;
  payloadBase64: string;
  timeoutMs: number;
  upload?: ServiceCallInput['upload'];
}) => Promise<ServiceCallResult>;

/**
 * The implementation map is derived from the contract, so a module that is
 * declared there cannot be skipped here (TypeScript and the runtime
 * `assertImplementationMatchesContract` both enforce it).
 */
export type HostModules = HostModulesImplementation<ActriumContract>;

/** Methods with a real Host implementation, excluding throwing placeholders. */
export const HOST_SUPPORTED_METHODS: Readonly<Record<string, ReadonlySet<string>>> = {
  'host:service': new Set(['call', 'on']),
  'host:service-stream': new Set(['register', 'unregister', 'onChunk', 'send', 'closeUpload']),
  'host:clipboard': new Set(['writeText']),
  'host:tab': new Set(['setTitle', 'setActiveTopology']),
  'host:local-storage': new Set(['getItem', 'setItem', 'removeItem', 'replaceItems']),
  'host:speech': new Set(['recognize', 'onInterimResult', 'stop', 'onStateChange']),
  'host:tts': new Set(['speak', 'stop']),
  'host:file-import': new Set(['pick', 'openPreview', 'release', 'read', 'thumbnail']),
  'host:file-export': new Set(['save']),
};

/** Modules with a real Host implementation, not just a contract declaration. */
export const HOST_SUPPORTED_MODULES: ReadonlySet<string> = new Set(
  Object.keys(HOST_SUPPORTED_METHODS)
);

function notImplemented(moduleId: string, exportName: string): Error {
  return new Error(`${moduleId}.${exportName} is not implemented`);
}

// `callActr` is expected to resolve with a failure result instead of
// rejecting after the race settles. HostHttpHandler catches transport errors,
// so a late rejection cannot surface as an unhandled rejection here.
function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  message = `Service call timed out after ${timeoutMs} ms`
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(message)), timeoutMs);
  });
  return Promise.race([promise, timeout]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
  });
}

/**
 * Host-side implementations for the Guest contract. Keel validates this map
 * against the contract at Engine construction time, so a missing capability
 * fails closed before the Guest bundle runs.
 *
 * Placeholder methods throw and stay out of the supported capability sets.
 */
export function createHostModules(options: {
  hasServiceCapability: boolean;
  hasServiceOnCapability: boolean;
  callActr: ActrCall;
  /** Give a native Host time to return its deadline or setup error over IPC. */
  serviceCallReplyGraceMs?: number;
  serviceEventSource?: ServiceEventSource;
  serviceStreams?: NativeServiceStreams;
  sendServiceUpload?: (input: ServiceUploadFile) => Promise<void>;
  closeServiceUpload?: (input: ServiceUploadId) => Promise<void>;
  authorizeCapability: (capability: FrontCapability) => Promise<void>;
  onCapabilityRevoked?: (
    capability: FrontCapability,
    listener: () => void
  ) => () => void;
  /** Track the complete Guest cleanup for engine reload/tab teardown. */
  trackServiceEventSubscription?: (cleanup: () => void) => () => void;
  writeClipboardText: (text: string) => Promise<void>;
  setActiveTopology?: (edges: [string, string][]) => Promise<void>;
  /** Runtime tab title update, analogous to `document.title`. */
  setTabTitle?: (title: string) => void | Promise<void>;
  localStorage?: LocalStorageCall;
  pickFiles?: (input: FileImportPickInput) => Promise<FileImportPickOutput>;
  saveFile?: HostModules['host:file-export']['save'];
  openFilePreview?: (fileId: string, reference?: boolean, name?: string) => Promise<void>;
  releaseCachedFile?: (fileId: string, reference?: boolean) => Promise<void>;
  readFile?: (input: FileReadInput) => Promise<string>;
  fileThumbnail?: (fileId: string) => Promise<string | null>;
  recognizeSpeech?: (
    input: SpeechRecognizeInput, onInterim?: SpeechInterimHandler, onState?: SpeechStateHandler
  ) => Promise<SpeechRecognizeOutput>;
  stopSpeech?: () => Promise<void>;
  tts?: GuestTTS;
  onVoiceUnavailable?: (message: string) => void;
}): HostModules {
  const previewNames = new Map<string, string>();
  let requestSequence = 0;
  const voiceUnavailable = (message: string): Error => {
    options.onVoiceUnavailable?.(message);
    return new Error(message);
  };
  const localStorage: LocalStorageCall = async (operation, input) => {
    await options.authorizeCapability(`host:local-storage.${operation}`);
    if (!options.localStorage) throw new Error('The host local storage module is unavailable.');
    return options.localStorage(operation, input);
  };
  let cancelSpeechAuthorization: (() => void) | undefined;
  const speechListeners = new Set<SpeechInterimHandler>();
  const speechStateListeners = new Set<SpeechStateHandler>();
  const emitSpeechInterim: SpeechInterimHandler = (result) => {
    for (const listener of speechListeners) listener(result);
  };
  const emitSpeechState: SpeechStateHandler = (state) => {
    for (const listener of speechStateListeners) listener(state);
  };
  const requireServiceStreams = () => {
    if (!options.serviceStreams) throw new Error('The native Service DataStream bridge is unavailable.');
    return options.serviceStreams;
  };

  function subscribeWithAuthorization<Event>(
    capability: FrontCapability,
    subscribe: (listener: (event: Event) => void) => () => void,
    handler: (event: Event) => void
  ): () => void {
    // Authorize before opening the native or HTTP transport. The cleanup
    // handle remains synchronous and also cancels a pending authorization.
    let disposed = false;
    let unsubscribeTransport: (() => void) | undefined;
    let stopWatchingRevocation: (() => void) | undefined;
    let stopTracking: (() => void) | undefined;
    const cleanup = () => {
      if (disposed) return;
      disposed = true;
      stopWatchingRevocation?.();
      stopWatchingRevocation = undefined;
      stopTracking?.();
      stopTracking = undefined;
      unsubscribeTransport?.();
      unsubscribeTransport = undefined;
    };
    const untrack = options.trackServiceEventSubscription?.(cleanup);
    if (disposed) untrack?.();
    else stopTracking = untrack;
    void options.authorizeCapability(capability).then(
      () => {
        if (disposed) return;
        // Attach revocation before startup. `onCapabilityRevoked` checks
        // the latest snapshot synchronously, so a revoke that landed while
        // authorization was resolving cannot open the transport.
        const stopWatching = options.onCapabilityRevoked?.(capability, cleanup);
        if (disposed) {
          stopWatching?.();
          return;
        }
        stopWatchingRevocation = stopWatching;
        try {
          unsubscribeTransport = subscribe((event) => {
            if (disposed) return;
            try {
              handler(event);
            } catch (error) {
              console.warn('[Actrium] Service event handler failed:', error);
            }
          });
          if (disposed) {
            unsubscribeTransport?.();
            unsubscribeTransport = undefined;
          }
        } catch (error) {
          console.warn('[Actrium] Service event subscription failed:', error);
          cleanup();
        }
      },
      (error) => {
        console.warn('[Actrium] Service subscription authorization rejected:', error);
        cleanup();
      }
    );

    return cleanup;
  }

  return {
    'host:service': {
      call: async (input: ServiceCallInput) => {
        if (!options.hasServiceCapability) {
          throw new Error(
            'The application does not declare the service capability.'
          );
        }
        if (input.upload) await options.authorizeCapability('host:service-stream.send');
        requestSequence += 1;
        const timeoutMs = input.timeoutMs ?? 30_000;
        const call = options.callActr({
          requestId: `service-${Date.now()}-${requestSequence}`,
          route: input.route,
          payloadBase64: input.payloadBase64,
          timeoutMs,
          ...(input.upload === undefined ? {} : { upload: input.upload }),
        });
        // The native renderer owns upload timeouts and releases late upload opens.
        const graceMs = options.serviceCallReplyGraceMs;
        const result = await (input.upload ? call : withTimeout(
          call,
          timeoutMs + (graceMs ?? 0),
          graceMs === undefined ? undefined : 'The Host did not reply to the Service call.'
        ));
        if (!result.success || typeof result.payloadBase64 !== 'string') {
          throw new Error(result.message ?? 'Service call failed');
        }
        return {
          payloadBase64: result.payloadBase64,
          ...(result.uploadId === undefined ? {} : { uploadId: result.uploadId }),
        };
      },
      tell: async (_input: ServiceTellInput) => {
        throw notImplemented('host:service', 'tell');
      },
      on: (handler: (event: ServiceEvent) => void) => {
        if (!options.hasServiceOnCapability) {
          throw new Error(
            'The application does not declare the service.on capability.'
          );
        }
        if (!options.serviceEventSource) {
          throw new Error('Service event source is not available.');
        }

        return subscribeWithAuthorization(
          'service.on', (listener) => options.serviceEventSource!.subscribe(listener), handler
        );
      },
    },
    'host:service-stream': {
      send: async (input) => {
        await options.authorizeCapability('host:service-stream.send');
        if (!options.sendServiceUpload) throw new Error('The native Service upload bridge is unavailable.');
        await options.sendServiceUpload(input);
      },
      closeUpload: async (input) => {
        await options.authorizeCapability('host:service-stream.closeUpload');
        if (!options.closeServiceUpload) throw new Error('The native Service upload bridge is unavailable.');
        await options.closeServiceUpload(input);
      },
      register: async ({ streamId }) => {
        await options.authorizeCapability('host:service-stream.register');
        await requireServiceStreams().register(streamId, (revoke) =>
          options.onCapabilityRevoked?.('host:service-stream.register', revoke),
        );
      },
      unregister: async ({ streamId }) => {
        await options.authorizeCapability('host:service-stream.unregister');
        requireServiceStreams().unregister(streamId);
      },
      onChunk: (handler) => {
        const streams = requireServiceStreams();
        return subscribeWithAuthorization(
          'host:service-stream.onChunk', (listener) => streams.subscribe(listener), handler
        );
      },
    },
    'host:assets': {
      read: async () => {
        throw notImplemented('host:assets', 'read');
      },
    },
    'host:clipboard': {
      writeText: async (input: ClipboardWriteTextInput) => {
        await options.authorizeCapability('host:clipboard.write');
        await options.writeClipboardText(input.text);
      },
    },
    'host:tab': {
      setActiveTopology: async ({ edges }) => {
        await options.authorizeCapability('host:tab.setActiveTopology');
        if (!options.setActiveTopology) throw new Error('No application topology for this tab.');
        await options.setActiveTopology(edges);
      },
      setTitle: async (input: TabSetTitleInput) => {
        await options.authorizeCapability('host:tab.setTitle');
        if (!options.setTabTitle) {
          throw new Error('The host tab title module is unavailable.');
        }
        await options.setTabTitle(input.title);
      },
    },
    'host:local-storage': {
      getItem: (input: LocalStorageKeyInput) => localStorage('getItem', input),
      setItem: async (input: LocalStorageSetInput) => {
        await localStorage('setItem', input);
      },
      removeItem: async (input: LocalStorageKeyInput) => {
        await localStorage('removeItem', input);
      },
      replaceItems: async (input: LocalStorageReplaceInput) => {
        await localStorage('replaceItems', input);
      },
    },
    'host:notifications': {
      show: async () => {
        throw notImplemented('host:notifications', 'show');
      },
    },
    'host:camera': {
      capturePhoto: async () => {
        throw notImplemented('host:camera', 'capturePhoto');
      },
    },
    'host:microphone': {
      record: async () => {
        throw notImplemented('host:microphone', 'record');
      },
    },
    'host:speech': {
      recognize: async (input) => {
        if (!options.recognizeSpeech) throw voiceUnavailable('Speech recognition is unavailable.');
        if (cancelSpeechAuthorization) throw new Error('Speech recognition is already in progress.');
        const cancellation = new Error('Speech recognition was cancelled.');
        let cancel!: () => void;
        const interrupted = new Promise<never>((_, reject) => { cancel = () => reject(cancellation); });
        cancelSpeechAuthorization = cancel;
        try {
          await Promise.race([options.authorizeCapability('host:speech.recognize'), interrupted]);
          if (cancelSpeechAuthorization !== cancel) throw cancellation;
        } finally {
          if (cancelSpeechAuthorization === cancel) cancelSpeechAuthorization = undefined;
        }
        return options.recognizeSpeech(input, speechListeners.size ? emitSpeechInterim : undefined, emitSpeechState);
      },
      onInterimResult: (handler) => {
        speechListeners.add(handler);
        return () => { speechListeners.delete(handler); };
      },
      stop: () => {
        const cancel = cancelSpeechAuthorization;
        if (!cancel) return options.stopSpeech?.();
        cancelSpeechAuthorization = undefined;
        cancel();
      },
      onStateChange: (handler) => {
        speechStateListeners.add(handler);
        return () => { speechStateListeners.delete(handler); };
      },
    },
    'host:tts': {
      speak: async (input) => {
        if (!options.tts) throw voiceUnavailable('Text-to-speech is unavailable.');
        return options.tts.speak(input);
      },
      stop: async () => {
        if (!options.tts) throw new Error('Text-to-speech is unavailable.');
        await options.tts.stop();
      },
    },
    'host:location': {
      getCurrentPosition: async () => {
        throw notImplemented('host:location', 'getCurrentPosition');
      },
    },
    'host:external-link': {
      open: async () => {
        throw notImplemented('host:external-link', 'open');
      },
    },
    'host:navigate': {
      navigate: async () => {
        throw notImplemented('host:navigate', 'navigate');
      },
    },
    'host:file-import': {
      pick: async (input) => {
        if (!options.pickFiles) throw new Error('The host file picker is unavailable.');
        await options.authorizeCapability('host:file-import.pick');
        const selected = await options.pickFiles(input);
        if (selected.files.some((file) => ('fileId' in file) !== Boolean(input.cache || input.reference))) {
          throw new Error('The file picker returned a different attachment representation.');
        }
        for (const file of selected.files) {
          if ('fileId' in file) previewNames.set(file.fileId.toLowerCase(), file.name);
        }
        return selected;
      },
      read: async (input) => {
        await options.authorizeCapability('host:file-import.read');
        if (!options.readFile) throw new Error('The selected file reader is unavailable.');
        return options.readFile(input);
      },
      thumbnail: async ({ fileId }) => {
        await options.authorizeCapability('host:file-import.thumbnail');
        if (!options.fileThumbnail) throw new Error('The selected file thumbnail is unavailable.');
        return options.fileThumbnail(fileId);
      },
      openPreview: async ({ fileId, reference }) => {
        await options.authorizeCapability('host:file-import.openPreview');
        if (!options.openFilePreview) throw new Error('The attachment preview is unavailable.');
        await options.openFilePreview(fileId, reference, previewNames.get(fileId.toLowerCase()));
      },
      release: async ({ fileId, reference }) => {
        await options.authorizeCapability('host:file-import.release');
        if (!options.releaseCachedFile) throw new Error('The attachment cache is unavailable.');
        if (reference === undefined) await options.releaseCachedFile(fileId);
        else await options.releaseCachedFile(fileId, reference);
        previewNames.delete(fileId.toLowerCase());
      },
    },
    'host:file-export': {
      save: async (input) => {
        if (input.action === 'reference') await options.authorizeCapability('host:file-import.pick');
        await options.authorizeCapability('host:file-export.save');
        if (!options.saveFile) throw new Error('The host file export module is unavailable.');
        return options.saveFile(input);
      },
    },
    'host:share': {
      share: async () => {
        throw notImplemented('host:share', 'share');
      },
    },
    'host:net': {
      request: async () => {
        throw notImplemented('host:net', 'request');
      },
    },
  };
}
