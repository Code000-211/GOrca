// Neutral/no-op stubs for the 11 DROP keys and 19 DROP-BACKEND keys defined in
// docs/SLIM_ARCHITECTURE.md and internal/contracts/window_api_classification.go.
// Shapes match upstream/src/renderer/src/web/web-preload-api.ts so the
// unchanged React renderer never crashes on desktop Linux (WebKitGTK).

export type Unsubscribe = () => void

const noop = (): void => {}
const noopUnsubscribe = (): Unsubscribe => noop
const resolveUndefined = <T = undefined>(): Promise<T> => Promise.resolve(undefined as T)
const resolveFalse = (): Promise<boolean> => Promise.resolve(false)
const resolveNull = <T = null>(): Promise<T | null> => Promise.resolve(null)
const resolveEmptyArray = <T = unknown>(): Promise<T[]> => Promise.resolve([])

export const DROP_KEYS = [
  'e2e',
  'starNag',
  'telemetryTrack',
  'telemetrySetOptIn',
  'telemetryGetConsentState',
  'telemetryAssignBrowserExtensionsBanner',
  'telemetryAcknowledgeBanner',
  'diagnostics',
  'crashReports',
  'feedback',
  'stats'
] as const

export const DROP_BACKEND_KEYS = [
  'legacyRelayBridge',
  'backgroundWorker',
  'plainSsh',
  'oauthLoopback',
  'wslMove',
  'wslDriveProject',
  'wslDriveUnc',
  'pwsh',
  'gitBash',
  'memory',
  'orcaUninstall',
  'agentCliAutoUpdate',
  'updater',
  'cli',
  'codexConfigSync',
  'macosTccPrompts',
  'developerPermissions',
  'computerUsePermissions',
  'wsl'
] as const

export type DropKey = (typeof DROP_KEYS)[number]
export type DropBackendKey = (typeof DROP_BACKEND_KEYS)[number]

/** Creates safe 1-line stubs for all 11 DROP keys (zero Go backend services). */
export function createDropOnlyStubs(): Record<DropKey, unknown> {
  return {
    e2e: { isEnabled: resolveFalse, getFixture: resolveNull, reset: resolveUndefined },
    starNag: { shouldShow: resolveFalse, dismiss: resolveUndefined, accept: resolveUndefined },
    telemetryTrack: () => undefined,
    telemetrySetOptIn: () => resolveUndefined(),
    telemetryGetConsentState: () => Promise.resolve('opted-out' as const),
    telemetryAssignBrowserExtensionsBanner: () => Promise.resolve({ variant: 'control' as const }),
    telemetryAcknowledgeBanner: () => resolveUndefined(),
    diagnostics: {
      collectBundle: resolveNull,
      getSnapshot: resolveNull,
      exportReport: resolveNull,
      onUpdated: noopUnsubscribe
    },
    crashReports: { list: resolveEmptyArray, clear: resolveUndefined, getStatus: () => Promise.resolve({ enabled: false }) },
    feedback: { submit: () => Promise.resolve({ ok: false, reason: 'disabled' as const }) },
    stats: {
      getSummary: () =>
        Promise.resolve({
          totalAgentsSpawned: 0,
          totalPRsCreated: 0,
          totalAgentTimeMs: 0,
          firstEventAt: null
        })
    }
  }
}

/** Creates safe 1-line stubs for all 19 DROP-BACKEND keys (desktop Linux first). */
export function createDropBackendStubs(): Record<DropBackendKey, unknown> {
  return {
    legacyRelayBridge: { isAvailable: resolveFalse, connect: resolveUndefined, disconnect: resolveUndefined },
    backgroundWorker: { isAvailable: resolveFalse, ping: resolveFalse, restart: resolveUndefined },
    plainSsh: { isAvailable: resolveFalse, open: () => Promise.resolve({ ok: false, code: 'unavailable' as const }) },
    oauthLoopback: { isAvailable: resolveFalse, start: resolveNull, cancel: resolveUndefined },
    wslMove: {
      listPendingRendererRewrites: resolveEmptyArray,
      recordStoreRewritten: () => Promise.resolve({ recorded: false, reason: 'gated-off' as const }),
      preview: () => Promise.resolve({ outcome: 'refused' as const, code: 'wsl_move_unavailable' as const }),
      start: () => Promise.resolve({ outcome: 'refused' as const, code: 'wsl_move_unavailable' as const }),
      cancel: resolveFalse,
      listUnfinished: resolveEmptyArray,
      distroRegistrations: resolveNull,
      isRunning: resolveFalse,
      repairWindowsGitWorktrees: () => Promise.resolve({ outcome: 'failed' as const, detail: 'unavailable' }),
      onProgress: noopUnsubscribe,
      listOrchestrator: resolveEmptyArray,
      orchestratorUserAction: resolveNull,
      orchestratorProjectOpened: resolveUndefined,
      onOrchestratorStatus: noopUnsubscribe,
      onOrchestratorSleptPanesRequest: noopUnsubscribe,
      answerOrchestratorSleptPanes: resolveUndefined
    },
    wslDriveProject: {
      listPending: resolveEmptyArray,
      convert: () => Promise.resolve({ outcome: 'refused' as const, blockers: [] })
    },
    wslDriveUnc: {
      convert: () => Promise.resolve({ outcome: 'refused' as const, blockers: [] }),
      listPendingRendererRewrites: resolveEmptyArray,
      recordStoreRewritten: () => Promise.resolve({ recorded: false, reason: 'gated-off' as const })
    },
    pwsh: { isAvailable: resolveFalse },
    gitBash: { isAvailable: resolveFalse },
    memory: {
      getSnapshot: resolveNull,
      readPerfNoticeSignals: resolveNull,
      countHiddenBrowserPages: () => Promise.resolve(0),
      resourceWindowVisible: () => Promise.resolve(true),
      onResourceWindowVisibility: noopUnsubscribe
    },
    orcaUninstall: { isSupported: resolveFalse, uninstall: () => Promise.resolve({ ok: false }) },
    agentCliAutoUpdate: { isEnabled: resolveFalse, setEnabled: resolveFalse, checkNow: resolveNull },
    updater: {
      getStatus: () => Promise.resolve({ state: 'idle' as const, available: false }),
      checkForUpdates: resolveNull,
      downloadUpdate: resolveFalse,
      installUpdate: resolveFalse,
      onStatusChanged: noopUnsubscribe
    },
    cli: { isInstalled: resolveFalse, install: () => Promise.resolve({ ok: false }), uninstall: resolveFalse },
    codexConfigSync: {
      status: () => Promise.resolve({ state: 'synced' as const, reason: null, systemConfigPath: '' })
    },
    macosTccPrompts: { request: () => Promise.resolve('unsupported' as const), getStatus: () => Promise.resolve('unsupported' as const) },
    developerPermissions: { request: () => Promise.resolve('unsupported' as const), getStatus: () => Promise.resolve('unsupported' as const) },
    computerUsePermissions: { request: () => Promise.resolve('unsupported' as const), getStatus: () => Promise.resolve('unsupported' as const) },
    wsl: {
      isAvailable: resolveFalse,
      listDistros: resolveEmptyArray,
      confirmUnregisteredDistro: resolveFalse,
      resolveMappedDrivePath: resolveNull
    }
  }
}

/** Combined map of all 30 stubbed keys (11 DROP + 19 DROP-BACKEND). */
export function createDropStubs(): Record<DropKey | DropBackendKey, unknown> {
  return {
    ...createDropOnlyStubs(),
    ...createDropBackendStubs()
  }
}
