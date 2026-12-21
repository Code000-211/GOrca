// Neutral/no-op stubs for the 11 DROP keys and 19 DROP-BACKEND keys defined in
// docs/SLIM_ARCHITECTURE.md and internal/contracts/window_api_classification.go.
// Shapes match upstream/src/renderer/src/web/web-preload-api.ts and upstream
// preload bridges so the unchanged React renderer never crashes on desktop Linux
// (WebKitGTK).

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

/** Creates safe stubs for all 11 DROP keys (zero Go backend services). */
export function createDropOnlyStubs(): Record<DropKey, unknown> {
  return {
    e2e: {
      getConfig: () => ({
        enabled: false,
        fixture: null,
        autoApprove: false,
        disableAnimations: false,
        headless: false,
        exposeStore: false,
        layoutCacheOracle: false,
        userDataDir: null,
        terminalParkingDelayMs: null,
        terminalRetentionLimit: null
      }),
      menuBar: () => Promise.reject(new Error('Native menu bar helper unavailable')),
      isEnabled: resolveFalse,
      getFixture: resolveNull,
      reset: resolveUndefined
    },
    starNag: {
      onShow: () => noopUnsubscribe,
      onHide: () => noopUnsubscribe,
      onRecorderChanged: () => noopUnsubscribe,
      shouldShow: resolveFalse,
      dismiss: resolveUndefined,
      accept: resolveUndefined,
      later: resolveUndefined,
      complete: resolveUndefined,
      disable: resolveUndefined,
      openWeb: resolveUndefined,
      starOrca: resolveFalse,
      forceShow: resolveUndefined,
      agentValueMoment: () => Promise.resolve({ status: 'skipped' as const }),
      showAgentValueMoment: resolveUndefined
    },
    telemetryTrack: () => undefined,
    telemetrySetOptIn: () => resolveUndefined(),
    telemetryGetConsentState: () => Promise.resolve('opted-out' as const),
    telemetryAssignBrowserExtensionsBanner: () => Promise.resolve({ variant: 'control' as const }),
    telemetryAcknowledgeBanner: () => resolveUndefined(),
    diagnostics: {
      getStatus: () =>
        Promise.resolve({
          localFileEnabled: false,
          bundleEnabled: false,
          traceFilePath: '',
          traceFamilySize: 0
        }),
      collectBundle: () => Promise.reject(new Error('Diagnostics bundles are unavailable.')),
      openBundlePreview: () => Promise.reject(new Error('Diagnostics preview is unavailable.')),
      discardBundlePreview: resolveUndefined,
      uploadBundle: () => Promise.reject(new Error('Diagnostics upload is unavailable.')),
      deleteBundle: () => Promise.reject(new Error('Diagnostics delete is unavailable.')),
      readFrameWindowState: () => Promise.reject(new Error('Frame diagnostics are unavailable.')),
      getSnapshot: resolveNull,
      exportReport: resolveNull,
      onUpdated: noopUnsubscribe
    },
    crashReports: {
      getLatestPending: resolveNull,
      getLatestReport: resolveNull,
      dismiss: resolveNull,
      recordRendererError: () => Promise.resolve({ ok: true, report: null, deduped: true }),
      recordBreadcrumb: noop,
      submit: () =>
        Promise.resolve({
          ok: false,
          status: null,
          error: 'Crash reporting is disabled.'
        }),
      copyLatestDiagnostics: () =>
        Promise.resolve({
          ok: false,
          error: 'Crash reporting is disabled.'
        }),
      readHeapStatistics: () => null,
      list: resolveEmptyArray,
      clear: resolveUndefined,
      getStatus: () => Promise.resolve({ enabled: false })
    },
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

/** Creates safe stubs for all 19 DROP-BACKEND keys (desktop Linux first). */
export function createDropBackendStubs(): Record<DropBackendKey, unknown> {
  const cliStatus = {
    platform: 'linux' as const,
    commandName: 'orca-ide' as const,
    commandPath: null,
    pathDirectory: null,
    pathConfigured: false,
    launcherPath: null,
    installMethod: null,
    supported: false,
    state: 'unsupported' as const,
    currentTarget: null,
    unsupportedReason: 'launch_mode_unavailable' as const,
    detail: 'CLI registration is managed by orcad.'
  }

  const desktopOnlyUpdaterMsg =
    'Linux package install recovery is only available in packaged desktop builds.'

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
      preview: (projectId?: string) =>
        Promise.resolve({
          projectId: projectId ?? '',
          distro: null,
          repos: [],
          blockers: [{ kind: 'not-wsl-runtime' as const }]
        }),
      convert: () =>
        Promise.resolve({
          ok: false as const,
          outcome: 'refused' as const,
          blockers: [{ kind: 'not-wsl-runtime' as const }]
        }),
      repairWorktrees: () => Promise.resolve({ outcome: 'failed' as const, detail: 'unavailable' }),
      alignLineEndings: resolveEmptyArray,
      mappedDrives: (letters?: readonly string[]) =>
        Promise.resolve((letters ?? []).map((letter) => ({ letter, share: null }))),
      ackRetiredNotices: resolveUndefined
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
    orcaUninstall: {
      isSupported: resolveFalse,
      uninstall: () => Promise.resolve({ ok: false }),
      getPlan: () =>
        Promise.resolve({
          planId: '',
          installKind: 'unknown' as const,
          steps: [],
          canUninstall: false
        }),
      commitPlan: () =>
        Promise.resolve({
          ok: false,
          completedSteps: [],
          failedStep: null,
          error: 'Uninstall is unavailable in this build.'
        }),
      runStep: () =>
        Promise.resolve({
          ok: false,
          completedSteps: [],
          failedStep: null,
          error: 'Uninstall is unavailable in this build.'
        }),
      finish: resolveNull
    },
    agentCliAutoUpdate: {
      isEnabled: resolveFalse,
      setEnabled: resolveFalse,
      checkNow: resolveNull,
      getState: () =>
        Promise.resolve({
          enabled: false,
          pendingPrompt: null,
          lastCheckedAt: null,
          updates: []
        }),
      evaluate: resolveUndefined,
      claimPrompt: () => Promise.resolve({ claimed: false }),
      onChanged: noopUnsubscribe
    },
    updater: {
      getVersion: () => Promise.resolve('0.0.0-desktop'),
      getStatus: () => Promise.resolve({ state: 'idle' as const, available: false }),
      check: resolveUndefined,
      checkForUpdates: resolveNull,
      download: resolveUndefined,
      downloadUpdate: resolveFalse,
      installUpdate: resolveFalse,
      quitAndInstall: () => Promise.resolve({ accepted: false, reason: 'unsupported-install' as const }),
      getInstallReadiness: () => Promise.resolve({ ok: false, reason: 'unsupported-install' as const }),
      dismissNudge: resolveUndefined,
      dismissAvailableUpdate: resolveUndefined,
      snoozeRequiredUpdate: resolveUndefined,
      getLinuxPackageInstallInstructions: () => Promise.reject(new Error(desktopOnlyUpdaterMsg)),
      showLinuxPackage: () => Promise.reject(new Error(desktopOnlyUpdaterMsg)),
      listBuilds: (channel?: string) =>
        Promise.resolve({
          ok: false,
          channel,
          message: 'Switching builds is not available in this build.'
        }),
      onStatus: () => noopUnsubscribe,
      onStatusChanged: noopUnsubscribe,
      onClearDismissal: () => noopUnsubscribe
    },
    cli: {
      isInstalled: resolveFalse,
      uninstall: resolveFalse,
      getInstallStatus: () => Promise.resolve(cliStatus),
      install: () => Promise.resolve({ ...cliStatus, ok: false }),
      remove: () => Promise.resolve(cliStatus),
      getWslInstallStatus: () => Promise.resolve(cliStatus),
      installWsl: () => Promise.resolve(cliStatus),
      removeWsl: () => Promise.resolve(cliStatus)
    },
    codexConfigSync: {
      status: () => Promise.resolve({ state: 'synced' as const, reason: null, systemConfigPath: '' })
    },
    macosTccPrompts: {
      request: () => Promise.resolve('unsupported' as const),
      getStatus: () => Promise.resolve('unsupported' as const),
      onThreshold: () => noopUnsubscribe,
      consumePending: resolveNull,
      acknowledgePending: resolveUndefined,
      releasePending: resolveUndefined,
      dismiss: resolveUndefined
    },
    developerPermissions: {
      getStatus: resolveEmptyArray,
      request: (args?: { id?: string }) =>
        Promise.resolve({
          id: args?.id ?? '',
          status: 'unsupported' as const,
          openedSystemSettings: false
        }),
      openSettings: resolveUndefined,
      testLocalNetworkConnection: (args?: { host?: string; port?: number }) =>
        Promise.resolve({
          ok: false,
          host: args?.host ?? '',
          port: args?.port ?? 0,
          testedAt: Date.now(),
          failure: 'unsupported' as const
        })
    },
    computerUsePermissions: {
      getStatus: () =>
        Promise.resolve({
          platform: 'linux' as const,
          helperAppPath: null,
          helperUnavailableReason: 'unsupported_platform',
          bundleId: null,
          permissions: []
        }),
      openSetup: () =>
        Promise.resolve({
          platform: 'linux' as const,
          helperAppPath: null,
          openedSettings: false,
          launchedHelper: false,
          nextStep: 'Computer-use permissions are not supported on this shell.'
        }),
      reset: () =>
        Promise.resolve({
          platform: 'linux' as const,
          helperAppPath: null,
          helperUnavailableReason: 'unsupported_platform',
          bundleId: null,
          permissions: []
        }),
      request: () => Promise.resolve('unsupported' as const)
    },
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
