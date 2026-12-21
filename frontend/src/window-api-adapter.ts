// Thin desktop window.api (PreloadApi) adapter implementing all 107 top-level
// keys defined in internal/contracts/window_api_classification.go:
//   - 62 Active keys routed to orcad Protocol v3 RPC / Wails v3 shell bindings
//   - 15 Consolidated keys (5 -> usage.call, 10 -> accounts.*)
//   - 19 DropBackend keys + 11 Drop keys from ./drop-stubs.ts
//
// Option-C browser panes stream over the 0x62 binary screencast protocol
// matching internal/browser/screencast/protocol.go byte-for-byte.

import {
  DROP_BACKEND_KEYS,
  DROP_KEYS,
  createDropStubs,
  type Unsubscribe
} from './drop-stubs.ts'
import {
  adaptFileDropPath,
  getBootState,
  readBootSettingsSync
} from './webkitgtk-polyfills.ts'

export type EventListener<T = unknown> = (payload: T) => void

export const WAILS_BRIDGE_FQN_PREFIX =
  'github.com/Code000-211/GORCA/internal/app/shell.Bridge.'

export interface ShellTransport {
  invoke: (method: string, params?: unknown) => Promise<unknown>
  subscribe: (event: string, listener: EventListener) => Unsubscribe
  sendBinary?: (channel: number, frame: Uint8Array, targetId?: string) => Promise<void>
  openExternalUrl?: (url: string) => Promise<void>
  showOpenDialog?: (options?: Record<string, unknown>) => Promise<string[]>
  showSaveDialog?: (options?: Record<string, unknown>) => Promise<string>
  clipboardRead?: () => Promise<string>
  clipboardWrite?: (text: string) => Promise<void>
  notify?: (payload: { id?: string; title: string; body?: string }) => Promise<void>
  // Optional direct Wails v3 Bridge hooks for T-12 multi-window PTY ownership.
  ownershipClaim?: (ptyId: string, windowKey: string) => Promise<unknown>
  ownershipRelease?: (ptyId: string, windowKey: string) => Promise<unknown>
  ownershipBeginMove?: (ptyId: string, fromWindow: string, toWindow: string) => Promise<unknown>
  ownershipCommitMove?: (ticket: unknown) => Promise<unknown>
  ownershipAbortMove?: (ticket: unknown) => Promise<unknown>
  ownershipRehydrate?: (windowKey: string) => Promise<unknown>
  windowKey?: string
  windowKind?: 'main' | 'popout' | 'space'
  schemeBase?: string
}

export const ACTIVE_KEYS = [
  'app',
  'orcaProfiles',
  'platform',
  'repos',
  'projects',
  'projectGroups',
  'folderWorkspaces',
  'sparsePresets',
  'worktrees',
  'workspaceCleanup',
  'workspaceSpace',
  'workspacePorts',
  'linkPreview',
  'pty',
  'export',
  'gh',
  'hostedReview',
  'gl',
  'bitbucket',
  'linear',
  'jira',
  'settings',
  'agentAwake',
  'localhostWorktreeLabels',
  'keybindings',
  'preflight',
  'notifications',
  'onboarding',
  'dashboard',
  'terminalPreview',
  'shell',
  'botChanges',
  'googleSetup',
  'slackHandOff',
  'sharedBotHosts',
  'avatarGeneration',
  'skills',
  'pet',
  'appIcon',
  'browser',
  'browserPasswords',
  'emulator',
  'hooks',
  'ephemeralVm',
  'cache',
  'session',
  'notebook',
  'docPreview',
  'aiVault',
  'nativeChat',
  'fs',
  'git',
  'ui',
  'runtime',
  'runtimeEnvironments',
  'ssh',
  'ownership',
  'automations',
  'plugins',
  'agentStatus',
  'mobile',
  'speech'
] as const

export const CONSOLIDATED_USAGE_KEYS = [
  'claudeUsage',
  'codexUsage',
  'openCodeUsage',
  'museUsage',
  'rateLimits'
] as const

export const CONSOLIDATED_ACCOUNTS_KEYS = [
  'codexAccounts',
  'claudeAccounts',
  'antigravityAccounts',
  'opencodeGoCredentials',
  'minimaxCredentials',
  'zcodePlanCredentials',
  'deepseekCredentials',
  'grokAccounts',
  'cursorAccounts',
  'copilotAccounts'
] as const

/** Exact namespace aliases matching orcad's registered Protocol v3 RPC prefixes. */
export const NAMESPACE_ALIASES: Record<string, string> = {
  repos: 'repo',
  worktrees: 'worktree',
  pty: 'terminal',
  fs: 'files',
  gh: 'github',
  gl: 'gitlab',
  automations: 'automation',
  projects: 'project',
  projectGroups: 'projectGroup',
  folderWorkspaces: 'folderWorkspace',
  runtimeEnvironments: 'runtimeEnvironment'
}

export const CUSTOM_SCHEMES = [
  'orca-media',
  'orca-preview',
  'orca-jira-image',
  'orca-plugin-image',
  'orca-connector-avatar'
] as const

export const TERMINAL_KIND = 0x74
export const SCREENCAST_KIND = 0x62
export const SCREENCAST_VERSION = 1
export const SCREENCAST_HEADER_BYTES = 16
export const SCREENCAST_OPCODE_FRAME = 1
export const SCREENCAST_OPCODE_ACK = 2
export const SCREENCAST_OPCODE_UPDATE_VIEWPORT = 3

const MAX_SCREENCAST_METADATA_BYTES = 64 * 1024
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder('utf-8', { fatal: true })

export interface DecodedScreencastFrame {
  opcode: number
  seq: number
  format: 'jpeg' | 'png'
  metadata: Record<string, unknown>
  image: Uint8Array
}

/** Encodes a 0x62 Ack control message matching internal/browser/screencast.EncodeAck. */
export function encodeScreencastAck(seq: number): Uint8Array {
  const out = new Uint8Array(SCREENCAST_HEADER_BYTES)
  const view = new DataView(out.buffer)
  out[0] = SCREENCAST_KIND
  out[1] = SCREENCAST_VERSION
  out[2] = SCREENCAST_OPCODE_ACK
  out[3] = 0
  view.setUint32(4, seq >>> 0, true)
  view.setUint32(8, 0, true)
  view.setUint32(12, 0, true)
  return out
}

/** Encodes a 0x62 UpdateViewport control message matching screencast.EncodeUpdateViewport. */
export function encodeScreencastViewportUpdate(update: Record<string, unknown>): Uint8Array {
  const meta = textEncoder.encode(JSON.stringify(update))
  if (meta.byteLength > MAX_SCREENCAST_METADATA_BYTES) {
    throw new Error('screencast metadata exceeds 64 KiB limit')
  }
  const out = new Uint8Array(SCREENCAST_HEADER_BYTES + meta.byteLength)
  const view = new DataView(out.buffer)
  out[0] = SCREENCAST_KIND
  out[1] = SCREENCAST_VERSION
  out[2] = SCREENCAST_OPCODE_UPDATE_VIEWPORT
  out[3] = 0
  view.setUint32(4, 0, true)
  view.setUint32(8, meta.byteLength, true)
  view.setUint32(12, 0, true)
  out.set(meta, SCREENCAST_HEADER_BYTES)
  return out
}

/** Decodes a 0x62 Frame packet matching internal/browser/screencast.DecodeFrame. */
export function decodeScreencastFrame(data: Uint8Array): DecodedScreencastFrame {
  if (data.byteLength < SCREENCAST_HEADER_BYTES) {
    throw new Error('screencast: truncated header')
  }
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength)
  if (data[0] !== SCREENCAST_KIND || data[1] !== SCREENCAST_VERSION || data[2] !== SCREENCAST_OPCODE_FRAME) {
    throw new Error('screencast: invalid header')
  }
  if (view.getUint32(12, true) !== 0) {
    throw new Error('screencast: non-zero reserved header bytes')
  }
  const fmtByte = data[3]
  const format = fmtByte === 1 ? 'jpeg' : fmtByte === 2 ? 'png' : null
  if (!format) {
    throw new Error('screencast: unsupported image format')
  }
  const seq = view.getUint32(4, true)
  const metaLen = view.getUint32(8, true)
  if (metaLen > MAX_SCREENCAST_METADATA_BYTES || SCREENCAST_HEADER_BYTES + metaLen > data.byteLength) {
    throw new Error('screencast: invalid metadata length')
  }
  let metadata: Record<string, unknown> = {}
  if (metaLen > 0) {
    const raw = textDecoder.decode(data.subarray(SCREENCAST_HEADER_BYTES, SCREENCAST_HEADER_BYTES + metaLen))
    metadata = JSON.parse(raw) as Record<string, unknown>
  }
  const image = data.subarray(SCREENCAST_HEADER_BYTES + metaLen)
  return { opcode: SCREENCAST_OPCODE_FRAME, seq, format, metadata, image }
}

function decodeBase64Bytes(b64: string): Uint8Array {
  const binary = atob(b64)
  const out = new Uint8Array(binary.length)
  for (let i = 0; i < binary.length; i++) {
    out[i] = binary.charCodeAt(i)
  }
  return out
}

/**
 * Unwraps Wails v3 event envelopes (`CustomEvent{name, data, sender}`) and
 * shell `PushEvent{event, payload, seq}` wrappers so upstream callbacks receive
 * the exact raw payload.
 */
export function unwrapWailsEventPayload(ev: unknown): unknown {
  let cur: unknown = ev
  if (cur && typeof cur === 'object' && 'data' in cur && ('name' in cur || 'sender' in cur)) {
    cur = (cur as { data: unknown }).data
  }
  if (cur && typeof cur === 'object' && 'payload' in cur && 'event' in cur) {
    cur = (cur as { payload: unknown }).payload
  }
  return cur
}

/**
 * Rewrites any of the 5 custom URL schemes into Wails AssetServer proxy URLs
 * (`/__orca_scheme/<scheme>/<host>/<path>`). Leaves standard URLs unchanged.
 */
export function rewriteCustomSchemeUrl(rawUrl: string, schemeBase = '/__orca_scheme'): string {
  for (const scheme of CUSTOM_SCHEMES) {
    const prefix = `${scheme}://`
    if (rawUrl.startsWith(prefix)) {
      return `${schemeBase}/${scheme}/${rawUrl.slice(prefix.length)}`
    }
  }
  return rawUrl
}

function spreadIfObject(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {}
}

function resolveNamespace(namespace: string): string {
  return NAMESPACE_ALIASES[namespace] ?? namespace
}

function createNamespaceBridge(
  transport: ShellTransport,
  namespace: string,
  overrides: Record<string, unknown> = {}
): Record<string, unknown> {
  const rpcNamespace = resolveNamespace(namespace)
  return new Proxy(overrides, {
    get(target, property) {
      if (property in target) {
        return target[property as string]
      }
      if (typeof property !== 'string' || property === 'then') {
        return undefined
      }
      if (property.startsWith('on') && property.length > 2 && property[2] === property[2].toUpperCase()) {
        return (listener: EventListener): Unsubscribe =>
          transport.subscribe(`${rpcNamespace}.${property}`, listener)
      }
      return (...args: unknown[]): Promise<unknown> => {
        if (args.length === 0) {
          return transport.invoke(`${rpcNamespace}.${property}`)
        }
        if (args.length === 1) {
          return transport.invoke(`${rpcNamespace}.${property}`, args[0])
        }
        return transport.invoke(`${rpcNamespace}.${property}`, { args })
      }
    }
  })
}

function createConsolidatedUsageProvider(transport: ShellTransport, provider: string): Record<string, unknown> {
  return createNamespaceBridge(transport, 'usage', {
    getScanState: (purpose?: unknown) =>
      transport.invoke('usage.call', { op: 'scanState', provider, ...(purpose !== undefined ? { purpose } : {}) }),
    setEnabled: (args?: unknown) =>
      transport.invoke('usage.call', { op: 'setEnabled', provider, ...spreadIfObject(args) }),
    refresh: (args?: unknown) =>
      transport.invoke('usage.call', { op: 'refresh', provider, ...spreadIfObject(args) }),
    getSnapshot: (args?: unknown, purpose?: unknown) =>
      transport.invoke('usage.call', {
        op: 'snapshot',
        provider,
        ...spreadIfObject(args),
        ...(purpose !== undefined ? { purpose } : {})
      }),
    getSummary: (args?: unknown) =>
      transport.invoke('usage.call', { op: 'summary', provider, ...spreadIfObject(args) }),
    getDaily: (args?: unknown) =>
      transport.invoke('usage.call', { op: 'daily', provider, ...spreadIfObject(args) }),
    getBreakdown: (args?: unknown) =>
      transport.invoke('usage.call', { op: 'breakdown', provider, ...spreadIfObject(args) }),
    getRecentSessions: (args?: unknown) =>
      transport.invoke('usage.call', { op: 'recentSessions', provider, ...spreadIfObject(args) }),
    onConnectionChanged: (listener: EventListener) =>
      transport.subscribe(`usage.${provider}.connectionChanged`, listener)
  })
}

function createConsolidatedRateLimitsApi(transport: ShellTransport): Record<string, unknown> {
  return createNamespaceBridge(transport, 'usage', {
    get: () => transport.invoke('usage.call', { op: 'rateLimits' }),
    getReadings: (hostId?: string) =>
      transport.invoke('usage.call', { op: 'rateLimits.get', ...(hostId ? { hostId } : {}) }),
    refresh: (displayedAccounts?: unknown) =>
      transport.invoke('usage.call', { op: 'rateLimits.refreshAll', displayedAccounts }),
    refreshOnOwnerReturn: () => Promise.resolve(),
    refreshCodexForTarget: (target?: unknown) =>
      transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'codex', target }),
    refreshClaudeForTarget: (target?: unknown) =>
      transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'claude', target }),
    consumeCodexResetCredit: () => transport.invoke('accounts.consumeCodexResetCredit', {}),
    useClaudeResetGrant: () => transport.invoke('accounts.useClaudeResetGrant', {}),
    fetchInactiveClaudeAccounts: () =>
      transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'claude' }),
    fetchInactiveCodexAccounts: () =>
      transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'codex' }),
    fetchInactiveAntigravityAccounts: () => Promise.resolve(),
    refreshGrok: () => transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'grok' }),
    refreshKimi: () => transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'kimi' }),
    refreshCursor: () => transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'cursor' }),
    refreshCopilot: () => transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'copilot' }),
    refreshOpenCodeGo: () =>
      transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'opencode-go' }),
    refreshZcode: () => transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'zcode' }),
    refreshDeepSeek: () => transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'deepseek' }),
    refreshAntigravity: () =>
      transport.invoke('usage.call', { op: 'rateLimits.refresh', provider: 'antigravity' }),
    readUsageForRuntimeTarget: () => Promise.resolve(null),
    readAntigravityUsageForTarget: () => Promise.resolve(null),
    onUpdate: (listener: EventListener) => transport.subscribe('accounts.updated', listener)
  })
}

function createConsolidatedAccountApi(transport: ShellTransport, provider: string): Record<string, unknown> {
  const base: Record<string, unknown> = {
    list: () => transport.invoke('accounts.list', { provider }),
    getStatus: () => transport.invoke('accounts.list', { provider }),
    add: (args?: unknown) => transport.invoke('accounts.addDataFromHome', { provider, ...spreadIfObject(args) }),
    remove: (args?: unknown) => transport.invoke('accounts.removeData', { provider, ...spreadIfObject(args) }),
    rename: (args?: unknown) => transport.invoke('accounts.rename', { provider, ...spreadIfObject(args) }),
    select: (args?: unknown) => transport.invoke('accounts.selectData', { provider, ...spreadIfObject(args) }),
    reauthenticate: (args?: unknown) =>
      transport.invoke('accounts.hostSignInStart', { provider, ...spreadIfObject(args) }),
    cancelPendingLogin: () => transport.invoke('accounts.hostSignInCancel', { provider }),
    getPendingLoginUrl: () => Promise.resolve(null),
    waitForSignInLink: () => transport.invoke('accounts.hostSignInWait', { provider }),
    listStalePanes: () => Promise.resolve([]),
    listRecordedPaneLanes: () => Promise.resolve({}),
    forgetStalePanes: () => Promise.resolve(),
    onPendingLoginUrlChanged: (listener: EventListener) =>
      transport.subscribe(`accounts.${provider}.pendingLoginUrlChanged`, listener),
    onSelectedElsewhere: (listener: EventListener) =>
      transport.subscribe(`accounts.${provider}.selectedElsewhere`, listener)
  }

  if (provider === 'claude') {
    base.add = (args?: unknown) => transport.invoke('accounts.addClaudeFromConfigDir', { ...spreadIfObject(args) })
    base.remove = (args?: unknown) => transport.invoke('accounts.removeClaude', { ...spreadIfObject(args) })
    base.rename = (args?: unknown) => transport.invoke('accounts.renameClaude', { ...spreadIfObject(args) })
    base.select = (args?: unknown) => transport.invoke('accounts.selectClaude', { ...spreadIfObject(args) })
    base.reauthenticate = (args?: unknown) => transport.invoke('accounts.beginClaudeSignIn', { ...spreadIfObject(args) })
    base.cancelPendingLogin = () => transport.invoke('accounts.cancelClaudeSignIn', {})
  } else if (provider === 'codex') {
    base.add = (args?: unknown) => transport.invoke('accounts.addCodexFromHome', { ...spreadIfObject(args) })
    base.remove = (args?: unknown) => transport.invoke('accounts.removeCodex', { ...spreadIfObject(args) })
    base.rename = (args?: unknown) => transport.invoke('accounts.renameCodex', { ...spreadIfObject(args) })
    base.select = (args?: unknown) => {
      const p = spreadIfObject(args)
      if (p.runtime === 'wsl') {
        return transport.invoke('accounts.selectCodexForTarget', {
          accountId: p.accountId,
          target: { runtime: 'wsl', wslDistro: p.wslDistro ?? null }
        })
      }
      return transport.invoke('accounts.selectCodex', { accountId: p.accountId })
    }
  } else if (provider === 'antigravity') {
    base.list = () => transport.invoke('accounts.antigravityList', {})
    base.add = (args?: unknown) => transport.invoke('accounts.antigravityAddCurrent', { ...spreadIfObject(args) })
    base.remove = (args?: unknown) => transport.invoke('accounts.antigravityRemove', { ...spreadIfObject(args) })
    base.rename = (args?: unknown) => transport.invoke('accounts.antigravityRename', { ...spreadIfObject(args) })
    base.select = (args?: unknown) => transport.invoke('accounts.antigravitySelect', { ...spreadIfObject(args) })
  } else if (provider === 'minimax') {
    base.getStatus = () => transport.invoke('accounts.minimaxCredentialsStatus', {})
    base.saveCookie = (args?: unknown) => transport.invoke('accounts.minimaxSaveSessionCookie', { ...spreadIfObject(args) })
    base.clearCookie = () => transport.invoke('accounts.minimaxClearSessionCookie', {})
    base.saveApiKey = (args?: unknown) => transport.invoke('accounts.minimaxSaveApiKey', { ...spreadIfObject(args) })
    base.clearApiKey = () => transport.invoke('accounts.minimaxClearApiKey', {})
  }

  return createNamespaceBridge(transport, 'accounts', base)
}

function createPtyBridge(transport: ShellTransport): Record<string, unknown> {
  const noop = (): void => {}
  const noopUnsub = (): Unsubscribe => noop
  return createNamespaceBridge(transport, 'pty', {
    write: (id: string, data: string, inputKind?: unknown) =>
      transport.invoke('terminal.send', {
        sessionId: id,
        data,
        ...(inputKind !== undefined ? { inputKind } : {})
      }),
    writeAccepted: (id: string, data: string, inputKind?: unknown) =>
      transport
        .invoke('terminal.send', {
          sessionId: id,
          data,
          ...(inputKind !== undefined ? { inputKind } : {})
        })
        .then(
          () => true,
          () => false
        ),
    resize: (id: string, cols: number, rows: number, cell?: unknown) =>
      transport.invoke('terminal.resizeForClient', {
        sessionId: id,
        cols,
        rows,
        ...(cell !== undefined ? { cell } : {})
      }),
    kill: (id: string, opts?: unknown) =>
      transport.invoke('terminal.close', { sessionId: id, ...spreadIfObject(opts) }),
    listSessions: () => transport.invoke('terminal.list'),
    clearBuffer: (id: string) => transport.invoke('terminal.clearBuffer', { sessionId: id }),
    ackData: noop,
    ackColdRestore: noop,
    ackHiddenOutputRestoreApplied: noop,
    claimViewport: noop,
    reportGeometry: noop,
    onDeliveryResyncRequest: noopUnsub,
    respondDeliveryResync: noop,
    reportRendererDeliveryState: () =>
      Promise.resolve({ inFlightTotalChars: 0, inFlightPtyCount: 0, msSinceLastAck: null }),
    getPtyDataListenerCount: () => 0,
    rendererDispatcherReady: noop,
    setActiveRendererPty: noop,
    setRendererPtyVisible: noop,
    setHiddenRendererPty: noop,
    setPtyDeliveryInterest: noop,
    publishTerminalViewAttributes: noop,
    cancelRunningWorkCheck: noop,
    sendSerializedBuffer: noop,
    declarePendingPaneSerializer: () => Promise.resolve(0),
    settlePaneSerializer: () => Promise.resolve(),
    clearPendingPaneSerializer: () => Promise.resolve(),
    reportRendererSerializerReady: () => Promise.resolve(),
    getAuthoritativeBufferSnapshotCapabilities: (ids: string[] = []) =>
      Promise.resolve(ids.map((id) => ({ id, authoritative: false }))),
    moveLeafToNewTab: () => Promise.resolve({ status: 'not_held' }),
    onData: (listener: EventListener) => {
      const u1 = transport.subscribe('terminal.data', listener)
      const u2 = transport.subscribe('pty.binary', listener)
      return () => {
        u1()
        u2()
      }
    },
    onReplay: (listener: EventListener) => transport.subscribe('terminal.replay', listener),
    onExit: (listener: EventListener) => transport.subscribe('terminal.exit', listener),
    onSpawned: (listener: EventListener) => transport.subscribe('terminal.spawned', listener),
    onModelRestoreNeeded: noopUnsub,
    onHiddenOutputActivity: noopUnsub,
    onSerializeBufferRequest: noopUnsub,
    onClearBufferRequest: noopUnsub,
    onResetInputModesRequest: noopUnsub,
    onSideEffect: noopUnsub,
    getSideEffectSnapshot: () => Promise.resolve(null),
    management: {
      asyncIoHealth: () => Promise.resolve({ state: 'unsupported' as const }),
      listSessions: () => transport.invoke('terminal.list'),
      killAll: () => transport.invoke('terminal.closeAll'),
      killOne: (sessionId: string) => transport.invoke('terminal.close', { sessionId }),
      restart: () => Promise.resolve({ success: false, reason: 'failed' }),
      macTccAttribution: () => Promise.resolve({ health: 'unknown' as const, folderAccessMismatch: null }),
      resetFolderAccess: () => Promise.resolve({ outcome: 'unsupported' as const }),
      severedDaemon: () => Promise.resolve({ severed: null }),
      restartSeveredDaemon: () => Promise.resolve({ status: 'refused' as const, reason: 'not-severed' as const })
    }
  })
}

function createShellBridge(transport: ShellTransport, schemeBase: string): Record<string, unknown> {
  const openExternal = (url: string) =>
    transport.openExternalUrl
      ? transport.openExternalUrl(url)
      : transport.invoke('shell.openExternal', { url })
  const showOpenDialog = (options?: Record<string, unknown>) =>
    transport.showOpenDialog
      ? transport.showOpenDialog(options)
      : (transport.invoke('shell.showOpenDialog', options) as Promise<string[]>)
  const showSaveDialog = (options?: Record<string, unknown>) =>
    transport.showSaveDialog
      ? transport.showSaveDialog(options)
      : transport.invoke('shell.showSaveDialog', options)

  const checkPathExists = async (p: string): Promise<boolean> => {
    try {
      const res = (await transport.invoke('files.stat', { path: p })) as { exists?: boolean } | null
      return res === null ? false : res.exists !== false
    } catch {
      return false
    }
  }

  return createNamespaceBridge(transport, 'shell', {
    openExternal,
    openUrl: openExternal,
    openForwardedUrl: openExternal,
    openPath: async (p: string) => {
      await openExternal(p)
      return { ok: true }
    },
    openFilePath: async (p: string) => {
      await transport.invoke('files.open', { path: p }).catch(() => undefined)
      return true
    },
    openFileUri: async (uri: string) => {
      await openExternal(rewriteCustomSchemeUrl(uri, schemeBase))
      return 'opened'
    },
    openInFileManager: async (p: string) => {
      await transport.invoke('files.open', { path: p, reveal: true }).catch(() => undefined)
      return { ok: true }
    },
    openInExternalEditor: async (p: string) => {
      await transport.invoke('files.open', { path: p, externalEditor: true }).catch(() => undefined)
      return { ok: true }
    },
    pathExists: checkPathExists,
    pathsExist: (paths: string[]) => Promise.all(paths.map(checkPathExists)),
    pickAttachment: async (options?: Record<string, unknown>) => {
      const res = await showOpenDialog({ ...(options ?? {}), multiple: false })
      return Array.isArray(res) && res.length > 0 ? res[0] : null
    },
    pickAttachments: async (options?: Record<string, unknown>) => {
      const res = await showOpenDialog({ ...(options ?? {}), multiple: true })
      return Array.isArray(res) ? res : []
    },
    pickImage: async (options?: Record<string, unknown>) => {
      const res = await showOpenDialog({
        ...(options ?? {}),
        multiple: false,
        filters: [{ displayName: 'Images', pattern: '*.png;*.jpg;*.jpeg;*.webp;*.gif' }]
      })
      return Array.isArray(res) && res.length > 0 ? res[0] : null
    },
    pickRepoIconImage: async (options?: Record<string, unknown>) => {
      const res = await showOpenDialog({
        ...(options ?? {}),
        multiple: false,
        filters: [{ displayName: 'Images', pattern: '*.png;*.jpg;*.jpeg;*.webp;*.svg' }]
      })
      return Array.isArray(res) && res.length > 0 ? res[0] : null
    },
    pickAudio: async (options?: Record<string, unknown>) => {
      const res = await showOpenDialog({
        ...(options ?? {}),
        multiple: false,
        filters: [{ displayName: 'Audio', pattern: '*.mp3;*.wav;*.ogg;*.m4a;*.flac' }]
      })
      return Array.isArray(res) && res.length > 0 ? res[0] : null
    },
    pickDirectory: async (options?: Record<string, unknown>) => {
      const res = await showOpenDialog({ ...(options ?? {}), directories: true, multiple: false })
      return Array.isArray(res) && res.length > 0 ? res[0] : null
    },
    confirmUncHostAccess: () => Promise.resolve(false),
    showOpenDialog,
    showSaveDialog,
    readClipboardText: () =>
      transport.clipboardRead ? transport.clipboardRead() : transport.invoke('shell.clipboardRead'),
    writeClipboardText: (text: string) =>
      transport.clipboardWrite
        ? transport.clipboardWrite(text)
        : transport.invoke('shell.clipboardWrite', { text }),
    resolveSchemeUrl: (url: string) => rewriteCustomSchemeUrl(url, schemeBase)
  })
}

function createNotificationsBridge(transport: ShellTransport, platformName: string): Record<string, unknown> {
  const show = (payload: { id?: string; title: string; body?: string }) =>
    transport.notify ? transport.notify(payload) : transport.invoke('notifications.show', payload)
  return createNamespaceBridge(transport, 'notifications', {
    show,
    dispatch: async (payload: { id?: string; title?: string; body?: string }) => {
      if (payload?.title) {
        await show({ id: payload.id, title: payload.title, body: payload.body })
        return { delivered: true }
      }
      return { delivered: false, reason: 'missing-title' }
    },
    acknowledgeAttention: () => Promise.resolve({ dismissed: 0 }),
    dismiss: () => Promise.resolve({ dismissed: 0 }),
    settleStructuredPrompts: () => Promise.resolve(),
    structuredChatClosed: () => Promise.resolve(),
    openSystemSettings: () => Promise.resolve(),
    getDesktopAwayState: () => Promise.resolve(undefined),
    getPermissionStatus: () =>
      Promise.resolve({ supported: true, platform: platformName, requested: false }),
    probeDelivery: () => Promise.resolve({ state: 'supported' as const, authoritative: true }),
    playSound: () => Promise.resolve({ played: false, reason: 'missing-path' }),
    onPlayRequested: (listener: EventListener) =>
      transport.subscribe('notifications.playRequested', listener)
  })
}

function createOwnershipBridge(
  transport: ShellTransport,
  windowKey: string,
  windowKind: string
): Record<string, unknown> {
  const noop = (): void => {}
  const noopUnsub = (): Unsubscribe => noop
  return createNamespaceBridge(transport, 'ownership', {
    windowKey,
    windowKind,
    get: () => transport.invoke('ownership.get'),
    claim: (ptyId: string) =>
      transport.ownershipClaim
        ? transport.ownershipClaim(ptyId, windowKey)
        : transport.invoke('ownership.claim', { ptyId, windowKey }),
    release: (ptyId: string) =>
      transport.ownershipRelease
        ? transport.ownershipRelease(ptyId, windowKey)
        : transport.invoke('ownership.release', { ptyId, windowKey }),
    beginMove: (ptyId: string, toWindow: string) =>
      transport.ownershipBeginMove
        ? transport.ownershipBeginMove(ptyId, windowKey, toWindow)
        : transport.invoke('ownership.beginMove', { ptyId, fromWindow: windowKey, toWindow }),
    commitMove: (ticket: unknown) =>
      transport.ownershipCommitMove
        ? transport.ownershipCommitMove(ticket)
        : transport.invoke('ownership.commitMove', ticket),
    abortMove: (ticket: unknown) =>
      transport.ownershipAbortMove
        ? transport.ownershipAbortMove(ticket)
        : transport.invoke('ownership.abortMove', ticket),
    rehydrate: () =>
      transport.ownershipRehydrate
        ? transport.ownershipRehydrate(windowKey)
        : transport.invoke('ownership.rehydrateWindow', { windowKey }),
    select: () => Promise.resolve({ ok: false }),
    launchAgent: () => Promise.resolve({ ok: false, code: 'owner_unavailable' }),
    onLaunchAgent: noopUnsub,
    replyLaunchAgentResult: noop,
    replyReleased: noop,
    onChanged: (listener: EventListener) => transport.subscribe('ownership.changed', listener),
    onMoved: (listener: EventListener) => transport.subscribe('ownership.moved', listener),
    onMoveFailed: (listener: EventListener) => transport.subscribe('ownership.moveFailed', listener),
    onCreatedElsewhere: (listener: EventListener) => transport.subscribe('ownership.createdElsewhere', listener),
    onRelease: (listener: EventListener) => transport.subscribe('ownership.release', listener),
    onReleaseAborted: (listener: EventListener) => transport.subscribe('ownership.releaseAborted', listener)
  })
}

/**
 * Builds the complete window.api object containing all 107 top-level keys as
 * own enumerable properties.
 */
export function createDesktopWindowApi(transport: ShellTransport): Record<string, unknown> {
  const boot = getBootState(globalThis)
  const windowKey = transport.windowKey ?? boot?.windowKey ?? 'index'
  const windowKind = transport.windowKind ?? boot?.windowRoot ?? 'index'
  const schemeBase = transport.schemeBase ?? boot?.schemeBase ?? '/__orca_scheme'
  const platformName = boot?.platform ?? 'linux'
  const platformInfo = Object.freeze({
    platform: platformName,
    osRelease: '',
    arch: '',
    shell: '',
    displayServer: null,
    windowMaterial: 'off' as const
  })

  const api: Record<string, unknown> = {
    // --- Consolidated Usage (5 keys -> usage.call) ---
    claudeUsage: createConsolidatedUsageProvider(transport, 'claude'),
    codexUsage: createConsolidatedUsageProvider(transport, 'codex'),
    openCodeUsage: createConsolidatedUsageProvider(transport, 'opencode'),
    museUsage: createConsolidatedUsageProvider(transport, 'muse'),
    rateLimits: createConsolidatedRateLimitsApi(transport),

    // --- Consolidated Accounts & Credentials (10 keys -> accounts.*) ---
    codexAccounts: createConsolidatedAccountApi(transport, 'codex'),
    claudeAccounts: createConsolidatedAccountApi(transport, 'claude'),
    antigravityAccounts: createConsolidatedAccountApi(transport, 'antigravity'),
    opencodeGoCredentials: createConsolidatedAccountApi(transport, 'opencodeGo'),
    minimaxCredentials: createConsolidatedAccountApi(transport, 'minimax'),
    zcodePlanCredentials: createConsolidatedAccountApi(transport, 'zcodePlan'),
    deepseekCredentials: createConsolidatedAccountApi(transport, 'deepseek'),
    grokAccounts: createConsolidatedAccountApi(transport, 'grok'),
    cursorAccounts: createConsolidatedAccountApi(transport, 'cursor'),
    copilotAccounts: createConsolidatedAccountApi(transport, 'copilot'),

    // --- Drop & DropBackend (30 keys) ---
    ...createDropStubs()
  }

  // --- Active (62 keys) ---
  for (const key of ACTIVE_KEYS) {
    if (key === 'settings') {
      api[key] = createNamespaceBridge(transport, 'settings', {
        getSync: () => readBootSettingsSync(globalThis),
        get: () => transport.invoke('settings.get'),
        set: (patch: unknown) => transport.invoke('settings.update', patch),
        update: (patch: unknown) => transport.invoke('settings.update', patch),
        listFonts: () => Promise.resolve([]),
        onChanged: (listener: EventListener) => transport.subscribe('settings.changed', listener)
      })
    } else if (key === 'fs') {
      api[key] = createNamespaceBridge(transport, 'fs', {
        getPathForFile: (file: unknown) => adaptFileDropPath(file)
      })
    } else if (key === 'pty') {
      api[key] = createPtyBridge(transport)
    } else if (key === 'session') {
      api[key] = createNamespaceBridge(transport, 'session', {
        get: (hostId?: string | null, options?: unknown) =>
          transport.invoke('session.get', {
            ...(hostId !== undefined ? { hostId } : {}),
            ...spreadIfObject(options)
          }),
        set: (session: unknown, hostId?: string | null) =>
          transport.invoke('session.set', {
            session,
            ...(hostId !== undefined ? { hostId } : {})
          }),
        patch: (patch: unknown, hostId?: string | null) =>
          transport.invoke('session.patch', {
            patch,
            ...(hostId !== undefined ? { hostId } : {})
          })
      })
    } else if (key === 'ui') {
      api[key] = createNamespaceBridge(transport, 'ui', {
        get: () => transport.invoke('ui.get'),
        set: (updates: unknown) => transport.invoke('ui.set', { key: '', value: updates }),
        setWithAck: (updates: unknown) => transport.invoke('ui.set', { key: '', value: updates }),
        setCollapsed: (id: string, collapsed: boolean) =>
          transport.invoke('ui.setCollapsed', { id, collapsed }),
        recordFeatureInteraction: (id: string) =>
          transport.invoke('ui.recordFeatureInteraction', { id }),
        patchActivityMarks: (patch: unknown, live?: readonly string[]) =>
          transport.invoke('ui.patchActivityMarks', { patch, live })
      })
    } else if (key === 'ownership') {
      api[key] = createOwnershipBridge(transport, windowKey, windowKind)
    } else if (key === 'browser') {
      api[key] = createNamespaceBridge(transport, 'browser', {
        rewriteSchemeUrl: (url: string) => rewriteCustomSchemeUrl(url, schemeBase),
        decodeScreencastFrame,
        sendScreencastAck: (pageId: string, seq: number) =>
          transport.sendBinary?.(SCREENCAST_KIND, encodeScreencastAck(seq), pageId) ??
          transport.invoke('browser.screencast.ack', { pageId, seq }),
        updateScreencastViewport: (pageId: string, viewport: Record<string, unknown>) =>
          transport.sendBinary?.(SCREENCAST_KIND, encodeScreencastViewportUpdate(viewport), pageId) ??
          transport.invoke('browser.screencast', { pageId, ...viewport }),
        sendPointer: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.pointer', { pageId, ...event }),
        sendWheel: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.wheel', { pageId, ...event }),
        sendKey: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.key', { pageId, ...event }),
        sendImeComposition: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.ime', { pageId, ...event }),
        onScreencastFrame: (listener: EventListener<DecodedScreencastFrame>) =>
          transport.subscribe('browser.screencast.frame', (raw) => {
            if (raw instanceof Uint8Array) {
              listener(decodeScreencastFrame(raw))
              return
            }
            if (raw && typeof raw === 'object' && 'rawBase64' in raw && !('image' in raw)) {
              const b64 = (raw as { rawBase64?: unknown }).rawBase64
              if (typeof b64 === 'string' && b64.length > 0) {
                listener(decodeScreencastFrame(decodeBase64Bytes(b64)))
                return
              }
            }
            listener(raw as DecodedScreencastFrame)
          })
      })
    } else if (key === 'shell') {
      api[key] = createShellBridge(transport, schemeBase)
    } else if (key === 'notifications') {
      api[key] = createNotificationsBridge(transport, platformName)
    } else if (key === 'platform') {
      api[key] = createNamespaceBridge(transport, 'platform', {
        get: () => platformInfo,
        os: platformName,
        isDesktop: true,
        shell: 'wails-v3'
      })
    } else {
      api[key] = createNamespaceBridge(transport, key)
    }
  }

  return api
}

interface LegacyBridge {
  [method: string]: ((...args: unknown[]) => Promise<unknown>) | undefined
}

interface WailsGlobal {
  wails?: {
    Call?: {
      ByName?: (methodName: string, ...args: unknown[]) => Promise<unknown>
    }
    Events?: {
      On?: (eventName: string, cb: (ev: unknown) => void) => Unsubscribe
    }
    clientId?: string
  }
  _wails?: {
    clientId?: string
  }
  go?: {
    shell?: {
      Bridge?: LegacyBridge
    }
  }
  runtime?: {
    EventsOn?: (name: string, cb: (payload: unknown) => void) => Unsubscribe
  }
  location?: {
    origin?: string
  }
  fetch?: typeof fetch
}

let fallbackCallSeq = 0
const fallbackClientId = `orca-desktop-${Math.random().toString(36).slice(2, 12)}`

async function callWailsBridge(
  g: WailsGlobal,
  method: string,
  args: unknown[]
): Promise<unknown> {
  const fqn = `${WAILS_BRIDGE_FQN_PREFIX}${method}`

  // 1. Primary path: real Wails v3 JS runtime (`window.wails.Call.ByName`).
  const byName = g.wails?.Call?.ByName
  if (typeof byName === 'function') {
    return byName(fqn, ...args)
  }

  // 2. Fallback: direct Wails v3 HTTP runtime endpoint before runtime.js attaches.
  if (typeof g.fetch === 'function') {
    const origin = g.location?.origin && g.location.origin !== 'null' ? g.location.origin : ''
    const url = `${origin}/wails/runtime`
    const clientId = g._wails?.clientId ?? g.wails?.clientId ?? fallbackClientId
    const callId = `orca-call-${++fallbackCallSeq}`
    const resp = await g.fetch(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-wails-client-id': clientId
      },
      body: JSON.stringify({
        object: 0,
        method: 0,
        args: {
          'call-id': callId,
          methodName: fqn,
          args
        }
      })
    })
    if (resp.ok) {
      const ct = resp.headers?.get?.('Content-Type') ?? ''
      return ct.includes('application/json') ? resp.json() : resp.text()
    }
    // Only fall through to legacy test mocks if /wails/runtime is absent.
    if (resp.status !== 404) {
      throw new Error(await resp.text())
    }
  }

  // 3. Legacy test mock fallback (`window.go.shell.Bridge.<Method>`).
  const legacyFn = g.go?.shell?.Bridge?.[method]
  if (typeof legacyFn === 'function') {
    return legacyFn(...args)
  }

  throw new Error(`Wails v3 Bridge unavailable for method "${method}"`)
}

/**
 * Default ShellTransport wired to real Wails v3.1.0 runtime bindings exposed by
 * internal/app/shell.Bridge (`window.wails.Call.ByName` & `window.wails.Events.On`).
 */
export function createWailsRpcTransport(): ShellTransport {
  const g = globalThis as unknown as WailsGlobal

  return {
    invoke: async (method, params) => {
      const resp = (await callWailsBridge(g, 'InvokeRPC', [method, params ?? {}])) as {
        ok?: boolean
        result?: unknown
        error?: { code: string; message: string }
      } | null
      if (resp && resp.ok === false) {
        const err = new Error(resp.error?.message ?? 'RPC call failed') as Error & { code?: string }
        err.code = resp.error?.code
        throw err
      }
      return resp?.result
    },
    subscribe: (event, listener) => {
      const wailsOn = g.wails?.Events?.On
      if (typeof wailsOn === 'function') {
        return wailsOn(event, (ev) => listener(unwrapWailsEventPayload(ev)))
      }
      const legacyOn = g.runtime?.EventsOn
      if (typeof legacyOn === 'function') {
        return legacyOn(event, (ev) => listener(unwrapWailsEventPayload(ev)))
      }
      return () => {}
    },
    sendBinary: async (channel, frame, targetId = '') => {
      if (channel === SCREENCAST_KIND) {
        await callWailsBridge(g, 'SendScreencastControl', [targetId, Array.from(frame)])
        return
      }
      if (channel === TERMINAL_KIND) {
        await callWailsBridge(g, 'SendTerminalBinary', [targetId, Array.from(frame)])
        return
      }
      throw new Error(`Unsupported binary channel: 0x${channel.toString(16)}`)
    },
    openExternalUrl: async (url) => {
      await callWailsBridge(g, 'OpenExternalURL', [url])
    },
    showOpenDialog: async (opts) => ((await callWailsBridge(g, 'ShowOpenDialog', [opts ?? {}])) as string[]) ?? [],
    showSaveDialog: async (opts) => ((await callWailsBridge(g, 'ShowSaveDialog', [opts ?? {}])) as string) ?? '',
    clipboardRead: async () => ((await callWailsBridge(g, 'ClipboardRead', [])) as string) ?? '',
    clipboardWrite: async (text) => {
      await callWailsBridge(g, 'ClipboardWrite', [text])
    },
    notify: async (req) => {
      await callWailsBridge(g, 'Notify', [req])
    },
    ownershipClaim: (ptyId, windowKey) => callWailsBridge(g, 'ClaimPTY', [ptyId, windowKey]),
    ownershipRelease: (ptyId, windowKey) => callWailsBridge(g, 'ReleasePTY', [ptyId, windowKey]),
    ownershipBeginMove: (ptyId, fromWindow, toWindow) =>
      callWailsBridge(g, 'BeginMovePTY', [ptyId, fromWindow, toWindow]),
    ownershipCommitMove: (ticket) => callWailsBridge(g, 'CommitMovePTY', [ticket]),
    ownershipAbortMove: (ticket) => callWailsBridge(g, 'AbortMovePTY', [ticket]),
    ownershipRehydrate: (windowKey) => callWailsBridge(g, 'RehydrateWindow', [windowKey])
  }
}

export function installDesktopWindowApi(transport: ShellTransport): Record<string, unknown> {
  const api = createDesktopWindowApi(transport)
  const g = globalThis as unknown as {
    window?: Record<string, unknown>
    api?: Record<string, unknown>
    __ORCA_DESKTOP_SHELL__?: string
  }
  if (g.window) {
    g.window.api = api
    g.window.__ORCA_DESKTOP_SHELL__ = 'wails-v3'
  }
  g.api = api
  return api
}

export const WINDOW_API_KEY_GROUPS = {
  active: ACTIVE_KEYS,
  consolidatedUsage: CONSOLIDATED_USAGE_KEYS,
  consolidatedAccounts: CONSOLIDATED_ACCOUNTS_KEYS,
  dropBackend: DROP_BACKEND_KEYS,
  drop: DROP_KEYS
} as const
