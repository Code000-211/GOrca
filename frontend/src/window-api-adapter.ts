// Thin desktop window.api (PreloadApi) adapter implementing all 107 top-level
// keys defined in internal/contracts/window_api_classification.go:
//   - 62 Active keys routed to orcad Protocol v3 RPC / Wails v3 shell bindings
//   - 15 Consolidated keys (5 -> usage.*, 10 -> accounts.*)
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

export interface ShellTransport {
  invoke: (method: string, params?: unknown) => Promise<unknown>
  subscribe: (event: string, listener: EventListener) => Unsubscribe
  sendBinary?: (channel: number, frame: Uint8Array) => Promise<void>
  openExternalUrl?: (url: string) => Promise<void>
  showOpenDialog?: (options?: Record<string, unknown>) => Promise<string[]>
  showSaveDialog?: (options?: Record<string, unknown>) => Promise<string>
  clipboardRead?: () => Promise<string>
  clipboardWrite?: (text: string) => Promise<void>
  notify?: (payload: { id?: string; title: string; body?: string }) => Promise<void>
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

export const CUSTOM_SCHEMES = [
  'orca-media',
  'orca-preview',
  'orca-jira-image',
  'orca-plugin-image',
  'orca-connector-avatar'
] as const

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

function createRpcNamespaceProxy(transport: ShellTransport, namespace: string, overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return new Proxy(overrides, {
    get(target, property) {
      if (property in target) {
        return target[property as string]
      }
      if (typeof property !== 'string' || property === 'then') {
        return undefined
      }
      if (property.startsWith('on')) {
        return (listener: EventListener): Unsubscribe => transport.subscribe(`${namespace}.${property}`, listener)
      }
      return (params?: unknown): Promise<unknown> => transport.invoke(`${namespace}.${property}`, params)
    }
  })
}

function createConsolidatedUsageProvider(transport: ShellTransport, provider: string): Record<string, unknown> {
  return createRpcNamespaceProxy(transport, 'usage', {
    getScanState: (purpose?: unknown) => transport.invoke('usage.getScanState', { provider, purpose }),
    setEnabled: (args?: unknown) => transport.invoke('usage.setEnabled', { provider, ...(args as object) }),
    refresh: (args?: unknown) => transport.invoke('usage.refresh', { provider, ...(args as object) }),
    getSnapshot: (args?: unknown, purpose?: unknown) =>
      transport.invoke('usage.getSnapshot', { provider, ...(args as object), purpose }),
    getSummary: (args?: unknown) => transport.invoke('usage.getSummary', { provider, ...(args as object) }),
    getDaily: (args?: unknown) => transport.invoke('usage.getDaily', { provider, ...(args as object) }),
    getBreakdown: (args?: unknown) => transport.invoke('usage.getBreakdown', { provider, ...(args as object) }),
    getRecentSessions: (args?: unknown) =>
      transport.invoke('usage.getRecentSessions', { provider, ...(args as object) }),
    onConnectionChanged: (listener: EventListener) =>
      transport.subscribe(`usage.${provider}.connectionChanged`, listener)
  })
}

function createConsolidatedRateLimitsApi(transport: ShellTransport): Record<string, unknown> {
  return createRpcNamespaceProxy(transport, 'usage', {
    get: () => transport.invoke('usage.rateLimits.get'),
    getReadings: (hostId?: string) => transport.invoke('usage.rateLimits.getReadings', { hostId }),
    refresh: (displayedAccounts?: unknown) => transport.invoke('usage.rateLimits.refresh', { displayedAccounts }),
    refreshOnOwnerReturn: () => transport.invoke('usage.rateLimits.refreshOnOwnerReturn'),
    refreshCodexForTarget: (target?: unknown) => transport.invoke('usage.rateLimits.refreshCodexForTarget', { target })
  })
}

function createConsolidatedAccountApi(transport: ShellTransport, provider: string): Record<string, unknown> {
  return createRpcNamespaceProxy(transport, 'accounts', {
    list: () => transport.invoke('accounts.list', { provider }),
    getStatus: () => transport.invoke('accounts.getStatus', { provider }),
    add: (args?: unknown) => transport.invoke('accounts.add', { provider, ...(args as object) }),
    remove: (args?: unknown) => transport.invoke('accounts.remove', { provider, ...(args as object) }),
    rename: (args?: unknown) => transport.invoke('accounts.rename', { provider, ...(args as object) }),
    select: (args?: unknown) => transport.invoke('accounts.select', { provider, ...(args as object) }),
    reauthenticate: (args?: unknown) => transport.invoke('accounts.reauthenticate', { provider, ...(args as object) }),
    cancelPendingLogin: () => transport.invoke('accounts.cancelPendingLogin', { provider }),
    getPendingLoginUrl: () => transport.invoke('accounts.getPendingLoginUrl', { provider }),
    waitForSignInLink: () => transport.invoke('accounts.waitForSignInLink', { provider }),
    listStalePanes: (args?: unknown) => transport.invoke('accounts.listStalePanes', { provider, ...(args as object) }),
    listRecordedPaneLanes: (args?: unknown) =>
      transport.invoke('accounts.listRecordedPaneLanes', { provider, ...(args as object) }),
    forgetStalePanes: (args?: unknown) =>
      transport.invoke('accounts.forgetStalePanes', { provider, ...(args as object) }),
    onPendingLoginUrlChanged: (listener: EventListener) =>
      transport.subscribe(`accounts.${provider}.pendingLoginUrlChanged`, listener),
    onSelectedElsewhere: (listener: EventListener) =>
      transport.subscribe(`accounts.${provider}.selectedElsewhere`, listener)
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

  const api: Record<string, unknown> = {
    // --- Consolidated Usage (5 keys -> usage.*) ---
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
      api[key] = createRpcNamespaceProxy(transport, 'settings', {
        getSync: () => readBootSettingsSync(globalThis),
        get: () => transport.invoke('settings.get'),
        update: (patch: unknown) => transport.invoke('settings.update', patch),
        onChanged: (listener: EventListener) => transport.subscribe('settings.changed', listener)
      })
    } else if (key === 'fs') {
      api[key] = createRpcNamespaceProxy(transport, 'fs', {
        getPathForFile: (file: unknown) => adaptFileDropPath(file)
      })
    } else if (key === 'ownership') {
      api[key] = createRpcNamespaceProxy(transport, 'ownership', {
        windowKey,
        windowKind,
        get: () => transport.invoke('ownership.get'),
        claim: (ptyId: string) => transport.invoke('ownership.claim', { ptyId, windowKey }),
        release: (ptyId: string) => transport.invoke('ownership.release', { ptyId, windowKey }),
        beginMove: (ptyId: string, toWindow: string) =>
          transport.invoke('ownership.beginMove', { ptyId, fromWindow: windowKey, toWindow }),
        commitMove: (ticket: unknown) => transport.invoke('ownership.commitMove', ticket),
        abortMove: (ticket: unknown) => transport.invoke('ownership.abortMove', ticket),
        rehydrate: () => transport.invoke('ownership.rehydrateWindow', { windowKey }),
        onChanged: (listener: EventListener) => transport.subscribe('ownership.changed', listener),
        onMoved: (listener: EventListener) => transport.subscribe('ownership.moved', listener),
        onMoveFailed: (listener: EventListener) => transport.subscribe('ownership.moveFailed', listener),
        onCreatedElsewhere: (listener: EventListener) => transport.subscribe('ownership.createdElsewhere', listener),
        onRelease: (listener: EventListener) => transport.subscribe('ownership.release', listener),
        onReleaseAborted: (listener: EventListener) => transport.subscribe('ownership.releaseAborted', listener)
      })
    } else if (key === 'browser') {
      api[key] = createRpcNamespaceProxy(transport, 'browser', {
        rewriteSchemeUrl: (url: string) => rewriteCustomSchemeUrl(url, schemeBase),
        decodeScreencastFrame,
        sendScreencastAck: (pageId: string, seq: number) =>
          transport.sendBinary?.(SCREENCAST_KIND, encodeScreencastAck(seq)) ??
          transport.invoke('browser.screencastAck', { pageId, seq }),
        updateScreencastViewport: (pageId: string, viewport: Record<string, unknown>) =>
          transport.sendBinary?.(SCREENCAST_KIND, encodeScreencastViewportUpdate(viewport)) ??
          transport.invoke('browser.screencastUpdateViewport', { pageId, viewport }),
        sendPointer: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.pointer', { pageId, ...event }),
        sendWheel: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.wheel', { pageId, ...event }),
        sendKey: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.key', { pageId, ...event }),
        sendImeComposition: (pageId: string, event: Record<string, unknown>) =>
          transport.invoke('browser.screencast.ime', { pageId, ...event }),
        onScreencastFrame: (listener: EventListener<DecodedScreencastFrame>) =>
          transport.subscribe('browser.screencast.frame', listener as EventListener)
      })
    } else if (key === 'shell') {
      api[key] = createRpcNamespaceProxy(transport, 'shell', {
        openExternal: (url: string) =>
          transport.openExternalUrl ? transport.openExternalUrl(url) : transport.invoke('shell.openExternal', { url }),
        showOpenDialog: (options?: Record<string, unknown>) =>
          transport.showOpenDialog ? transport.showOpenDialog(options) : transport.invoke('shell.showOpenDialog', options),
        showSaveDialog: (options?: Record<string, unknown>) =>
          transport.showSaveDialog ? transport.showSaveDialog(options) : transport.invoke('shell.showSaveDialog', options),
        readClipboardText: () =>
          transport.clipboardRead ? transport.clipboardRead() : transport.invoke('shell.clipboardRead'),
        writeClipboardText: (text: string) =>
          transport.clipboardWrite ? transport.clipboardWrite(text) : transport.invoke('shell.clipboardWrite', { text }),
        resolveSchemeUrl: (url: string) => rewriteCustomSchemeUrl(url, schemeBase)
      })
    } else if (key === 'notifications') {
      api[key] = createRpcNamespaceProxy(transport, 'notifications', {
        show: (payload: { id?: string; title: string; body?: string }) =>
          transport.notify ? transport.notify(payload) : transport.invoke('notifications.show', payload)
      })
    } else if (key === 'platform') {
      api[key] = createRpcNamespaceProxy(transport, 'platform', {
        os: boot?.platform ?? 'linux',
        isDesktop: true,
        shell: 'wails-v3'
      })
    } else {
      api[key] = createRpcNamespaceProxy(transport, key)
    }
  }

  return api
}

/**
 * Default ShellTransport wired to Wails v3 service bindings exposed by
 * internal/app/shell.Bridge (`window.wails` / `window.go.shell.Bridge`).
 */
export function createWailsRpcTransport(): ShellTransport {
  const g = globalThis as unknown as {
    go?: {
      shell?: {
        Bridge?: {
          InvokeRPC?: (method: string, params: unknown) => Promise<{ ok?: boolean; result?: unknown; error?: { code: string; message: string } }>
          OpenExternalURL?: (url: string) => Promise<void>
          ShowOpenDialog?: (opts?: Record<string, unknown>) => Promise<string[]>
          ShowSaveDialog?: (opts?: Record<string, unknown>) => Promise<string>
          ClipboardRead?: () => Promise<string>
          ClipboardWrite?: (text: string) => Promise<void>
          Notify?: (req: { id?: string; title: string; body?: string }) => Promise<void>
        }
      }
    }
    runtime?: {
      EventsOn?: (name: string, cb: (payload: unknown) => void) => Unsubscribe
    }
  }

  const getBridge = () => g.go?.shell?.Bridge
  return {
    invoke: async (method, params) => {
      const bridge = getBridge()
      if (!bridge?.InvokeRPC) {
        throw new Error(`Wails Bridge unavailable for RPC method "${method}"`)
      }
      const resp = await bridge.InvokeRPC(method, params ?? {})
      if (resp && resp.ok === false) {
        const err = new Error(resp.error?.message ?? 'RPC call failed') as Error & { code?: string }
        err.code = resp.error?.code
        throw err
      }
      return resp?.result
    },
    subscribe: (event, listener) => {
      const eventsOn = g.runtime?.EventsOn
      if (typeof eventsOn === 'function') {
        return eventsOn(event, listener)
      }
      return () => {}
    },
    openExternalUrl: async (url) => {
      await getBridge()?.OpenExternalURL?.(url)
    },
    showOpenDialog: async (opts) => (await getBridge()?.ShowOpenDialog?.(opts)) ?? [],
    showSaveDialog: async (opts) => (await getBridge()?.ShowSaveDialog?.(opts)) ?? '',
    clipboardRead: async () => (await getBridge()?.ClipboardRead?.()) ?? '',
    clipboardWrite: async (text) => {
      await getBridge()?.ClipboardWrite?.(text)
    },
    notify: async (req) => {
      await getBridge()?.Notify?.(req)
    }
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
