import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import test from 'node:test'

import {
  createDesktopWindowApi,
  decodeScreencastFrame,
  encodeScreencastAck,
  encodeScreencastViewportUpdate,
  rewriteCustomSchemeUrl,
  WINDOW_API_KEY_GROUPS,
  SCREENCAST_KIND,
  SCREENCAST_OPCODE_ACK,
  SCREENCAST_OPCODE_FRAME,
  SCREENCAST_OPCODE_UPDATE_VIEWPORT
} from '../src/window-api-adapter.ts'
import { DROP_BACKEND_KEYS, DROP_KEYS, createDropStubs } from '../src/drop-stubs.ts'
import {
  adaptFileDropPath,
  installWebKitGtkPolyfills,
  readBootSettingsSync,
  registerFileDropPath
} from '../src/webkitgtk-polyfills.ts'
import {
  DESKTOP_HTML_ROOTS,
  XTERM_LIGATURES_UMD_ALIAS,
  transformWailsDraggable,
  createDesktopEntryPlugin
} from '../vite.config.ts'

const REPO_ROOT = resolve(import.meta.dirname, '../..')

function loadCatalogKeysFromGo() {
  const src = readFileSync(resolve(REPO_ROOT, 'internal/contracts/window_api_catalog_gen.go'), 'utf8')
  const match = src.match(/var WindowAPIKeys = \[\]string\{([\s\S]*?)\n\}/)
  assert.ok(match, 'WindowAPIKeys slice not found in window_api_catalog_gen.go')
  return [...match[1].matchAll(/"([^"]+)"/g)].map((m) => m[1])
}

function makeRecordingTransport() {
  const calls = []
  const subscriptions = new Map()
  const binaries = []
  return {
    calls,
    subscriptions,
    binaries,
    windowKey: 'popout-1',
    windowKind: 'popout',
    invoke: async (method, params) => {
      calls.push({ method, params })
      return { ok: true, method, params }
    },
    subscribe: (event, listener) => {
      subscriptions.set(event, listener)
      return () => subscriptions.delete(event)
    },
    sendBinary: async (channel, frame) => {
      binaries.push({ channel, frame })
    },
    openExternalUrl: async (url) => {
      calls.push({ method: 'shell.native.openExternal', params: url })
    },
    clipboardRead: async () => 'copied-text',
    clipboardWrite: async (text) => {
      calls.push({ method: 'shell.native.clipboardWrite', params: text })
    },
    notify: async (payload) => {
      calls.push({ method: 'notifications.native.show', params: payload })
    }
  }
}

test('covers all 107 keys from contracts.WindowAPIKeys with exact group counts', () => {
  const expectedKeys = loadCatalogKeysFromGo()
  assert.equal(expectedKeys.length, 107)

  const transport = makeRecordingTransport()
  const api = createDesktopWindowApi(transport)
  const actualKeys = Object.keys(api).sort()

  assert.equal(WINDOW_API_KEY_GROUPS.active.length, 62)
  assert.equal(WINDOW_API_KEY_GROUPS.consolidatedUsage.length, 5)
  assert.equal(WINDOW_API_KEY_GROUPS.consolidatedAccounts.length, 10)
  assert.equal(WINDOW_API_KEY_GROUPS.dropBackend.length, 19)
  assert.equal(WINDOW_API_KEY_GROUPS.drop.length, 11)
  assert.equal(actualKeys.length, 107)
  assert.deepEqual(actualKeys, [...expectedKeys].sort())
})

test('routes consolidated usage and account namespaces cleanly', async () => {
  const transport = makeRecordingTransport()
  const api = createDesktopWindowApi(transport)

  await api.claudeUsage.getSummary({ scope: 'user', range: '7d' })
  await api.codexUsage.refresh({ force: true })
  await api.openCodeUsage.getScanState()
  await api.museUsage.getDaily({ scope: 'user', range: '30d' })
  await api.rateLimits.get()

  await api.codexAccounts.list()
  await api.claudeAccounts.select({ accountId: 'acc-1' })
  await api.antigravityAccounts.list()
  await api.opencodeGoCredentials.getStatus()
  await api.minimaxCredentials.getStatus()
  await api.zcodePlanCredentials.getStatus()
  await api.deepseekCredentials.getStatus()
  await api.grokAccounts.getStatus()
  await api.cursorAccounts.getStatus()
  await api.copilotAccounts.getStatus()

  const methods = transport.calls.map((c) => c.method)
  assert.deepEqual(methods.slice(0, 5), [
    'usage.getSummary',
    'usage.refresh',
    'usage.getScanState',
    'usage.getDaily',
    'usage.rateLimits.get'
  ])
  assert.ok(methods.slice(5).every((m) => m.startsWith('accounts.')))
  assert.equal(transport.calls[0].params.provider, 'claude')
  assert.equal(transport.calls[5].params.provider, 'codex')
  assert.equal(transport.calls[6].params.provider, 'claude')
})

test('drop stubs return safe neutral shapes matching web-preload-api.ts', async () => {
  const stubs = createDropStubs()
  assert.equal(DROP_KEYS.length, 11)
  assert.equal(DROP_BACKEND_KEYS.length, 19)

  assert.equal(stubs.telemetryTrack('event', {}), undefined)
  assert.equal(await stubs.telemetryGetConsentState(), 'opted-out')
  assert.equal(await stubs.e2e.isEnabled(), false)
  assert.deepEqual(await stubs.stats.getSummary(), {
    totalAgentsSpawned: 0,
    totalPRsCreated: 0,
    totalAgentTimeMs: 0,
    firstEventAt: null
  })
  assert.equal(await stubs.wsl.isAvailable(), false)
  assert.deepEqual(await stubs.wsl.listDistros(), [])
  assert.deepEqual(await stubs.wslMove.preview(), { outcome: 'refused', code: 'wsl_move_unavailable' })
  assert.deepEqual(await stubs.wslDriveUnc.convert(), { outcome: 'refused', blockers: [] })
  assert.equal(typeof stubs.updater.onStatusChanged(() => {}), 'function')
  assert.equal(await stubs.memory.resourceWindowVisible(), true)
  assert.deepEqual(await stubs.codexConfigSync.status(), {
    state: 'synced',
    reason: null,
    systemConfigPath: ''
  })
})

test('WebKitGTK polyfills, boot settings getSync, and file-drop path adapter', async () => {
  const fakeGlobal = {
    Promise: class FakePromise extends Promise {},
    Element: { prototype: {} },
    getComputedStyle: () => ({ display: 'block', visibility: 'visible', opacity: '1' }),
    __ORCA_BOOT__: {
      windowKey: 'popout',
      windowRoot: 'popout',
      platform: 'linux',
      settings: { theme: 'dark', appFontFamily: 'Inter' }
    }
  }
  installWebKitGtkPolyfills(fakeGlobal)

  assert.equal(typeof fakeGlobal.Promise.withResolvers, 'function')
  const { promise, resolve: res } = fakeGlobal.Promise.withResolvers()
  res('ok')
  assert.equal(await promise, 'ok')

  let idleCalled = false
  const id = fakeGlobal.requestIdleCallback((deadline) => {
    idleCalled = typeof deadline.timeRemaining() === 'number'
  }, { timeout: 5 })
  assert.equal(typeof id, 'number')
  await new Promise((r) => setTimeout(r, 25))
  assert.equal(idleCalled, true)

  const fakeEl = { isConnected: true, getClientRects: () => [{ width: 10, height: 10 }] }
  assert.equal(fakeGlobal.Element.prototype.checkVisibility.call(fakeEl), true)
  const hiddenEl = { isConnected: false, getClientRects: () => [{ width: 10, height: 10 }] }
  assert.equal(fakeGlobal.Element.prototype.checkVisibility.call(hiddenEl), false)

  assert.deepEqual(readBootSettingsSync(fakeGlobal), { theme: 'dark', appFontFamily: 'Inter' })

  const droppedFile = { name: 'notes.md' }
  registerFileDropPath(droppedFile, '/home/user/notes.md')
  assert.equal(adaptFileDropPath(droppedFile), '/home/user/notes.md')
  assert.equal(adaptFileDropPath({ __wailsPath: '/tmp/a.png' }), '/tmp/a.png')
  assert.equal(adaptFileDropPath(null), '')
})

test('Option-C screencast 0x62 codec and custom scheme rewriting', async () => {
  const ack = encodeScreencastAck(42)
  assert.equal(ack.byteLength, 16)
  assert.equal(ack[0], SCREENCAST_KIND)
  assert.equal(ack[2], SCREENCAST_OPCODE_ACK)
  assert.equal(new DataView(ack.buffer).getUint32(4, true), 42)

  const vp = encodeScreencastViewportUpdate({ viewportWidth: 1280, viewportHeight: 720 })
  assert.equal(vp[0], SCREENCAST_KIND)
  assert.equal(vp[2], SCREENCAST_OPCODE_UPDATE_VIEWPORT)
  const vpMetaLen = new DataView(vp.buffer).getUint32(8, true)
  assert.deepEqual(JSON.parse(new TextDecoder().decode(vp.subarray(16, 16 + vpMetaLen))), {
    viewportWidth: 1280,
    viewportHeight: 720
  })

  // Construct a synthetic 0x62 Frame packet matching internal/browser/screencast.EncodeFrame.
  const meta = new TextEncoder().encode(JSON.stringify({ deviceWidth: 800, deviceHeight: 600 }))
  const img = new Uint8Array([0xff, 0xd8, 0xff, 0xd9])
  const pkt = new Uint8Array(16 + meta.byteLength + img.byteLength)
  const view = new DataView(pkt.buffer)
  pkt[0] = SCREENCAST_KIND
  pkt[1] = 1
  pkt[2] = SCREENCAST_OPCODE_FRAME
  pkt[3] = 1 // jpeg
  view.setUint32(4, 9, true)
  view.setUint32(8, meta.byteLength, true)
  view.setUint32(12, 0, true)
  pkt.set(meta, 16)
  pkt.set(img, 16 + meta.byteLength)

  const decoded = decodeScreencastFrame(pkt)
  assert.equal(decoded.seq, 9)
  assert.equal(decoded.format, 'jpeg')
  assert.deepEqual(decoded.metadata, { deviceWidth: 800, deviceHeight: 600 })
  assert.deepEqual(decoded.image, img)

  assert.equal(rewriteCustomSchemeUrl('orca-media://file/tok1'), '/__orca_scheme/orca-media/file/tok1')
  assert.equal(rewriteCustomSchemeUrl('orca-preview://abcd/doc.html'), '/__orca_scheme/orca-preview/abcd/doc.html')
  assert.equal(rewriteCustomSchemeUrl('orca-jira-image://attachment/123'), '/__orca_scheme/orca-jira-image/attachment/123')
  assert.equal(rewriteCustomSchemeUrl('orca-plugin-image://sha/abc'), '/__orca_scheme/orca-plugin-image/sha/abc')
  assert.equal(rewriteCustomSchemeUrl('orca-connector-avatar://image/xyz'), '/__orca_scheme/orca-connector-avatar/image/xyz')
  assert.equal(rewriteCustomSchemeUrl('https://example.com/a.png'), 'https://example.com/a.png')

  const transport = makeRecordingTransport()
  const api = createDesktopWindowApi(transport)
  await api.browser.sendScreencastAck('page-1', 7)
  assert.equal(transport.binaries.length, 1)
  assert.equal(transport.binaries[0].channel, 0x62)
  assert.equal(api.ownership.windowKey, 'popout-1')
  assert.equal(api.ownership.windowKind, 'popout')
})

test('wails-draggable transform and vite config entrypoints/alias', () => {
  const css = '.drag { -webkit-app-region: drag; } .nodrag { -webkit-app-region: no-drag; }'
  assert.equal(
    transformWailsDraggable(css, '/x/main.css'),
    '.drag { --wails-draggable: drag; } .nodrag { --wails-draggable: no-drag; }'
  )

  const tsx = `<div className="[-webkit-app-region:drag] [-webkit-app-region:initial]" style={{ WebkitAppRegion: 'no-drag' }} />`
  assert.equal(
    transformWailsDraggable(tsx, '/x/Header.tsx'),
    `<div className="[--wails-draggable:drag] [--wails-draggable:no-drag]" style={{ '--wails-draggable': 'no-drag' }} />`
  )

  assert.equal(DESKTOP_HTML_ROOTS.index.endsWith('upstream/src/renderer/index.html'), true)
  assert.equal(DESKTOP_HTML_ROOTS.popout.endsWith('upstream/src/renderer/popout.html'), true)
  assert.equal(DESKTOP_HTML_ROOTS.space.endsWith('upstream/src/renderer/space.html'), true)
  assert.equal(
    XTERM_LIGATURES_UMD_ALIAS.endsWith('upstream/node_modules/@xterm/addon-ligatures/lib/addon-ligatures.js'),
    true
  )

  const entryPlugin = createDesktopEntryPlugin()
  const injected = entryPlugin.transform(
    'import React from "react"\n',
    resolve(REPO_ROOT, 'upstream/src/renderer/src/popout.tsx')
  )
  assert.ok(injected && injected.code.startsWith("import '@orca-desktop/entry-desktop.ts'\n"))
  assert.equal(entryPlugin.transform('export const x = 1', '/other/file.ts'), null)
})
