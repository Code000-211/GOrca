import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import test from 'node:test'

import {
  createDesktopWindowApi,
  createWailsRpcTransport,
  decodeScreencastFrame,
  encodeScreencastAck,
  encodeScreencastViewportUpdate,
  rewriteCustomSchemeUrl,
  unwrapWailsEventPayload,
  WAILS_BRIDGE_FQN_PREFIX,
  WINDOW_API_KEY_GROUPS,
  SCREENCAST_KIND,
  SCREENCAST_OPCODE_ACK,
  SCREENCAST_OPCODE_FRAME,
  SCREENCAST_OPCODE_UPDATE_VIEWPORT,
  TERMINAL_KIND
} from '../src/window-api-adapter.ts'
import { DROP_BACKEND_KEYS, DROP_KEYS, createDropStubs } from '../src/drop-stubs.ts'
import {
  adaptFileDropPath,
  installCustomSchemeRewriter,
  installWailsFileDropBridge,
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
      if (method === 'files.stat') {
        return { exists: params?.path === '/exists.txt' }
      }
      return { ok: true, method, params }
    },
    subscribe: (event, listener) => {
      subscriptions.set(event, listener)
      return () => subscriptions.delete(event)
    },
    sendBinary: async (channel, frame, targetId) => {
      binaries.push({ channel, frame, targetId })
    },
    openExternalUrl: async (url) => {
      calls.push({ method: 'shell.native.openExternal', params: url })
    },
    showOpenDialog: async (opts) => {
      calls.push({ method: 'shell.native.showOpenDialog', params: opts })
      return ['/picked/file.png']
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

test('routes consolidated usage to usage.call and account namespaces to orcad methods', async () => {
  const transport = makeRecordingTransport()
  const api = createDesktopWindowApi(transport)

  await api.claudeUsage.getSummary({ scope: 'user', range: '7d' })
  await api.codexUsage.refresh({ force: true })
  await api.openCodeUsage.getScanState('ui')
  await api.museUsage.getDaily({ scope: 'user', range: '30d' })
  await api.rateLimits.get()

  await api.codexAccounts.list()
  await api.codexAccounts.select({ accountId: 'acc-x', runtime: 'wsl', wslDistro: 'Ubuntu' })
  await api.claudeAccounts.select({ accountId: 'acc-1' })
  await api.antigravityAccounts.list()
  await api.opencodeGoCredentials.getStatus()
  await api.minimaxCredentials.getStatus()
  await api.zcodePlanCredentials.getStatus()
  await api.deepseekCredentials.getStatus()
  await api.grokAccounts.getStatus()
  await api.cursorAccounts.getStatus()
  await api.copilotAccounts.getStatus()

  assert.deepEqual(
    transport.calls.slice(0, 5).map((c) => [c.method, c.params.op, c.params.provider]),
    [
      ['usage.call', 'summary', 'claude'],
      ['usage.call', 'refresh', 'codex'],
      ['usage.call', 'scanState', 'opencode'],
      ['usage.call', 'daily', 'muse'],
      ['usage.call', 'rateLimits', undefined]
    ]
  )
  assert.equal(transport.calls[2].params.purpose, 'ui')
  assert.equal(transport.calls[5].method, 'accounts.list')
  assert.equal(transport.calls[5].params.provider, 'codex')
  assert.equal(transport.calls[6].method, 'accounts.selectCodexForTarget')
  assert.equal(transport.calls[7].method, 'accounts.selectClaude')
  assert.equal(transport.calls[8].method, 'accounts.antigravityList')
  assert.equal(transport.calls[10].method, 'accounts.minimaxCredentialsStatus')
})

test('namespace aliasing, multi-argument calls, platform.get, shell, and notifications', async () => {
  const transport = makeRecordingTransport()
  const api = createDesktopWindowApi(transport)

  // platform.get must be synchronous and return the upstream object shape.
  const plat = api.platform.get()
  assert.equal(typeof plat.platform, 'string')
  assert.equal(plat.windowMaterial, 'off')
  assert.equal('displayServer' in plat, true)

  // Namespace aliases
  await api.repos.list()
  await api.worktrees.create({ repoId: 'r1' })
  await api.fs.stat({ path: '/tmp' })
  await api.gh.listIssues({ repo: 'a/b' })
  await api.gl.listMRs({ project: 'a/b' })
  await api.automations.list()
  await api.projects.list()
  await api.projectGroups.list()
  await api.folderWorkspaces.list()
  await api.runtimeEnvironments.list()

  assert.deepEqual(
    transport.calls.slice(0, 10).map((c) => c.method),
    [
      'repo.list',
      'worktree.create',
      'files.stat',
      'github.listIssues',
      'gitlab.listMRs',
      'automation.list',
      'project.list',
      'projectGroup.list',
      'folderWorkspace.list',
      'runtimeEnvironment.list'
    ]
  )

  // Multi-argument calls must preserve args 2+
  transport.calls.length = 0
  await api.pty.write('pty-1', 'ls\n', 'user')
  await api.pty.resize('pty-1', 120, 40, { width: 8, height: 16 })
  await api.pty.kill('pty-1', { force: true })
  await api.session.get('host-1', { includeTabs: true })
  await api.ui.patchActivityMarks({ a: 1 }, ['a'])

  assert.deepEqual(transport.calls, [
    { method: 'terminal.send', params: { sessionId: 'pty-1', data: 'ls\n', inputKind: 'user' } },
    {
      method: 'terminal.resizeForClient',
      params: { sessionId: 'pty-1', cols: 120, rows: 40, cell: { width: 8, height: 16 } }
    },
    { method: 'terminal.close', params: { sessionId: 'pty-1', force: true } },
    { method: 'session.get', params: { hostId: 'host-1', includeTabs: true } },
    { method: 'ui.patchActivityMarks', params: { patch: { a: 1 }, live: ['a'] } }
  ])

  // shell.* and notifications.*
  transport.calls.length = 0
  assert.equal(await api.shell.pathExists('/exists.txt'), true)
  assert.deepEqual(await api.shell.pathsExist(['/exists.txt', '/missing.txt']), [true, false])
  assert.equal(await api.shell.pickImage(), '/picked/file.png')
  assert.equal(await api.shell.openFileUri('orca-media://file/tok'), 'opened')
  assert.equal(await api.shell.confirmUncHostAccess(), false)
  assert.equal(typeof api.shell.openInFileManager, 'function')
  assert.equal(typeof api.shell.openInExternalEditor, 'function')
  assert.equal(typeof api.shell.openForwardedUrl, 'function')
  assert.equal(typeof api.shell.openFilePath, 'function')
  assert.equal(typeof api.shell.pickAttachment, 'function')
  assert.equal(typeof api.shell.pickAttachments, 'function')
  assert.equal(typeof api.shell.pickRepoIconImage, 'function')
  assert.equal(typeof api.shell.pickAudio, 'function')
  assert.equal(typeof api.shell.pickDirectory, 'function')

  assert.deepEqual(await api.notifications.dispatch({ id: 'n1', title: 'Done', body: 'ok' }), {
    delivered: true
  })
  assert.deepEqual(await api.notifications.acknowledgeAttention(), { dismissed: 0 })
  assert.deepEqual(await api.notifications.dismiss(), { dismissed: 0 })
  assert.equal((await api.notifications.getPermissionStatus()).supported, true)
  assert.equal(await api.notifications.getDesktopAwayState(), undefined)
  assert.equal(typeof api.notifications.onPlayRequested(() => {}), 'function')
  assert.deepEqual(await api.notifications.playSound(), { played: false, reason: 'missing-path' })
})

test('drop stubs return safe neutral shapes covering all boot and settings methods', async () => {
  const stubs = createDropStubs()
  assert.equal(DROP_KEYS.length, 11)
  assert.equal(DROP_BACKEND_KEYS.length, 19)

  assert.deepEqual(stubs.e2e.getConfig(), {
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
  })
  assert.equal(typeof stubs.starNag.onShow(), 'function')
  assert.equal(typeof stubs.starNag.onHide(), 'function')
  assert.equal(typeof stubs.starNag.onRecorderChanged(), 'function')
  assert.deepEqual(await stubs.starNag.agentValueMoment(), { status: 'skipped' })
  assert.equal(await stubs.updater.getVersion(), '0.0.0-desktop')
  assert.equal(typeof stubs.updater.onStatus(() => {}), 'function')
  assert.equal(typeof stubs.updater.onClearDismissal(() => {}), 'function')
  assert.equal((await stubs.updater.listBuilds('beta')).ok, false)
  assert.equal((await stubs.cli.getInstallStatus()).state, 'unsupported')
  assert.equal((await stubs.cli.getWslInstallStatus()).supported, false)
  assert.equal((await stubs.diagnostics.getStatus()).localFileEnabled, false)
  assert.equal(await stubs.crashReports.getLatestPending(), null)
  assert.equal(stubs.crashReports.readHeapStatistics(), null)
  assert.equal((await stubs.orcaUninstall.getPlan()).canUninstall, false)
  assert.equal((await stubs.agentCliAutoUpdate.claimPrompt()).claimed, false)
  assert.deepEqual(await stubs.developerPermissions.getStatus(), [])
  assert.equal((await stubs.computerUsePermissions.getStatus()).platform, 'linux')
  assert.equal((await stubs.wslDriveProject.preview('p1')).projectId, 'p1')
  assert.deepEqual(await stubs.wslDriveProject.mappedDrives(['C']), [{ letter: 'C', share: null }])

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
  assert.equal(await stubs.memory.resourceWindowVisible(), true)
  assert.deepEqual(await stubs.codexConfigSync.status(), {
    state: 'synced',
    reason: null,
    systemConfigPath: ''
  })
})

test('createWailsRpcTransport uses real Wails v3 Call.ByName, Events.On, and /wails/runtime fallback', async () => {
  const savedWails = globalThis.wails
  const savedFetch = globalThis.fetch
  const savedLocation = globalThis.location
  const savedGo = globalThis.go

  try {
    const byNameCalls = []
    const eventHandlers = new Map()
    globalThis.wails = {
      Call: {
        ByName: async (fqn, ...args) => {
          byNameCalls.push({ fqn, args })
          if (fqn.endsWith('.InvokeRPC')) {
            return { ok: true, result: { echoed: args[0] } }
          }
          return { ok: true, fqn, args }
        }
      },
      Events: {
        On: (event, cb) => {
          eventHandlers.set(event, cb)
          return () => eventHandlers.delete(event)
        }
      }
    }

    const transport = createWailsRpcTransport()
    const rpcRes = await transport.invoke('status.get', { probe: true })
    assert.deepEqual(rpcRes, { echoed: 'status.get' })
    assert.equal(byNameCalls[0].fqn, `${WAILS_BRIDGE_FQN_PREFIX}InvokeRPC`)

    await transport.sendBinary(SCREENCAST_KIND, encodeScreencastAck(9), 'page-42')
    assert.equal(byNameCalls[1].fqn, `${WAILS_BRIDGE_FQN_PREFIX}SendScreencastControl`)
    assert.equal(byNameCalls[1].args[0], 'page-42')
    assert.equal(Array.isArray(byNameCalls[1].args[1]), true)

    await transport.sendBinary(TERMINAL_KIND, new Uint8Array([0x74, 1, 2, 3]), 'pty-9')
    assert.equal(byNameCalls[2].fqn, `${WAILS_BRIDGE_FQN_PREFIX}SendTerminalBinary`)
    assert.equal(byNameCalls[2].args[0], 'pty-9')

    await transport.ownershipClaim('pty-1', 'main')
    assert.equal(byNameCalls[3].fqn, `${WAILS_BRIDGE_FQN_PREFIX}ClaimPTY`)

    // Unwrap Wails v3 CustomEvent{name, data, sender} + PushEvent{event, payload, seq}
    let received = null
    const unsub = transport.subscribe('terminal.data', (p) => {
      received = p
    })
    eventHandlers.get('terminal.data')({
      name: 'terminal.data',
      sender: 'go',
      data: { event: 'terminal.data', seq: 5, payload: { chunk: 'hi' } }
    })
    assert.deepEqual(received, { chunk: 'hi' })
    unsub()
    assert.deepEqual(unwrapWailsEventPayload({ raw: 1 }), { raw: 1 })

    // Direct POST /wails/runtime fallback when window.wails.Call.ByName isn't attached yet
    delete globalThis.wails
    globalThis.location = { origin: 'http://wails.localhost' }
    let fetchedReq = null
    globalThis.fetch = async (url, init) => {
      fetchedReq = { url, init }
      return {
        ok: true,
        status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({ ok: true, result: 'from-http' })
      }
    }
    const fallbackRes = await transport.invoke('settings.get', {})
    assert.equal(fallbackRes, 'from-http')
    assert.equal(fetchedReq.url, 'http://wails.localhost/wails/runtime')
    assert.ok(fetchedReq.init.headers['x-wails-client-id'])
    const parsedBody = JSON.parse(fetchedReq.init.body)
    assert.equal(parsedBody.object, 0)
    assert.equal(parsedBody.method, 0)
    assert.equal(parsedBody.args.methodName, `${WAILS_BRIDGE_FQN_PREFIX}InvokeRPC`)
    assert.deepEqual(parsedBody.args.args, ['settings.get', {}])
  } finally {
    if (savedWails === undefined) delete globalThis.wails
    else globalThis.wails = savedWails
    if (savedFetch === undefined) delete globalThis.fetch
    else globalThis.fetch = savedFetch
    if (savedLocation === undefined) delete globalThis.location
    else globalThis.location = savedLocation
    if (savedGo === undefined) delete globalThis.go
    else globalThis.go = savedGo
  }
})

test('WebKitGTK polyfills, boot settings getSync, file-drop bridge, and scheme rewriter', async () => {
  const dropListeners = new Map()
  const fakeGlobal = {
    Promise: class FakePromise extends Promise {},
    Element: {
      prototype: {
        attrs: null,
        setAttribute(name, value) {
          this.attrs.set(name, value)
        }
      }
    },
    getComputedStyle: () => ({ display: 'block', visibility: 'visible', opacity: '1' }),
    __ORCA_BOOT__: {
      windowKey: 'popout',
      windowRoot: 'popout',
      platform: 'linux',
      settings: { theme: 'dark', appFontFamily: 'Inter' }
    },
    _wails: {},
    document: {
      addEventListener(type, fn) {
        dropListeners.set(type, fn)
      },
      removeEventListener(type) {
        dropListeners.delete(type)
      }
    },
    fetch: async (input) => ({ url: typeof input === 'string' ? input : input.url })
  }
  installWebKitGtkPolyfills(fakeGlobal)
  const uninstallDrop = installWailsFileDropBridge(fakeGlobal)
  const uninstallScheme = installCustomSchemeRewriter(fakeGlobal, '/__orca_scheme')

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
  fakeGlobal._wails.handlePlatformFileDrop(['/home/user/notes.md'], 10, 20)
  dropListeners.get('drop')({ dataTransfer: { files: [droppedFile] } })
  assert.equal(adaptFileDropPath(droppedFile), '/home/user/notes.md')
  registerFileDropPath(droppedFile, '/home/user/other.md')
  assert.equal(adaptFileDropPath(droppedFile), '/home/user/other.md')
  assert.equal(adaptFileDropPath({ __wailsPath: '/tmp/a.png' }), '/tmp/a.png')
  assert.equal(adaptFileDropPath(null), '')

  // Custom scheme rewriter intercepts fetch and Element.prototype.setAttribute
  const rewrittenFetch = await fakeGlobal.fetch('orca-jira-image://attachment/123')
  assert.equal(rewrittenFetch.url, '/__orca_scheme/orca-jira-image/attachment/123')
  const imgAttrs = { attrs: new Map() }
  fakeGlobal.Element.prototype.setAttribute.call(imgAttrs, 'src', 'orca-plugin-image://sha/abc')
  assert.equal(imgAttrs.attrs.get('src'), '/__orca_scheme/orca-plugin-image/sha/abc')

  uninstallDrop()
  uninstallScheme()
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
  assert.equal(transport.binaries[0].targetId, 'page-1')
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
