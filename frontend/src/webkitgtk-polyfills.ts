// Lightweight WebKitGTK >= 2.46 polyfills and desktop boot helpers loaded
// before any upstream React root evaluates (index.tsx, popout.tsx, space.tsx).

export interface OrcaBootState {
  windowKey: string
  windowRoot: 'index' | 'popout' | 'space'
  runtimeId?: string
  platform: string
  locale?: string
  theme?: string
  settings?: Record<string, unknown>
  schemeBase?: string
  bootVersion?: number
}

interface GlobalWithBoot {
  __ORCA_BOOT__?: OrcaBootState
  __ORCA_FILE_DROP_PATHS__?: WeakMap<object, string>
  requestIdleCallback?: (cb: IdleCallback, options?: { timeout?: number }) => number
  cancelIdleCallback?: (id: number) => void
  Promise: PromiseConstructor & {
    withResolvers?: <T>() => {
      promise: Promise<T>
      resolve: (value: T | PromiseLike<T>) => void
      reject: (reason?: unknown) => void
    }
  }
  Element?: {
    prototype: {
      checkVisibility?: (options?: Record<string, unknown>) => boolean
    }
  }
  getComputedStyle?: (el: Element) => CSSStyleDeclaration
}

type IdleDeadlineLike = {
  didTimeout: boolean
  timeRemaining: () => number
}
type IdleCallback = (deadline: IdleDeadlineLike) => void

const fileDropRegistry = new WeakMap<object, string>()

/** Registers a native filesystem path supplied by Wails v3 file-drop events. */
export function registerFileDropPath(file: object, nativePath: string): void {
  if (file && typeof file === 'object' && nativePath) {
    fileDropRegistry.set(file, nativePath)
  }
}

/**
 * Adapts the 3 upstream window.api.fs.getPathForFile(file) call sites to Wails v3
 * file-drop metadata (no Electron webUtils.getPathForFile in WebKitGTK).
 */
export function adaptFileDropPath(file: unknown): string {
  if (!file || typeof file !== 'object') {
    return ''
  }
  const registered = fileDropRegistry.get(file)
  if (registered) {
    return registered
  }
  const candidate = file as { __wailsPath?: unknown; path?: unknown }
  if (typeof candidate.__wailsPath === 'string' && candidate.__wailsPath.length > 0) {
    return candidate.__wailsPath
  }
  if (typeof candidate.path === 'string' && candidate.path.length > 0) {
    return candidate.path
  }
  return ''
}

/** Returns the BootState injected into <head> by internal/app/shell. */
export function getBootState(target: object = globalThis): OrcaBootState | null {
  const g = target as GlobalWithBoot
  return g.__ORCA_BOOT__ ?? null
}

/**
 * Synchronously reads pre-injected settings JSON so popout.tsx:45's
 * window.api.settings.getSync() never triggers synchronous IPC or OS-theme flash.
 */
export function readBootSettingsSync(target: object = globalThis): Record<string, unknown> | null {
  const boot = getBootState(target)
  if (!boot?.settings || typeof boot.settings !== 'object') {
    return null
  }
  return boot.settings
}

/**
 * Installs minimal WebKitGTK >= 2.46 polyfills:
 *  - Promise.withResolvers
 *  - requestIdleCallback / cancelIdleCallback
 *  - Element.prototype.checkVisibility
 */
export function installWebKitGtkPolyfills(target: object = globalThis): void {
  const g = target as GlobalWithBoot

  if (typeof g.Promise?.withResolvers !== 'function' && g.Promise) {
    g.Promise.withResolvers = function withResolvers<T>() {
      let resolve!: (value: T | PromiseLike<T>) => void
      let reject!: (reason?: unknown) => void
      const promise = new Promise<T>((res, rej) => {
        resolve = res
        reject = rej
      })
      return { promise, resolve, reject }
    }
  }

  if (typeof g.requestIdleCallback !== 'function') {
    let nextId = 1
    const timers = new Map<number, ReturnType<typeof setTimeout>>()
    g.requestIdleCallback = (cb: IdleCallback, options?: { timeout?: number }): number => {
      const id = nextId++
      const start = Date.now()
      const delay = options?.timeout !== undefined ? Math.min(Math.max(0, options.timeout), 50) : 16
      const handle = setTimeout(() => {
        timers.delete(id)
        cb({
          didTimeout: options?.timeout !== undefined && Date.now() - start >= options.timeout,
          timeRemaining: () => Math.max(0, 50 - (Date.now() - start))
        })
      }, delay)
      timers.set(id, handle)
      return id
    }
    g.cancelIdleCallback = (id: number): void => {
      const handle = timers.get(id)
      if (handle !== undefined) {
        clearTimeout(handle)
        timers.delete(id)
      }
    }
  }

  if (g.Element?.prototype && typeof g.Element.prototype.checkVisibility !== 'function') {
    g.Element.prototype.checkVisibility = function checkVisibility(
      this: Element,
      options?: Record<string, unknown>
    ): boolean {
      const el = this as unknown as {
        isConnected?: boolean
        getClientRects?: () => { length: number }
      }
      if (el.isConnected === false) {
        return false
      }
      if (typeof g.getComputedStyle === 'function') {
        const style = g.getComputedStyle(this)
        if (style.display === 'none') {
          return false
        }
        if (options?.visibilityProperty && style.visibility !== 'visible') {
          return false
        }
        if (options?.opacityProperty && style.opacity === '0') {
          return false
        }
      }
      if (typeof el.getClientRects === 'function' && el.getClientRects().length === 0) {
        return false
      }
      return true
    }
  }

  g.__ORCA_FILE_DROP_PATHS__ = fileDropRegistry
}

const CUSTOM_SCHEME_LIST = [
  'orca-media',
  'orca-preview',
  'orca-jira-image',
  'orca-plugin-image',
  'orca-connector-avatar'
] as const

const CUSTOM_SCHEME_RE = /(orca-media|orca-preview|orca-jira-image|orca-plugin-image|orca-connector-avatar):\/\//g
const REWRITTEN_ATTRS = ['src', 'href', 'poster', 'srcset'] as const

function rewriteSchemeText(value: string, schemeBase: string): string {
  if (!value || !value.includes('orca-')) {
    return value
  }
  return value.replace(CUSTOM_SCHEME_RE, (_m, scheme: string) => `${schemeBase}/${scheme}/`)
}

function hasCustomScheme(value: string): boolean {
  for (const scheme of CUSTOM_SCHEME_LIST) {
    if (value.includes(`${scheme}://`)) {
      return true
    }
  }
  return false
}

function rewriteElementSchemes(el: unknown, schemeBase: string): void {
  if (!el || typeof el !== 'object') {
    return
  }
  const node = el as {
    getAttribute?: (name: string) => string | null
    setAttribute?: (name: string, value: string) => void
    querySelectorAll?: (selector: string) => ArrayLike<unknown>
  }
  if (typeof node.getAttribute === 'function' && typeof node.setAttribute === 'function') {
    for (const attr of REWRITTEN_ATTRS) {
      const current = node.getAttribute(attr)
      if (current && hasCustomScheme(current)) {
        const next = rewriteSchemeText(current, schemeBase)
        if (next !== current) {
          node.setAttribute(attr, next)
        }
      }
    }
    const style = node.getAttribute('style')
    if (style && hasCustomScheme(style)) {
      const next = rewriteSchemeText(style, schemeBase)
      if (next !== style) {
        node.setAttribute('style', next)
      }
    }
  }
}

/**
 * Installs Wails v3 native file-drop bridging so window.api.fs.getPathForFile(file)
 * resolves native paths dropped onto WebKitGTK windows.
 */
export function installWailsFileDropBridge(target: object = globalThis): () => void {
  const g = target as {
    _wails?: {
      handlePlatformFileDrop?: (filenames: string[], x: number, y: number) => void
    }
    wails?: {
      Events?: {
        On?: (name: string, cb: (ev: unknown) => void) => () => void
      }
    }
    document?: {
      addEventListener?: (type: string, listener: (ev: unknown) => void, options?: unknown) => void
      removeEventListener?: (type: string, listener: (ev: unknown) => void, options?: unknown) => void
    }
    __ORCA_WAILS_DROP_BRIDGE_INSTALLED__?: boolean
  }
  if (g.__ORCA_WAILS_DROP_BRIDGE_INSTALLED__) {
    return () => {}
  }
  g.__ORCA_WAILS_DROP_BRIDGE_INSTALLED__ = true

  let pendingDrop: { paths: string[]; at: number } | null = null
  const DROP_TTL_MS = 2500

  const recordPaths = (paths: unknown): void => {
    if (!Array.isArray(paths)) {
      return
    }
    const filtered = paths.filter((p): p is string => typeof p === 'string' && p.length > 0)
    if (filtered.length > 0) {
      pendingDrop = { paths: filtered, at: Date.now() }
    }
  }

  const baseName = (p: string): string => {
    const idx = Math.max(p.lastIndexOf('/'), p.lastIndexOf('\\'))
    return idx >= 0 ? p.slice(idx + 1) : p
  }

  const bindDropFiles = (files: ArrayLike<unknown>, paths: string[]): void => {
    const remaining = [...paths]
    for (let i = 0; i < files.length; i++) {
      const file = files[i] as { name?: string } | null
      if (!file || typeof file !== 'object') {
        continue
      }
      let matchIndex = -1
      if (typeof file.name === 'string' && file.name.length > 0) {
        matchIndex = remaining.findIndex((p) => baseName(p) === file.name)
      }
      if (matchIndex < 0 && remaining.length > 0) {
        matchIndex = 0
      }
      if (matchIndex >= 0) {
        const [nativePath] = remaining.splice(matchIndex, 1)
        if (nativePath) {
          registerFileDropPath(file, nativePath)
        }
      }
    }
  }

  // Hook window._wails.handlePlatformFileDrop (called directly by Wails v3 GTK/WebKitGTK).
  const wailsInternal = (g._wails = g._wails ?? {})
  const origHandleDrop = wailsInternal.handlePlatformFileDrop
  wailsInternal.handlePlatformFileDrop = (filenames: string[], x: number, y: number): void => {
    recordPaths(filenames)
    if (typeof origHandleDrop === 'function') {
      origHandleDrop(filenames, x, y)
    }
  }

  // Also subscribe to common:WindowFilesDropped when Wails runtime Events is present.
  let unsubEvent: (() => void) | undefined
  if (typeof g.wails?.Events?.On === 'function') {
    unsubEvent = g.wails.Events.On('common:WindowFilesDropped', (ev: unknown) => {
      const data =
        ev && typeof ev === 'object' && 'data' in ev
          ? (ev as { data?: { filenames?: unknown; files?: unknown } }).data
          : (ev as { filenames?: unknown; files?: unknown } | null)
      recordPaths(data?.filenames ?? data?.files)
    })
  }

  // Capture-phase drop listener attaches native paths to File objects before React reads them.
  const onDomDrop = (ev: unknown): void => {
    if (!pendingDrop || Date.now() - pendingDrop.at > DROP_TTL_MS) {
      pendingDrop = null
      return
    }
    const files = (ev as { dataTransfer?: { files?: ArrayLike<unknown> } } | null)?.dataTransfer?.files
    if (files && files.length > 0) {
      bindDropFiles(files, pendingDrop.paths)
      pendingDrop = null
    }
  }
  g.document?.addEventListener?.('drop', onDomDrop, { capture: true })

  return () => {
    g.__ORCA_WAILS_DROP_BRIDGE_INSTALLED__ = false
    if (wailsInternal.handlePlatformFileDrop) {
      wailsInternal.handlePlatformFileDrop = origHandleDrop
    }
    unsubEvent?.()
    g.document?.removeEventListener?.('drop', onDomDrop, { capture: true })
  }
}

/**
 * Rewrites custom Orca schemes (orca-media, orca-preview, orca-jira-image,
 * orca-plugin-image, orca-connector-avatar) to AssetServer proxy URLs
 * (`/__orca_scheme/<scheme>/...`) across fetch, Image.src, setAttribute,
 * and dynamic DOM mutations in WebKitGTK.
 */
export function installCustomSchemeRewriter(
  target: object = globalThis,
  schemeBase?: string
): () => void {
  const g = target as {
    __ORCA_SCHEME_REWRITER_INSTALLED__?: boolean
    fetch?: (input: unknown, init?: unknown) => Promise<Response>
    Request?: new (input: unknown, init?: unknown) => { url: string }
    HTMLImageElement?: { prototype: object }
    Element?: { prototype: { setAttribute?: (name: string, value: string) => void } }
    MutationObserver?: new (cb: (records: Array<{ type: string; target?: unknown; addedNodes?: ArrayLike<unknown> }>) => void) => {
      observe: (node: unknown, opts: Record<string, unknown>) => void
      disconnect: () => void
    }
    document?: {
      documentElement?: unknown
      querySelectorAll?: (selector: string) => ArrayLike<unknown>
    }
  }
  if (g.__ORCA_SCHEME_REWRITER_INSTALLED__) {
    return () => {}
  }
  g.__ORCA_SCHEME_REWRITER_INSTALLED__ = true

  const base = schemeBase ?? getBootState(target)?.schemeBase ?? '/__orca_scheme'
  const origFetch = g.fetch
  if (typeof origFetch === 'function') {
    g.fetch = function wrappedFetch(input: unknown, init?: unknown): Promise<Response> {
      if (typeof input === 'string' && hasCustomScheme(input)) {
        return origFetch.call(this, rewriteSchemeText(input, base), init)
      }
      if (input && typeof input === 'object' && 'url' in input) {
        const reqUrl = (input as { url?: unknown }).url
        if (typeof reqUrl === 'string' && hasCustomScheme(reqUrl)) {
          const rewritten = rewriteSchemeText(reqUrl, base)
          if (typeof g.Request === 'function') {
            return origFetch.call(this, new g.Request(rewritten, input), init)
          }
          return origFetch.call(this, rewritten, init)
        }
      }
      return origFetch.call(this, input, init)
    }
  }

  // Intercept Element.prototype.setAttribute for src/href/poster/srcset/style.
  const origSetAttr = g.Element?.prototype?.setAttribute
  if (g.Element?.prototype && typeof origSetAttr === 'function') {
    g.Element.prototype.setAttribute = function wrappedSetAttribute(
      this: unknown,
      name: string,
      value: string
    ): void {
      const lower = name.toLowerCase()
      if (
        typeof value === 'string' &&
        (lower === 'src' || lower === 'href' || lower === 'poster' || lower === 'srcset' || lower === 'style') &&
        hasCustomScheme(value)
      ) {
        return origSetAttr.call(this, name, rewriteSchemeText(value, base))
      }
      return origSetAttr.call(this, name, value)
    }
  }

  // Intercept HTMLImageElement.prototype.src property assignment.
  let origImgSrcDesc: PropertyDescriptor | undefined
  if (g.HTMLImageElement?.prototype) {
    origImgSrcDesc = Object.getOwnPropertyDescriptor(g.HTMLImageElement.prototype, 'src')
    if (origImgSrcDesc?.set && origImgSrcDesc.configurable) {
      const origSet = origImgSrcDesc.set
      Object.defineProperty(g.HTMLImageElement.prototype, 'src', {
        ...origImgSrcDesc,
        set(this: unknown, value: string) {
          const next = typeof value === 'string' ? rewriteSchemeText(value, base) : value
          origSet.call(this, next)
        }
      })
    }
  }

  // Sweep existing elements and observe future DOM mutations.
  const sweep = (root: unknown): void => {
    rewriteElementSchemes(root, base)
    const queryable = root as { querySelectorAll?: (selector: string) => ArrayLike<unknown> } | null
    if (typeof queryable?.querySelectorAll === 'function') {
      const nodes = queryable.querySelectorAll('[src],[href],[poster],[srcset],[style]')
      for (let i = 0; i < nodes.length; i++) {
        rewriteElementSchemes(nodes[i], base)
      }
    }
  }

  let observer: { disconnect: () => void } | undefined
  if (g.document?.documentElement) {
    sweep(g.document)
    if (typeof g.MutationObserver === 'function') {
      const obs = new g.MutationObserver((records) => {
        for (const rec of records) {
          if (rec.type === 'attributes') {
            rewriteElementSchemes(rec.target, base)
          } else if (rec.type === 'childList' && rec.addedNodes) {
            for (let i = 0; i < rec.addedNodes.length; i++) {
              sweep(rec.addedNodes[i])
            }
          }
        }
      })
      obs.observe(g.document.documentElement, {
        subtree: true,
        childList: true,
        attributes: true,
        attributeFilter: ['src', 'href', 'poster', 'srcset', 'style']
      })
      observer = obs
    }
  }

  return () => {
    g.__ORCA_SCHEME_REWRITER_INSTALLED__ = false
    if (origFetch) {
      g.fetch = origFetch
    }
    if (g.Element?.prototype && origSetAttr) {
      g.Element.prototype.setAttribute = origSetAttr
    }
    if (g.HTMLImageElement?.prototype && origImgSrcDesc) {
      Object.defineProperty(g.HTMLImageElement.prototype, 'src', origImgSrcDesc)
    }
    observer?.disconnect()
  }
}
