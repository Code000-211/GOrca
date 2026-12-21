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
