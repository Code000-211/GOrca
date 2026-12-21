// Vite configuration extending upstream/config/vite.web.config.ts for the
// Wails v3 desktop shell without modifying upstream/.
//
// Preserves:
//  - @xterm/addon-ligatures browser-safe UMD alias
//  - All 3 HTML window roots (index, popout, space)
//  - Build-time -webkit-app-region -> --wails-draggable transform
//  - Entry injection for frontend/src/entry-desktop.ts

import { resolve } from 'node:path'
import { pathToFileURL } from 'node:url'

const REPO_ROOT = resolve(import.meta.dirname, '..')
const UPSTREAM_ROOT = resolve(REPO_ROOT, 'upstream')
const RENDERER_ROOT = resolve(UPSTREAM_ROOT, 'src/renderer')
const FRONTEND_SRC = resolve(REPO_ROOT, 'frontend/src')

export const DESKTOP_HTML_ROOTS = {
  index: resolve(RENDERER_ROOT, 'index.html'),
  popout: resolve(RENDERER_ROOT, 'popout.html'),
  space: resolve(RENDERER_ROOT, 'space.html')
} as const

export const XTERM_LIGATURES_UMD_ALIAS = resolve(
  UPSTREAM_ROOT,
  'node_modules/@xterm/addon-ligatures/lib/addon-ligatures.js'
)

/**
 * Rewrites Electron/Chromium app-region syntax across CSS, Tailwind arbitrary
 * classes, and inline React style objects to Wails v3 `--wails-draggable`.
 */
export function transformWailsDraggable(code: string, id: string): string | null {
  if (id.endsWith('wails-draggable.css')) {
    return null
  }
  if (!code.includes('app-region') && !code.includes('AppRegion')) {
    return null
  }
  let next = code
  if (id.endsWith('.css') || id.endsWith('.scss')) {
    next = next.replace(
      /(?<!\[)-webkit-app-region\s*:\s*(drag|no-drag|initial)(?=\s*[;}\n]|$)/g,
      (_match, rawVal: string) => {
        const value = rawVal.trim() === 'drag' ? 'drag' : 'no-drag'
        return `--wails-draggable: ${value}`
      }
    )
  } else if (/\.[cm]?[jt]sx?$/.test(id)) {
    // Tailwind arbitrary classes: [-webkit-app-region:drag|no-drag|initial]
    next = next
      .replace(/\[-webkit-app-region:drag\]/g, '[--wails-draggable:drag]')
      .replace(/\[-webkit-app-region:(?:no-drag|initial)\]/g, '[--wails-draggable:no-drag]')
      // Inline React style object property: WebkitAppRegion: 'drag' | 'no-drag'
      .replace(/WebkitAppRegion(\s*:\s*['"](?:drag|no-drag)['"])/g, "'--wails-draggable'$1")
  }
  return next === code ? null : next
}

export function createWailsDraggablePlugin() {
  return {
    name: 'orca-wails-draggable',
    enforce: 'pre' as const,
    transform(code: string, id: string) {
      const cleanId = id.split('?', 1)[0] ?? id
      const transformed = transformWailsDraggable(code, cleanId)
      return transformed === null ? null : { code: transformed, map: null }
    }
  }
}

const DESKTOP_ENTRY_FILES = new Set([
  resolve(RENDERER_ROOT, 'src/main.tsx'),
  resolve(RENDERER_ROOT, 'src/popout.tsx'),
  resolve(RENDERER_ROOT, 'src/space.tsx')
])

export function createDesktopEntryPlugin() {
  const importLine = `import '@orca-desktop/entry-desktop.ts'\n`
  return {
    name: 'orca-desktop-entry-inject',
    enforce: 'pre' as const,
    transform(code: string, id: string) {
      const cleanId = id.split('?', 1)[0] ?? id
      if (!DESKTOP_ENTRY_FILES.has(cleanId)) {
        return null
      }
      if (code.includes('@orca-desktop/entry-desktop.ts')) {
        return null
      }
      return { code: importLine + code, map: null }
    }
  }
}

export async function createDesktopViteConfig() {
  const viteModuleUrl = pathToFileURL(
    resolve(UPSTREAM_ROOT, 'node_modules/vite/dist/node/index.js')
  ).href
  const { mergeConfig } = await import(viteModuleUrl)
  const { default: upstreamWebConfig } = await import('../upstream/config/vite.web.config.ts')

  return mergeConfig(upstreamWebConfig, {
    root: RENDERER_ROOT,
    base: './',
    plugins: [createWailsDraggablePlugin(), createDesktopEntryPlugin()],
    resolve: {
      alias: {
        // Re-assert the browser-safe UMD entry so node:diagnostics_channel is never bundled.
        '@xterm/addon-ligatures': XTERM_LIGATURES_UMD_ALIAS,
        '@renderer': resolve(RENDERER_ROOT, 'src'),
        '@': resolve(RENDERER_ROOT, 'src'),
        '@orca-desktop': FRONTEND_SRC
      }
    },
    build: {
      outDir: resolve(REPO_ROOT, 'frontend/dist'),
      emptyOutDir: true,
      target: 'es2022',
      rollupOptions: {
        input: { ...DESKTOP_HTML_ROOTS }
      }
    }
  })
}

export default createDesktopViteConfig
