# Orca Desktop Frontend (`frontend/`)

Thin Wails v3 adapter wrapping the unchanged upstream React/Vite renderer (`../upstream/src/renderer/`) without modifying `upstream/`.

## Contents

- `src/window-api-adapter.ts` — Implements all **107 top-level `window.api` keys** (62 Active, 15 Consolidated → `usage.*` & `accounts.*`, 19 DropBackend, 11 Drop), plus Option-C Screencast `0x62` framing matching `internal/browser/screencast/protocol.go` and custom scheme rewriting (`/__orca_scheme/<scheme>/...`).
- `src/drop-stubs.ts` — Safe 1-line no-op/neutral stubs for the 11 `DROP` and 19 `DROP-BACKEND` keys matching `upstream/src/renderer/src/web/web-preload-api.ts`.
- `src/webkitgtk-polyfills.ts` — Minimal WebKitGTK ≥ 2.46 polyfills (`Promise.withResolvers`, `requestIdleCallback`/`cancelIdleCallback`, `Element.prototype.checkVisibility`), pre-injected `window.__ORCA_BOOT__` synchronous settings reader (eliminating `popout.tsx:45` sync IPC), and `adaptFileDropPath` for Wails v3 file drops.
- `src/wails-draggable.css` — CSS bridge mapping `-webkit-app-region: drag/no-drag` to Wails v3 `--wails-draggable`.
- `src/entry-desktop.ts` — Pre-bootstrap entrypoint injected before upstream `main.tsx`, `popout.tsx`, and `space.tsx`.
- `vite.config.ts` — Extends `upstream/config/vite.web.config.ts`, preserves the `@xterm/addon-ligatures` UMD alias, builds all 3 HTML roots (`index`, `popout`, `space`) into `frontend/dist/`, and transforms `-webkit-app-region` / `WebkitAppRegion` at build time.

## Test (zero npm install required on Node ≥ 22)

```bash
cd frontend
node --test tests/adapter.test.mjs
```

## Build & Dev

Ensure upstream dependencies are installed in `../upstream/node_modules`:

```bash
cd frontend
npm run dev    # start Vite dev server for index/popout/space roots
npm run build  # emit production bundle to frontend/dist/
```

Run the desktop shell against the built assets:

```bash
# On Linux with GTK / WebKitGTK dev headers:
go build -tags desktop -o orca-desktop ./cmd/orca-desktop
./orca-desktop --assets-dir frontend/dist
```
