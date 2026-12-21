// Desktop shell bootstrap loaded before upstream main.tsx, popout.tsx, and
// space.tsx so polyfills, Wails CSS drag bridges, native file-drop hooks,
// custom URL scheme rewriting, and window.api are ready before React evaluates
// (including popout.tsx:45's settings.getSync()).

import './wails-draggable.css'
import {
  installCustomSchemeRewriter,
  installWailsFileDropBridge,
  installWebKitGtkPolyfills
} from './webkitgtk-polyfills.ts'
import { installDesktopWindowApi, createWailsRpcTransport } from './window-api-adapter.ts'

installWebKitGtkPolyfills(globalThis)
installCustomSchemeRewriter(globalThis)
installWailsFileDropBridge(globalThis)
installDesktopWindowApi(createWailsRpcTransport())
