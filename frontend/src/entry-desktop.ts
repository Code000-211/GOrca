// Desktop shell bootstrap loaded before upstream main.tsx, popout.tsx, and
// space.tsx so polyfills, Wails CSS drag bridges, and window.api are ready
// before React evaluates (including popout.tsx:45's settings.getSync()).

import './wails-draggable.css'
import { installWebKitGtkPolyfills } from './webkitgtk-polyfills.ts'
import { installDesktopWindowApi, createWailsRpcTransport } from './window-api-adapter.ts'

installWebKitGtkPolyfills(globalThis)
installDesktopWindowApi(createWailsRpcTransport())
