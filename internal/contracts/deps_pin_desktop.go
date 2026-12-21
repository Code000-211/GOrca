//go:build depspin && desktop

// Package contracts pins the Wails v3 desktop shell dependency behind the
// `desktop` tag so headless `CGO_ENABLED=0` builds and tests never pull GTK C headers.
package contracts

import (
	_ "github.com/wailsapp/wails/v3/pkg/application"
)
