//go:build depspin

// Package contracts pins core third-party dependencies for T-00 so that
// `go mod tidy` retains them before Wave 1 and Wave 2 packages import them.
// Normal builds and tests of internal/contracts are 100% Go standard library.
package contracts

import (
	_ "github.com/BurntSushi/toml"
	_ "github.com/creack/pty"
	_ "github.com/fsnotify/fsnotify"
	_ "github.com/go-rod/rod"
	_ "github.com/godbus/dbus/v5"
	_ "github.com/gorilla/websocket"
	_ "github.com/zalando/go-keyring"
	_ "golang.org/x/crypto/nacl/secretbox"
	_ "golang.org/x/crypto/ssh"
	_ "gopkg.in/yaml.v3"
	_ "modernc.org/sqlite"
)
