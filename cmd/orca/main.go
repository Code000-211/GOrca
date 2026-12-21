// Command orca provides the standalone, pure-Go (CGO_ENABLED=0) CLI for the
// Orca Protocol v3 runtime over both local NDJSON Unix sockets and remote
// WebSocket + E2EE v2 transports.
package main

import (
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
