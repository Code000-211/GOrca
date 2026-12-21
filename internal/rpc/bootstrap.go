// Package rpc implements the orcad Protocol v3 (min v2) transport layer and
// RPC router: orca-runtime.json bootstrap metadata, NDJSON Unix-socket server,
// WebSocket server with mandatory E2EE v2 framing, 5-prefix binary multiplexing,
// staged oversized replies, mobile allowlisting, and static web asset serving.
//
// Security-critical E2EE v2 anti-downgrade latching (close 4001), monotonic
// replay counters, pairing revocation, and relay host pinning delegate to
// Lean-verified internal/auth (T-10).
package rpc

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Protocol v3 version and WebSocket port-ladder constants matching upstream
// protocol-version.ts, runtime-bootstrap.ts, and ws-fallback-port-store.ts.
const (
	RuntimeProtocolVersion            = contracts.RuntimeProtocolVersion
	MinCompatibleRuntimeClientVersion = contracts.MinCompatibleRuntimeClientVersion
	MinCompatibleRuntimeServerVersion = contracts.MinCompatibleRuntimeServerVersion

	PrimaryRuntimeMetadataFile = contracts.PrimaryRuntimeMetadataFile
	FallbackPortFile           = "mobile-ws-fallback-port.json"

	DefaultWebSocketPort   = contracts.DefaultWebSocketPort // 6768
	DevPinnedWebSocketPort = 6769                           // reserved for dev; excluded from fallback ladder
	ManagedOrcadBasePort   = contracts.ManagedOrcadBasePort // 6800
	FallbackLadderSize     = 31

	maxMetadataFileBytes = 256 * 1024
)

// RuntimeMetadataPath returns the canonical path to orca-runtime.json under userDataPath.
func RuntimeMetadataPath(userDataPath string) string {
	return filepath.Join(userDataPath, PrimaryRuntimeMetadataFile)
}

// WriteRuntimeMetadata atomically writes orca-runtime.json with owner-only 0600 permissions.
func WriteRuntimeMetadata(userDataPath string, meta contracts.RuntimeMetadata) error {
	if userDataPath == "" {
		return fmt.Errorf("%w: empty userDataPath", contracts.ErrInvalidParams)
	}
	if meta.RuntimeID == "" {
		return fmt.Errorf("%w: empty runtimeId", contracts.ErrInvalidParams)
	}
	if meta.PID <= 0 {
		return fmt.Errorf("%w: invalid pid %d", contracts.ErrInvalidParams, meta.PID)
	}
	if meta.Transports == nil {
		meta.Transports = []contracts.RuntimeTransportMetadata{}
	}
	encoded, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("marshal runtime metadata: %w", err)
	}
	return writeSecureFile(RuntimeMetadataPath(userDataPath), encoded)
}

// ReadRuntimeMetadata reads and validates orca-runtime.json. A missing file returns (nil, nil).
// Non-regular files, oversized files, or non-owner-only permissions fail closed.
func ReadRuntimeMetadata(userDataPath string) (*contracts.RuntimeMetadata, error) {
	if userDataPath == "" {
		return nil, fmt.Errorf("%w: empty userDataPath", contracts.ErrInvalidParams)
	}
	raw, err := readSecureFile(RuntimeMetadataPath(userDataPath), maxMetadataFileBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var meta contracts.RuntimeMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, fmt.Errorf("%w: invalid runtime metadata json: %v", contracts.ErrInvalidState, err)
	}
	if meta.RuntimeID == "" || meta.PID <= 0 {
		return nil, fmt.Errorf("%w: runtime metadata missing runtimeId or pid", contracts.ErrInvalidState)
	}
	return &meta, nil
}

// ClearRuntimeMetadata removes orca-runtime.json if present.
func ClearRuntimeMetadata(userDataPath string) error {
	if userDataPath == "" {
		return fmt.Errorf("%w: empty userDataPath", contracts.ErrInvalidParams)
	}
	err := os.Remove(RuntimeMetadataPath(userDataPath))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// ClearRuntimeMetadataIfOwned removes orca-runtime.json only if both pid and
// runtimeId match the caller so an exiting process cannot erase a replacement.
func ClearRuntimeMetadataIfOwned(userDataPath string, ownedPID int, ownedRuntimeID string) (bool, error) {
	current, err := ReadRuntimeMetadata(userDataPath)
	if err != nil || current == nil {
		return false, err
	}
	if current.PID != ownedPID || current.RuntimeID != ownedRuntimeID {
		return false, nil
	}
	if err := ClearRuntimeMetadata(userDataPath); err != nil {
		return false, err
	}
	return true, nil
}

// WSFallbackPortLadder returns deterministic fallback ports above preferredPort,
// excluding DevPinnedWebSocketPort (6769). For preferredPort 6768 this yields 6770..6799.
func WSFallbackPortLadder(preferredPort int) []int {
	if preferredPort <= 0 || preferredPort >= 65535 {
		return nil
	}
	last := min(65535, preferredPort+FallbackLadderSize)
	ports := make([]int, 0, last-preferredPort)
	for p := preferredPort + 1; p <= last; p++ {
		if p == DevPinnedWebSocketPort {
			continue
		}
		ports = append(ports, p)
	}
	return ports
}

// ResolveCandidatePorts computes the exact WebSocket bind order matching upstream
// ws-transport.ts: strict pins return only preferredPort; otherwise persisted
// fallback precedes preferred (unless preferPinned is true), followed by unique
// ladder rungs.
func ResolveCandidatePorts(preferredPort, fallbackPort int, preferPinned, requirePinned bool, ladder []int) []int {
	if requirePinned {
		return []int{preferredPort}
	}
	var configured []int
	if fallbackPort > 0 && fallbackPort != preferredPort {
		if preferPinned {
			configured = []int{preferredPort, fallbackPort}
		} else {
			configured = []int{fallbackPort, preferredPort}
		}
	} else {
		configured = []int{preferredPort}
	}
	out := make([]int, 0, len(configured)+len(ladder))
	for _, p := range configured {
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	for _, p := range ladder {
		if p <= 0 || p > 65535 || slices.Contains(out, p) {
			continue
		}
		out = append(out, p)
	}
	return out
}

type fallbackPortEnvelope struct {
	Port int `json:"port"`
}

func isValidPort(p int) bool {
	return p > 0 && p <= 65535
}

// ReadWSFallbackPort reads the persisted WebSocket fallback port if valid.
func ReadWSFallbackPort(userDataPath string) (int, bool) {
	if userDataPath == "" {
		return 0, false
	}
	raw, err := readSecureFile(filepath.Join(userDataPath, FallbackPortFile), 1024)
	if err != nil {
		return 0, false
	}
	var env fallbackPortEnvelope
	if err := json.Unmarshal(raw, &env); err != nil || !isValidPort(env.Port) {
		return 0, false
	}
	return env.Port, true
}

// WriteWSFallbackPort atomically persists the resolved fallback WebSocket port with mode 0600.
func WriteWSFallbackPort(userDataPath string, port int) error {
	if userDataPath == "" || !isValidPort(port) {
		return fmt.Errorf("%w: invalid fallback port %d", contracts.ErrInvalidParams, port)
	}
	raw, err := json.Marshal(fallbackPortEnvelope{Port: port})
	if err != nil {
		return err
	}
	return writeSecureFile(filepath.Join(userDataPath, FallbackPortFile), raw)
}

// ClearWSFallbackPort removes the persisted fallback WebSocket port file if present.
func ClearWSFallbackPort(userDataPath string) error {
	if userDataPath == "" {
		return nil
	}
	err := os.Remove(filepath.Join(userDataPath, FallbackPortFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// GenerateAuthToken returns 32 bytes of cryptographically random base64url token material.
func GenerateAuthToken() (string, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate auth token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf[:]), nil
}

// GenerateRuntimeID returns a random RFC 4122 version 4 UUID string.
func GenerateRuntimeID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate runtime id: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func writeSecureFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".orca-tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp file: %w", err)
	}
	cleanup = false
	return nil
}

func readSecureFile(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s is not a regular file", contracts.ErrInvalidState, filepath.Base(path))
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds %d bytes", contracts.ErrMessageTooLarge, filepath.Base(path), maxBytes)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: %s permissions %04o are not owner-only", contracts.ErrInvalidState, filepath.Base(path), info.Mode().Perm())
	}
	return os.ReadFile(path)
}
