package daemon

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
	daemonpkg "github.com/Code000-211/GORCA/internal/daemon"
)

// Version is the production version string reported by orcad.
const Version = "1.4.214"

// Default subsystem capacity constants.
const (
	DefaultMaxBrowserPages        = 8
	DefaultMaxGitWorkers          = 4
	DefaultGitInteractiveHeadroom = 1
	DefaultMaxPluginCrashes       = contracts.MaxPluginCrashesInWindow
	DefaultMaxPluginSlots         = 4
	DefaultEventBusBuffer         = 256
)

// ErrPublicBindRefused is returned when a non-loopback bind host is requested
// without AllowPublic or with RefusePublic enabled.
var ErrPublicBindRefused = fmt.Errorf("%w: refusing to bind orcad to non-loopback address without --allow-public", contracts.ErrUnauthorized)

// Config defines the runtime configuration for assembling and running Daemon.
type Config struct {
	DataRoot               string
	SocketPath             string
	BindHost               string
	WSPort                 int
	FallbackPort           int
	PreferPinnedPort       bool
	RequirePinnedPort      bool
	AllowPublic            bool
	RefusePublic           bool
	NoPairing              bool
	WebRoot                string
	MobileWebRoot          string
	Managed                bool
	DisableWS              bool
	DisableRelay           bool
	RelayBaseURL           string
	RelayHostID            string
	MachineID              string
	HostID                 string
	OwnerID                string
	SourceID               string
	AppVersion             string
	RuntimeID              string
	AuthToken              string
	MaxBrowserPages        int
	MaxGitWorkers          int
	GitInteractiveHeadroom int
	MaxPluginCrashes       int
	MaxPluginSlots         int
	EventBusBuffer         int
	CheckLockOrder          bool
	UseMemoryKeyring        bool
	DisableCLITokenFallback bool
	DisableLiveBrowser      bool
	AutoImportSSHConfig     bool
	LockOptions             daemonpkg.LockOptions
}

// DefaultDataRoot returns the canonical per-user data root for orcad.
func DefaultDataRoot() string {
	if xdg := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); xdg != "" {
		return filepath.Join(xdg, "orca")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".orca")
	}
	return filepath.Join(os.TempDir(), "orca")
}

// DefaultConfig returns a Config pre-populated with safe loopback defaults.
func DefaultConfig(dataRoot string) Config {
	if dataRoot == "" {
		dataRoot = DefaultDataRoot()
	}
	return Config{
		DataRoot:               dataRoot,
		SocketPath:             filepath.Join(dataRoot, "orcad.sock"),
		BindHost:               "127.0.0.1",
		WSPort:                 contracts.DefaultWebSocketPort,
		AppVersion:             Version,
		HostID:                 "local",
		OwnerID:                "orcad-local",
		SourceID:               "orcad",
		MaxBrowserPages:        DefaultMaxBrowserPages,
		MaxGitWorkers:          DefaultMaxGitWorkers,
		GitInteractiveHeadroom: DefaultGitInteractiveHeadroom,
		MaxPluginCrashes:       DefaultMaxPluginCrashes,
		MaxPluginSlots:         DefaultMaxPluginSlots,
		EventBusBuffer:         DefaultEventBusBuffer,
		CheckLockOrder:         os.Getenv("ORCA_CHECK_LOCK_ORDER") == "1",
	}
}

func (c Config) withDefaults() Config {
	if c.DataRoot == "" {
		c.DataRoot = DefaultDataRoot()
	}
	if c.SocketPath == "" {
		c.SocketPath = filepath.Join(c.DataRoot, "orcad.sock")
	}
	if c.BindHost == "" {
		c.BindHost = "127.0.0.1"
	}
	if c.WSPort == 0 {
		if c.Managed {
			c.WSPort = contracts.ManagedOrcadBasePort
		} else {
			c.WSPort = contracts.DefaultWebSocketPort
		}
	}
	if c.AppVersion == "" {
		c.AppVersion = Version
	}
	if c.HostID == "" {
		c.HostID = "local"
	}
	if c.OwnerID == "" {
		c.OwnerID = "orcad-local"
	}
	if c.SourceID == "" {
		c.SourceID = "orcad"
	}
	if c.MachineID == "" {
		c.MachineID = defaultMachineID()
	}
	if c.MaxBrowserPages <= 0 {
		c.MaxBrowserPages = DefaultMaxBrowserPages
	}
	if c.MaxGitWorkers <= 0 {
		c.MaxGitWorkers = DefaultMaxGitWorkers
	}
	if c.GitInteractiveHeadroom <= 0 && c.MaxGitWorkers > 1 {
		c.GitInteractiveHeadroom = DefaultGitInteractiveHeadroom
	}
	if c.MaxPluginCrashes <= 0 {
		c.MaxPluginCrashes = DefaultMaxPluginCrashes
	}
	if c.MaxPluginSlots <= 0 {
		c.MaxPluginSlots = DefaultMaxPluginSlots
	}
	if c.EventBusBuffer <= 0 {
		c.EventBusBuffer = DefaultEventBusBuffer
	}
	return c
}

// Validate enforces fail-closed config invariants before any resource is acquired.
func (c Config) Validate() error {
	c = c.withDefaults()
	if strings.TrimSpace(c.DataRoot) == "" {
		return fmt.Errorf("%w: data root must not be empty", contracts.ErrInvalidParams)
	}
	if c.WSPort < 0 || c.WSPort > 65535 {
		return fmt.Errorf("%w: invalid ws port %d", contracts.ErrInvalidParams, c.WSPort)
	}
	if c.GitInteractiveHeadroom < 0 || c.GitInteractiveHeadroom >= c.MaxGitWorkers {
		return fmt.Errorf("%w: git interactive headroom (%d) must be in [0, %d)",
			contracts.ErrInvalidParams, c.GitInteractiveHeadroom, c.MaxGitWorkers)
	}
	if c.MaxBrowserPages <= 0 {
		return fmt.Errorf("%w: max browser pages must be > 0", contracts.ErrInvalidParams)
	}
	if c.MaxPluginCrashes <= 0 {
		return fmt.Errorf("%w: max plugin crashes must be > 0", contracts.ErrInvalidParams)
	}
	if c.MaxPluginSlots <= 0 {
		return fmt.Errorf("%w: max plugin slots must be > 0", contracts.ErrInvalidParams)
	}
	if !c.DisableWS {
		if !isLoopbackHost(c.BindHost) {
			if c.RefusePublic || !c.AllowPublic {
				return ErrPublicBindRefused
			}
		}
	}
	return nil
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(host)
	if h == "" {
		return true
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func defaultMachineID() string {
	for _, p := range []string{"/etc/machine-id", "/var/lib/dbus/machine-id"} {
		raw, err := os.ReadFile(p)
		if err == nil {
			if id := strings.TrimSpace(string(raw)); id != "" {
				return id
			}
		}
	}
	if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
		return "host:" + strings.TrimSpace(host)
	}
	return "unknown-machine"
}

// IsLockContentionError reports whether err indicates another live orcad owns
// the profile lock or a foreign-machine clone guard refused startup.
func IsLockContentionError(err error) bool {
	return errors.Is(err, daemonpkg.ErrLockAlreadyHeld) ||
		errors.Is(err, daemonpkg.ErrLiveLockCannotReclaim) ||
		errors.Is(err, contracts.ErrForeignMachineClone) ||
		errors.Is(err, daemonpkg.ErrForeignIdentity) ||
		errors.Is(err, daemonpkg.ErrLockUnreadable)
}
