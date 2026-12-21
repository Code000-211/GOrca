package daemon

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/registry"
)

const (
	hostedCLIAuthCacheTTL    = 10 * time.Second
	hostedCLIStatusTimeout   = 2500 * time.Millisecond
	hostedCLITokenTimeout    = 2000 * time.Millisecond
	hostedCLIVersionTimeout  = 1500 * time.Millisecond
)

// ghAuthAccount mirrors upstream shared/github/accounts/auth-types.ts GhAuthAccount.
type ghAuthAccount struct {
	Host     string   `json:"host"`
	User     string   `json:"user"`
	Active   bool     `json:"active"`
	EnvToken *string  `json:"envToken"`
	Source   string   `json:"source"` // "env" | "keyring"
	Scopes   []string `json:"scopes"`
}

type ghAuthProbeResult struct {
	Installed     bool
	Authenticated bool
	Accounts      []ghAuthAccount
	CheckedAt     time.Time
}

type glabAuthProbeResult struct {
	Installed     bool
	Authenticated bool
	CheckedAt     time.Time
}

var (
	hostedCLIProbeMu    sync.Mutex
	cachedGHProbe       *ghAuthProbeResult
	cachedGlabProbe     *glabAuthProbeResult
	cachedGHCapability  string
	cachedGHCapAt       time.Time
	cachedGHCapBinary   string

	reGHHostLine     = regexp.MustCompile(`(?i)^([a-z0-9][a-z0-9.-]*(?::\d+)?)\s*:?\s*$`)
	reGHLoggedInLine = regexp.MustCompile(`(?i)Logged in to (\S+) account (\S+)(?:\s+\(([^)]+)\))?`)
	reGHActiveLine   = regexp.MustCompile(`(?i)Active account:\s*(true|false)`)
	reGHScopesLine   = regexp.MustCompile(`(?i)Token scopes:\s*(.+)$`)
	reGHVersion      = regexp.MustCompile(`gh version (\d+)\.(\d+)`)
	reGlabSignedOut  = regexp.MustCompile(`(?i)no token|not logged in|401|invalid token|unauthorized`)
)

func resetHostedCLIProbeCache() {
	hostedCLIProbeMu.Lock()
	cachedGHProbe = nil
	cachedGlabProbe = nil
	cachedGHCapability = ""
	cachedGHCapAt = time.Time{}
	cachedGHCapBinary = ""
	hostedCLIProbeMu.Unlock()
}

func toGhAuthEnvToken(label string) string {
	switch label {
	case "GITHUB_TOKEN", "GH_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "GH_ENTERPRISE_TOKEN":
		return label
	default:
		return ""
	}
}

func activeGHEnvToken() (envVar string, token string) {
	for _, key := range []string{"GH_TOKEN", "GITHUB_TOKEN"} {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return key, v
		}
	}
	return "", ""
}

// parseGhAuthStatus parses `gh auth status` stdout+stderr into structured accounts,
// matching upstream src/main/github/accounts/auth-diagnose.ts parseAuthStatus.
func parseGhAuthStatus(text string) []ghAuthAccount {
	accounts := make([]ghAuthAccount, 0)
	currentHost := ""
	var current *ghAuthAccount

	flush := func() {
		if current != nil {
			if current.Scopes == nil {
				current.Scopes = []string{}
			}
			accounts = append(accounts, *current)
			current = nil
		}
	}

	for _, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		trimmed := strings.TrimSpace(line)
		if m := reGHHostLine.FindStringSubmatch(trimmed); m != nil && !strings.HasPrefix(strings.ToLower(trimmed), "logged") {
			currentHost = m[1]
			continue
		}
		if m := reGHLoggedInLine.FindStringSubmatch(line); m != nil {
			flush()
			host := m[1]
			if host == "" {
				host = currentHost
			}
			if host == "" {
				host = "github.com"
			}
			sourceLabel := strings.TrimSpace(m[3])
			envVar := toGhAuthEnvToken(sourceLabel)
			var envPtr *string
			source := "keyring"
			if envVar != "" {
				v := envVar
				envPtr = &v
				source = "env"
			}
			current = &ghAuthAccount{
				Host:     host,
				User:     m[2],
				Active:   false,
				EnvToken: envPtr,
				Source:   source,
				Scopes:   []string{},
			}
			continue
		}
		if current == nil {
			continue
		}
		if m := reGHActiveLine.FindStringSubmatch(line); m != nil {
			current.Active = strings.EqualFold(m[1], "true")
			continue
		}
		if m := reGHScopesLine.FindStringSubmatch(line); m != nil {
			parts := strings.Split(m[1], ",")
			scopes := make([]string, 0, len(parts))
			for _, part := range parts {
				s := strings.Trim(strings.TrimSpace(part), `'"`)
				if s != "" {
					scopes = append(scopes, s)
				}
			}
			current.Scopes = scopes
		}
	}
	flush()

	// Older gh versions may omit the explicit "Active account:" line when only one account is logged in.
	if len(accounts) == 1 && !accounts[0].Active {
		accounts[0].Active = true
	}
	return accounts
}

// probeGHCLIAuth inspects whether `gh` is installed and authenticated on this host.
func probeGHCLIAuth(ctx context.Context, force bool) ghAuthProbeResult {
	bin, err := registry.LookPathUser("gh")
	if err != nil {
		return ghAuthProbeResult{Installed: false, Authenticated: false, Accounts: []ghAuthAccount{}, CheckedAt: time.Now()}
	}

	if !force {
		hostedCLIProbeMu.Lock()
		if cachedGHProbe != nil && time.Since(cachedGHProbe.CheckedAt) < hostedCLIAuthCacheTTL {
			cp := *cachedGHProbe
			cp.Accounts = append([]ghAuthAccount(nil), cachedGHProbe.Accounts...)
			hostedCLIProbeMu.Unlock()
			return cp
		}
		hostedCLIProbeMu.Unlock()
	}

	res := ghAuthProbeResult{
		Installed: true,
		Accounts:  []ghAuthAccount{},
		CheckedAt: time.Now(),
	}

	tctx, cancel := context.WithTimeout(ctx, hostedCLIStatusTimeout)
	defer cancel()

	cmd := exec.CommandContext(tctx, bin, "auth", "status")
	cmd.Env = registry.EnrichEnvPATH(os.Environ(), "")
	out, runErr := cmd.CombinedOutput()
	text := string(out)
	accounts := parseGhAuthStatus(text)
	res.Accounts = accounts

	if runErr == nil {
		res.Authenticated = len(accounts) > 0 || strings.Contains(text, "Logged in") || strings.Contains(text, "Active account: true")
	} else if tctx.Err() == context.DeadlineExceeded {
		// Mirror upstream hosted-cli-auth-probe.ts: `gh auth status` checks online; on timeout,
		// fall back to local stored token read (`gh auth token`).
		if tok, tokErr := readGHStoredToken(ctx, bin); tokErr == nil && tok != "" {
			res.Authenticated = true
		}
	} else {
		// Some non-zero exits (e.g. multiple hosts where one failed or partial output) still report a valid login.
		res.Authenticated = len(accounts) > 0 || strings.Contains(text, "Logged in") || strings.Contains(text, "Active account: true")
	}

	// If env token is set and gh auth status failed/timed out offline, treat as authenticated.
	if !res.Authenticated {
		if _, envTok := activeGHEnvToken(); envTok != "" {
			res.Authenticated = true
		}
	}

	hostedCLIProbeMu.Lock()
	cp := res
	cp.Accounts = append([]ghAuthAccount(nil), res.Accounts...)
	cachedGHProbe = &cp
	hostedCLIProbeMu.Unlock()
	return res
}

func readGHStoredToken(ctx context.Context, bin string) (string, error) {
	tctx, cancel := context.WithTimeout(ctx, hostedCLITokenTimeout)
	defer cancel()
	cmd := exec.CommandContext(tctx, bin, "auth", "token")
	cmd.Env = registry.EnrichEnvPATH(os.Environ(), "")
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// probeGHMultiAccountCapability checks whether `gh --version` is >= 2.40 (supports `gh auth token --user`).
func probeGHMultiAccountCapability(ctx context.Context, force bool) string {
	bin, err := registry.LookPathUser("gh")
	if err != nil {
		return "unknown"
	}
	if !force {
		hostedCLIProbeMu.Lock()
		if cachedGHCapability != "" && cachedGHCapBinary == bin && time.Since(cachedGHCapAt) < 5*time.Minute {
			capVal := cachedGHCapability
			hostedCLIProbeMu.Unlock()
			return capVal
		}
		hostedCLIProbeMu.Unlock()
	}

	tctx, cancel := context.WithTimeout(ctx, hostedCLIVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(tctx, bin, "--version")
	cmd.Env = registry.EnrichEnvPATH(os.Environ(), "")
	out, err := cmd.CombinedOutput()
	capability := "unknown"
	if err == nil {
		if m := reGHVersion.FindStringSubmatch(string(out)); m != nil {
			major, err1 := strconv.Atoi(m[1])
			minor, err2 := strconv.Atoi(m[2])
			if err1 == nil && err2 == nil {
				if major > 2 || (major == 2 && minor >= 40) {
					capability = "supported"
				} else {
					capability = "unsupported"
				}
			}
		}
	}

	hostedCLIProbeMu.Lock()
	cachedGHCapability = capability
	cachedGHCapAt = time.Now()
	cachedGHCapBinary = bin
	hostedCLIProbeMu.Unlock()
	return capability
}

// probeGlabCLIAuth inspects whether `glab` is installed and authenticated on this host.
func probeGlabCLIAuth(ctx context.Context, force bool) glabAuthProbeResult {
	bin, err := registry.LookPathUser("glab")
	if err != nil {
		return glabAuthProbeResult{Installed: false, Authenticated: false, CheckedAt: time.Now()}
	}

	if !force {
		hostedCLIProbeMu.Lock()
		if cachedGlabProbe != nil && time.Since(cachedGlabProbe.CheckedAt) < hostedCLIAuthCacheTTL {
			cp := *cachedGlabProbe
			hostedCLIProbeMu.Unlock()
			return cp
		}
		hostedCLIProbeMu.Unlock()
	}

	res := glabAuthProbeResult{
		Installed: true,
		CheckedAt: time.Now(),
	}

	tctx, cancel := context.WithTimeout(ctx, hostedCLIStatusTimeout)
	defer cancel()

	cmd := exec.CommandContext(tctx, bin, "auth", "status")
	env := append(registry.EnrichEnvPATH(os.Environ(), ""),
		"GLAB_CHECK_UPDATE=false",
		"GLAB_SEND_TELEMETRY=false",
	)
	cmd.Env = env
	out, runErr := cmd.CombinedOutput()
	text := string(out)

	if runErr == nil {
		res.Authenticated = strings.Contains(text, "Logged in") || !reGlabSignedOut.MatchString(text)
	} else {
		res.Authenticated = strings.Contains(text, "Logged in")
	}

	hostedCLIProbeMu.Lock()
	cp := res
	cachedGlabProbe = &cp
	hostedCLIProbeMu.Unlock()
	return res
}
