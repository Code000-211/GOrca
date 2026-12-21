package acp

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

const (
	// AntigravityAgyChatHomeFolder is the Orca-owned chat home folder under stateDir.
	AntigravityAgyChatHomeFolder = "antigravity-agy-chat"
	// AntigravityLegacyChatHomeFolder is the retired server's chat home folder read in place.
	AntigravityLegacyChatHomeFolder = "antigravity-chat"
	// AntigravityACPHomeSubdir is the app-data subdirectory passed via --app-data-dir.
	AntigravityACPHomeSubdir = "antigravity-cli"
	// AntigravityTokenFileName is agy's OAuth token filename.
	AntigravityTokenFileName = "antigravity-oauth-token"
	// AntigravityNoLoginMarker marks a slot where Orca left no login file.
	AntigravityNoLoginMarker = AntigravityTokenFileName + ".orca-empty"
	// AntigravitySettingsMaxBytes caps settings.json reads (256 KiB).
	AntigravitySettingsMaxBytes = 256 * 1024
)

// AntigravityAuthMethod identifies how an Antigravity chat authenticates.
type AntigravityAuthMethod string

const (
	AgyAuthOAuthPersonal AntigravityAuthMethod = "oauth-personal"
	AgyAuthOAuthBusiness AntigravityAuthMethod = "oauth-business"
	AgyAuthGeminiAPIKey  AntigravityAuthMethod = "gemini-api-key"
	AgyAuthAgentPlatform AntigravityAuthMethod = "agent-platform"
)

// IsGoogle reports whether m uses agy's Google login.
func (m AntigravityAuthMethod) IsGoogle() bool {
	return m == "" || m == AgyAuthOAuthPersonal || m == AgyAuthOAuthBusiness
}

// AntigravityQuotaGroup classifies an Antigravity model into its shared quota pool.
type AntigravityQuotaGroup string

const (
	AgyQuotaGemini AntigravityQuotaGroup = "gemini"
	AgyQuota3P     AntigravityQuotaGroup = "3p"
	AgyQuotaAll    AntigravityQuotaGroup = "all"
)

var (
	agyGeminiModelPat = regexp.MustCompile(`(?i)^(?:google/)?(?:gemini|gemma)-|^tab_`)
	agy3PModelPat     = regexp.MustCompile(`(?i)^(?:anthropic/|openai/)?(?:claude-|gpt-|o[134](?:-|$))`)
)

// ClassifyAntigravityQuotaGroup maps a model ID to its quota group; unknown models cool all groups.
func ClassifyAntigravityQuotaGroup(modelID string) AntigravityQuotaGroup {
	id := strings.TrimSpace(modelID)
	switch {
	case id == "":
		return AgyQuotaAll
	case agyGeminiModelPat.MatchString(id):
		return AgyQuotaGemini
	case agy3PModelPat.MatchString(id):
		return AgyQuota3P
	default:
		return AgyQuotaAll
	}
}

// AntigravityHomeSpec identifies the isolated home directory selected for a launch.
type AntigravityHomeSpec struct {
	Variable   string // always GEMINI_HOME
	Path       string
	AppDataDir string
	IsOrcaHome bool
	AccountID  string
	AuthMethod AntigravityAuthMethod
}

// ResolveAntigravityHome selects either agy's host ~/.gemini home (for Google
// accounts with no per-account override) or an isolated Orca-owned home routed
// via --gemini-dir.
func ResolveAntigravityHome(
	userHome string,
	stateDir string,
	accountID string,
	method AntigravityAuthMethod,
) AntigravityHomeSpec {
	if method == "" {
		method = AgyAuthOAuthPersonal
	}
	if method.IsGoogle() && accountID == "" {
		return AntigravityHomeSpec{
			Variable:   "GEMINI_HOME",
			Path:       filepath.Join(userHome, ".gemini"),
			AppDataDir: AntigravityACPHomeSubdir,
			IsOrcaHome: false,
			AuthMethod: method,
		}
	}
	folder := AntigravityAgyChatHomeFolder
	path := filepath.Join(stateDir, folder)
	if accountID != "" {
		safe := sanitizeAccountFolder(accountID)
		path = filepath.Join(stateDir, folder, "accounts", safe)
	}
	return AntigravityHomeSpec{
		Variable:   "GEMINI_HOME",
		Path:       path,
		AppDataDir: AntigravityACPHomeSubdir,
		IsOrcaHome: true,
		AccountID:  accountID,
		AuthMethod: method,
	}
}

// AntigravityOrcaHomeArgs returns the --gemini-dir / --app-data-dir flags for
// isolated Orca-owned homes, or nil when running on agy's own host home.
func AntigravityOrcaHomeArgs(home AntigravityHomeSpec) []string {
	if !home.IsOrcaHome || home.Path == "" {
		return nil
	}
	appData := home.AppDataDir
	if appData == "" {
		appData = AntigravityACPHomeSubdir
	}
	return []string{"--gemini-dir", home.Path, "--app-data-dir", appData}
}

// ResolveDiscoveryHome picks the home directory used for model/session discovery.
func ResolveDiscoveryHome(userHome, stateDir string, accountID string, method AntigravityAuthMethod) string {
	return ResolveAntigravityHome(userHome, stateDir, accountID, method).Path
}

// ScrubAntigravityEnv copies env and removes cross-account credential keys so
// distinct accounts never bleed credentials into one another.
func ScrubAntigravityEnv(
	env map[string]string,
	home AntigravityHomeSpec,
	isWindows bool,
) map[string]string {
	out := make(map[string]string, len(env)+2)
	for k, v := range env {
		// On Windows, drop alternate-case updater flags that shadow the canonical key.
		if isWindows && strings.EqualFold(k, "AGY_CLI_DISABLE_AUTO_UPDATE") && k != "AGY_CLI_DISABLE_AUTO_UPDATE" {
			continue
		}
		// Never leak a host API key into a Google-OAuth Orca home.
		if home.IsOrcaHome && home.AuthMethod.IsGoogle() && strings.EqualFold(k, "GEMINI_API_KEY") {
			continue
		}
		out[k] = v
	}
	out["AGY_CLI_DISABLE_AUTO_UPDATE"] = "true"
	if home.Path != "" {
		out[home.Variable] = home.Path
		if home.IsOrcaHome {
			out["HOME"] = home.Path
			out["XDG_CONFIG_HOME"] = filepath.Join(home.Path, ".config")
		}
	}
	return out
}

// CredentialPresence summarizes which auth artifacts exist for an Antigravity home.
type CredentialPresence struct {
	HasAPIKeyEnv  bool
	HasOAuthToken bool
	HasSettings   bool
	SettingsPath  string
	TokenPath     string
}

// CheckCredentialPresence inspects the home directory and env without reading secrets into logs.
func CheckCredentialPresence(home AntigravityHomeSpec, env map[string]string) CredentialPresence {
	appData := home.AppDataDir
	if appData == "" {
		appData = AntigravityACPHomeSubdir
	}
	tokenPath := filepath.Join(home.Path, appData, AntigravityTokenFileName)
	settingsPath := filepath.Join(home.Path, appData, "settings.json")
	return CredentialPresence{
		HasAPIKeyEnv:  strings.TrimSpace(env["GEMINI_API_KEY"]) != "",
		HasOAuthToken: regularFileExists(tokenPath),
		HasSettings:   regularFileExists(settingsPath),
		SettingsPath:  settingsPath,
		TokenPath:     tokenPath,
	}
}

// NonGoogleAuthState classifies agy's settings.json.
type NonGoogleAuthState string

const (
	AuthStateGoogle    NonGoogleAuthState = "google"
	AuthStateNonGoogle NonGoogleAuthState = "nonGoogle"
	AuthStateUnusable  NonGoogleAuthState = "unusable"
)

// ReadNonGoogleAuthState reads settings.json under home and classifies whether it
// selects a non-Google provider/auth type. Unreadable, corrupt, or oversized
// files fail closed to AuthStateUnusable (never treated as personal Google auth).
func ReadNonGoogleAuthState(home AntigravityHomeSpec) NonGoogleAuthState {
	appData := home.AppDataDir
	if appData == "" {
		appData = AntigravityACPHomeSubdir
	}
	path := filepath.Join(home.Path, appData, "settings.json")
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return AuthStateGoogle
		}
		return AuthStateUnusable
	}
	if !info.Mode().IsRegular() || info.Size() > AntigravitySettingsMaxBytes {
		return AuthStateUnusable
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return AuthStateUnusable
	}
	// Strip UTF-8 BOM if present.
	raw = bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF})
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return AuthStateUnusable
	}
	if prov, ok := parsed["modelProvider"]; ok && prov != nil {
		if s, isStr := prov.(string); !isStr || strings.TrimSpace(s) != "" {
			return AuthStateNonGoogle
		}
	}
	if auth, ok := parsed["auth"].(map[string]any); ok {
		if t, ok := auth["type"].(string); ok && t != "" && t != string(AgyAuthOAuthPersonal) {
			return AuthStateNonGoogle
		}
	}
	return AuthStateGoogle
}

// StrandedLogin describes a slot folder where agy wrote a token file alongside
// Orca's empty-login marker (indicating a failed keychain write fallback).
type StrandedLogin struct {
	SlotDir    string
	TokenPath  string
	MarkerPath string
}

// DetectStrandedLogins scans immediate subdirectories of slotsDir for token
// files co-existing with AntigravityNoLoginMarker. Slots without the marker are
// never reported as stranded.
func DetectStrandedLogins(slotsDir string) ([]StrandedLogin, error) {
	entries, err := os.ReadDir(slotsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var found []StrandedLogin
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(slotsDir, entry.Name())
		markerPath := filepath.Join(dir, AntigravityNoLoginMarker)
		tokenPath := filepath.Join(dir, AntigravityTokenFileName)
		if regularFileExists(markerPath) && regularFileExists(tokenPath) {
			found = append(found, StrandedLogin{
				SlotDir:    dir,
				TokenPath:  tokenPath,
				MarkerPath: markerPath,
			})
		}
	}
	return found, nil
}

// AntigravityAccountProcessTracker tracks active PIDs per account ID, detects
// cross-account drift, and preserves selected account across restarts.
type AntigravityAccountProcessTracker struct {
	mu                sync.Mutex
	selectedAccount   string
	restartSelection  string
	processes         map[int]trackedProc
	confirmedCounts   map[string]int
	unconfirmedCounts map[string]int
	driftGen          uint64
	pendingSwitch     *switchHandle
}

type trackedProc struct {
	accountID string
	confirmed bool
}

type switchHandle struct {
	target   string
	openedAt uint64
}

// NewAntigravityAccountProcessTracker creates a new tracker.
func NewAntigravityAccountProcessTracker() *AntigravityAccountProcessTracker {
	return &AntigravityAccountProcessTracker{
		processes:         make(map[int]trackedProc),
		confirmedCounts:   make(map[string]int),
		unconfirmedCounts: make(map[string]int),
	}
}

// TrackProcess associates pid with accountID.
func (t *AntigravityAccountProcessTracker) TrackProcess(pid int, accountID string, confirmed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, exists := t.processes[pid]; exists {
		t.decrementLocked(prev)
	}
	t.processes[pid] = trackedProc{accountID: accountID, confirmed: confirmed}
	if confirmed {
		t.confirmedCounts[accountID]++
	} else {
		t.unconfirmedCounts[accountID]++
	}
}

// MarkExited removes pid from tracking.
func (t *AntigravityAccountProcessTracker) MarkExited(pid int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, exists := t.processes[pid]; exists {
		t.decrementLocked(prev)
		delete(t.processes, pid)
	}
}

// ActivePIDs returns all currently tracked PIDs for accountID.
func (t *AntigravityAccountProcessTracker) ActivePIDs(accountID string) []int {
	t.mu.Lock()
	defer t.mu.Unlock()
	var pids []int
	for pid, p := range t.processes {
		if p.accountID == accountID {
			pids = append(pids, pid)
		}
	}
	return pids
}

// HasTrackedProcess reports whether any live process is tracked for accountID.
func (t *AntigravityAccountProcessTracker) HasTrackedProcess(accountID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.confirmedCounts[accountID]+t.unconfirmedCounts[accountID] > 0
}

// OtherAccountRunning reports whether any tracked process belongs to an account other than selected.
func (t *AntigravityAccountProcessTracker) OtherAccountRunning(selected string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, c := range t.confirmedCounts {
		if c > 0 && id != selected {
			return true
		}
	}
	for id, c := range t.unconfirmedCounts {
		if c > 0 && id != selected {
			return true
		}
	}
	return false
}

// SelectAccount updates the active account selection and preserves it for restart.
// Returns the new drift generation when the selection changed.
func (t *AntigravityAccountProcessTracker) SelectAccount(accountID string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.selectedAccount != accountID {
		t.selectedAccount = accountID
		t.restartSelection = accountID
		t.driftGen++
	}
	return t.driftGen
}

// BeginSwitch opens a pending account switch bracket.
func (t *AntigravityAccountProcessTracker) BeginSwitch(target string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.driftGen++
	t.pendingSwitch = &switchHandle{target: target, openedAt: t.driftGen}
	t.restartSelection = target
	return t.driftGen
}

// ConfirmSwitch completes the switch if gen matches the active switch generation.
func (t *AntigravityAccountProcessTracker) ConfirmSwitch(gen uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pendingSwitch == nil || t.pendingSwitch.openedAt != gen {
		return false
	}
	t.selectedAccount = t.pendingSwitch.target
	t.restartSelection = t.pendingSwitch.target
	t.pendingSwitch = nil
	return true
}

// RestoreSelection returns the account ID preserved across restarts.
func (t *AntigravityAccountProcessTracker) RestoreSelection() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.restartSelection
}

// DriftGeneration returns the current monotonic drift counter.
func (t *AntigravityAccountProcessTracker) DriftGeneration() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.driftGen
}

func (t *AntigravityAccountProcessTracker) decrementLocked(p trackedProc) {
	if p.confirmed {
		t.confirmedCounts[p.accountID]--
		if t.confirmedCounts[p.accountID] <= 0 {
			delete(t.confirmedCounts, p.accountID)
		}
	} else {
		t.unconfirmedCounts[p.accountID]--
		if t.unconfirmedCounts[p.accountID] <= 0 {
			delete(t.unconfirmedCounts, p.accountID)
		}
	}
}

func regularFileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func sanitizeAccountFolder(id string) string {
	var b strings.Builder
	for _, r := range id {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	s := strings.Trim(b.String(), ".")
	if s == "" {
		return "default"
	}
	return s
}
