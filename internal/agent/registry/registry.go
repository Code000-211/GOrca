package registry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Registry sentinel errors.
var (
	ErrUnknownProvider    = errors.New("unknown_provider")
	ErrProviderNoHooks    = errors.New("provider_has_no_hooks")
	ErrProviderNotBYOK    = errors.New("provider_not_byok")
	ErrInvalidLaunchInput = errors.New("invalid_launch_input")
)

// SecretStore abstracts encrypted BYOK credential lookups without coupling the registry
// to OS keychains or disk layouts.
type SecretStore interface {
	Has(secretFile string) (bool, error)
	Read(secretFile string) (string, error)
}

// EnvLookup resolves an environment variable (defaults to os.LookupEnv).
type EnvLookup func(key string) (string, bool)

// BinaryFinder locates a provider CLI executable on PATH (defaults to exec.LookPath).
type BinaryFinder func(name string) (string, error)

// RegistryOption customizes a Registry.
type RegistryOption func(*Registry)

// WithSecretStore injects a SecretStore for BYOK key availability checks.
func WithSecretStore(store SecretStore) RegistryOption {
	return func(r *Registry) {
		r.secrets = store
	}
}

// WithEnvLookup overrides environment variable lookup (useful in tests).
func WithEnvLookup(fn EnvLookup) RegistryOption {
	return func(r *Registry) {
		if fn != nil {
			r.envLookup = fn
		}
	}
}

// WithBinaryFinder overrides CLI binary lookup (useful in tests).
func WithBinaryFinder(fn BinaryFinder) RegistryOption {
	return func(r *Registry) {
		if fn != nil {
			r.findBinary = fn
		}
	}
}

// CLIDetection reports whether a provider's CLI binary was found.
type CLIDetection struct {
	ProviderID string `json:"providerId"`
	Binary     string `json:"binary"`
	Path       string `json:"path"`
	Found      bool   `json:"found"`
}

// BYOKStatus summarizes credential availability for a BYOK-capable provider.
type BYOKStatus struct {
	ProviderID string
	Available  bool
	Source     string // "saved", "env", or "none"
	EnvVar     string
	SecretFile string
}

// HookConfigPlan captures the declarative hook configuration to install for a provider.
type HookConfigPlan struct {
	ProviderID           string
	Protocol             HookProtocolKind
	ConfigPath           string
	ScriptPath           string
	Events               []string
	RequiresEnvAllowlist bool
	EnvAllowlist         []string
	EndpointURL          string
}

// LaunchRequest specifies parameters for resolving and spawning a provider PTY.
type LaunchRequest struct {
	ProviderID  string
	SessionID   string
	PaneKey     string
	WorktreeID  string
	Cols        uint16
	Rows        uint16
	ExtraArgs   []string
	ExtraEnv    map[string]string
	HookURL     string
	HookToken   string
}

// LaunchSpec is the resolved, ready-to-execute PTY launch descriptor for a provider.
type LaunchSpec struct {
	ProviderID string
	Binary     string
	Args       []string
	Cols       uint16
	Rows       uint16
	Env        map[string]string
}

// Registry provides immutable lookup, CLI detection, BYOK availability checks,
// declarative hook config planning, and PTY launch resolution for all 9 providers.
type Registry struct {
	specs      []ProviderSpec
	byID       map[string]ProviderSpec
	aliases    map[string]string
	secrets    SecretStore
	envLookup  EnvLookup
	findBinary BinaryFinder
}

// NewRegistry creates a Registry populated with all 9 canonical provider specs.
func NewRegistry(opts ...RegistryOption) *Registry {
	r := &Registry{
		specs:      AllProviderSpecs(),
		byID:       make(map[string]ProviderSpec, len(defaultProviderSpecs)),
		aliases:    make(map[string]string),
		envLookup:  os.LookupEnv,
		findBinary: exec.LookPath,
	}
	for _, spec := range r.specs {
		r.byID[spec.ID] = spec
		for _, alias := range spec.Aliases {
			r.aliases[strings.ToLower(strings.TrimSpace(alias))] = spec.ID
		}
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// Count returns the number of registered canonical providers.
func (r *Registry) Count() int {
	return len(r.specs)
}

// List returns deep copies of all registered providers in canonical order.
func (r *Registry) List() []ProviderSpec {
	out := make([]ProviderSpec, len(r.specs))
	for i, spec := range r.specs {
		out[i] = spec.Clone()
	}
	return out
}

// Get looks up a provider spec by canonical ID or alias (case-insensitive).
func (r *Registry) Get(id string) (ProviderSpec, bool) {
	norm := strings.ToLower(strings.TrimSpace(id))
	if norm == "" {
		return ProviderSpec{}, false
	}
	if canonical, ok := r.aliases[norm]; ok {
		norm = canonical
	}
	spec, ok := r.byID[norm]
	if !ok {
		return ProviderSpec{}, false
	}
	return spec.Clone(), true
}

// DetectCLI checks whether the provider's CLI binary is available.
func (r *Registry) DetectCLI(id string) (CLIDetection, error) {
	spec, ok := r.Get(id)
	if !ok {
		return CLIDetection{}, fmt.Errorf("%w: %q", ErrUnknownProvider, id)
	}
	path, err := r.findBinary(spec.Binary)
	if err != nil {
		return CLIDetection{
			ProviderID: spec.ID,
			Binary:     spec.Binary,
			Found:      false,
		}, nil
	}
	return CLIDetection{
		ProviderID: spec.ID,
		Binary:     spec.Binary,
		Path:       path,
		Found:      true,
	}, nil
}

// DetectAllCLI runs CLI detection across all 9 providers.
func (r *Registry) DetectAllCLI() []CLIDetection {
	out := make([]CLIDetection, 0, len(r.specs))
	for _, spec := range r.specs {
		path, err := r.findBinary(spec.Binary)
		det := CLIDetection{
			ProviderID: spec.ID,
			Binary:     spec.Binary,
			Path:       path,
			Found:      err == nil && path != "",
		}
		out = append(out, det)
	}
	return out
}

// CheckBYOKAvailability reports whether a saved key or env var is available for a BYOK provider.
// Saved keys take priority over environment fallback; secret-store errors fail closed instead
// of silently falling back to env.
func (r *Registry) CheckBYOKAvailability(id string) (BYOKStatus, error) {
	spec, ok := r.Get(id)
	if !ok {
		return BYOKStatus{}, fmt.Errorf("%w: %q", ErrUnknownProvider, id)
	}
	if spec.BYOK == nil {
		return BYOKStatus{}, fmt.Errorf("%w: %q", ErrProviderNotBYOK, spec.ID)
	}
	st := BYOKStatus{
		ProviderID: spec.ID,
		Source:     "none",
		EnvVar:     spec.BYOK.EnvVar,
		SecretFile: spec.BYOK.SecretFile,
	}
	if r.secrets != nil && spec.BYOK.SecretFile != "" {
		has, err := r.secrets.Has(spec.BYOK.SecretFile)
		if err != nil {
			return st, fmt.Errorf("check saved key for %s: %w", spec.ID, err)
		}
		if has {
			st.Available = true
			st.Source = "saved"
			return st, nil
		}
	}
	if spec.BYOK.SupportsEnvFallback && spec.BYOK.EnvVar != "" {
		if val, ok := r.envLookup(spec.BYOK.EnvVar); ok {
			trimmed := strings.TrimSpace(val)
			if trimmed != "" && !strings.ContainsAny(trimmed, "\r\n") {
				st.Available = true
				st.Source = "env"
				return st, nil
			}
		}
	}
	return st, nil
}

// PlanHookInstall computes the declarative hook config & script paths for a provider.
func (r *Registry) PlanHookInstall(id, homeDir, scriptDir, endpointURL string) (HookConfigPlan, error) {
	spec, ok := r.Get(id)
	if !ok {
		return HookConfigPlan{}, fmt.Errorf("%w: %q", ErrUnknownProvider, id)
	}
	if spec.HookProtocol == HookProtocolNone {
		return HookConfigPlan{}, fmt.Errorf("%w: %q", ErrProviderNoHooks, spec.ID)
	}
	return HookConfigPlan{
		ProviderID:           spec.ID,
		Protocol:             spec.HookProtocol,
		ConfigPath:           filepath.Join(homeDir, spec.Hook.ConfigRelPath),
		ScriptPath:           filepath.Join(scriptDir, spec.Hook.ManagedScriptName),
		Events:               append([]string(nil), spec.Hook.Events...),
		RequiresEnvAllowlist: spec.Hook.RequiresEnvAllowlist,
		EnvAllowlist:         append([]string(nil), spec.Hook.EnvAllowlist...),
		EndpointURL:          endpointURL,
	}, nil
}

// ResolveLaunchSpec merges provider defaults, hook coordinates, and caller overrides into a LaunchSpec.
func (r *Registry) ResolveLaunchSpec(req LaunchRequest) (LaunchSpec, error) {
	spec, ok := r.Get(req.ProviderID)
	if !ok {
		return LaunchSpec{}, fmt.Errorf("%w: %q", ErrUnknownProvider, req.ProviderID)
	}
	if req.Cols == 0 || req.Rows == 0 {
		return LaunchSpec{}, fmt.Errorf("%w: cols and rows must be > 0", ErrInvalidLaunchInput)
	}
	args := make([]string, 0, len(spec.DefaultArgs)+len(req.ExtraArgs))
	args = append(args, spec.DefaultArgs...)
	args = append(args, req.ExtraArgs...)

	env := make(map[string]string, len(spec.LaunchEnv)+len(req.ExtraEnv)+6)
	for k, v := range spec.LaunchEnv {
		env[k] = v
	}
	for k, v := range req.ExtraEnv {
		env[k] = v
	}
	env["ORCA_AGENT_TYPE"] = spec.ID
	if req.SessionID != "" {
		env["ORCA_PTY_ID"] = req.SessionID
	}
	if req.PaneKey != "" {
		env["ORCA_PANE_KEY"] = req.PaneKey
	}
	if req.WorktreeID != "" {
		env["ORCA_WORKTREE_ID"] = req.WorktreeID
	}
	if req.HookURL != "" {
		env["ORCA_HOOK_URL"] = req.HookURL
	}
	if req.HookToken != "" {
		env["ORCA_HOOK_TOKEN"] = req.HookToken
	}

	return LaunchSpec{
		ProviderID: spec.ID,
		Binary:     spec.Binary,
		Args:       args,
		Cols:       req.Cols,
		Rows:       req.Rows,
		Env:        env,
	}, nil
}

// LaunchPTY resolves the LaunchSpec for req and spawns a fenced PTY session via mux (T-06).
func (r *Registry) LaunchPTY(ctx context.Context, mux contracts.PtyMultiplexer, req LaunchRequest) (uint64, LaunchSpec, error) {
	if mux == nil {
		return 0, LaunchSpec{}, fmt.Errorf("%w: nil PtyMultiplexer", ErrInvalidLaunchInput)
	}
	if strings.TrimSpace(req.SessionID) == "" {
		return 0, LaunchSpec{}, fmt.Errorf("%w: empty SessionID", ErrInvalidLaunchInput)
	}
	spec, err := r.ResolveLaunchSpec(req)
	if err != nil {
		return 0, LaunchSpec{}, err
	}
	inc, err := mux.Spawn(ctx, req.SessionID, req.Cols, req.Rows)
	if err != nil {
		return 0, LaunchSpec{}, err
	}
	return inc, spec, nil
}
