package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// AccountsMetadataPersistenceKey is the KV key used by
// AccountsService.WithPersistence to persist non-secret account metadata,
// selection, and credentialConfigured flags across restarts. Secret values are
// NEVER persisted through these hooks and remain strictly inside Keyring.
const AccountsMetadataPersistenceKey = "auth.accounts_metadata.v1"

type persistedAccountEntry struct {
	ID                   string    `json:"id"`
	DisplayName          string    `json:"displayName,omitempty"`
	Email                string    `json:"email,omitempty"`
	Subject              string    `json:"subject,omitempty"`
	AuthMethod           string    `json:"authMethod,omitempty"`
	CredentialConfigured bool      `json:"credentialConfigured,omitempty"`
	CreatedAt            time.Time `json:"createdAt"`
	UpdatedAt            time.Time `json:"updatedAt"`
}

type persistedProviderState struct {
	SelectedID           string                  `json:"selectedId,omitempty"`
	CredentialConfigured bool                    `json:"credentialConfigured,omitempty"`
	CredentialAccountIDs []string                `json:"credentialAccountIds,omitempty"`
	Accounts             []persistedAccountEntry `json:"accounts,omitempty"`
}

type persistedAccountsState struct {
	Version   int                                        `json:"version"`
	Providers map[AccountProvider]persistedProviderState `json:"providers"`
}

// AccountProvider parameterizes all 10 consolidated upstream *Accounts /
// *Credentials window.api keys defined in docs/SLIM_ARCHITECTURE.md and
// internal/contracts/window_api_classification.go.
type AccountProvider string

const (
	ProviderCodexAccounts       AccountProvider = "codexAccounts"
	ProviderClaudeAccounts      AccountProvider = "claudeAccounts"
	ProviderAntigravityAccounts AccountProvider = "antigravityAccounts"
	ProviderOpenCodeGo          AccountProvider = "opencodeGoCredentials"
	ProviderMinimax             AccountProvider = "minimaxCredentials"
	ProviderZcodePlan           AccountProvider = "zcodePlanCredentials"
	ProviderDeepSeek            AccountProvider = "deepseekCredentials"
	ProviderGrokAccounts        AccountProvider = "grokAccounts"
	ProviderCursorAccounts      AccountProvider = "cursorAccounts"
	ProviderCopilotAccounts     AccountProvider = "copilotAccounts"
)

var allAccountProviders = []AccountProvider{
	ProviderCodexAccounts,
	ProviderClaudeAccounts,
	ProviderAntigravityAccounts,
	ProviderOpenCodeGo,
	ProviderMinimax,
	ProviderZcodePlan,
	ProviderDeepSeek,
	ProviderGrokAccounts,
	ProviderCursorAccounts,
	ProviderCopilotAccounts,
}

var validAccountProviders = func() map[AccountProvider]struct{} {
	m := make(map[AccountProvider]struct{}, len(allAccountProviders))
	for _, p := range allAccountProviders {
		m[p] = struct{}{}
	}
	return m
}()

// AllAccountProviders returns a fresh slice containing all 10 consolidated providers.
func AllAccountProviders() []AccountProvider {
	out := make([]AccountProvider, len(allAccountProviders))
	copy(out, allAccountProviders)
	return out
}

// IsValidAccountProvider reports whether p is one of the 10 supported providers.
func IsValidAccountProvider(p AccountProvider) bool {
	_, ok := validAccountProviders[p]
	return ok
}

// Sentinel errors returned by AccountsService.
var (
	ErrUnknownProvider     = fmt.Errorf("%w: unknown account provider", contracts.ErrInvalidParams)
	ErrAccountNotFound     = fmt.Errorf("%w: account not found", contracts.ErrInvalidState)
	ErrAccountAlreadyExist = fmt.Errorf("%w: account already exists", contracts.ErrInvalidState)
)

// AddAccountInput carries non-secret metadata for registering an account.
type AddAccountInput struct {
	ID          string
	DisplayName string
	Email       string
	Subject     string
	AuthMethod  string
}

// AccountRecord is the secret-free view returned by AccountsService.List and Add.
type AccountRecord struct {
	ID                 string          `json:"id"`
	Provider           AccountProvider `json:"provider"`
	DisplayName        string          `json:"displayName,omitempty"`
	Email              string          `json:"email"`
	Subject            string          `json:"subject,omitempty"`
	AuthMethod         string          `json:"authMethod,omitempty"`
	Selected           bool            `json:"selected"`
	HasCredential      bool            `json:"hasCredential"`
	LoginGeneration    uint64          `json:"loginGeneration"`
	AccessTokenVersion uint64          `json:"accessTokenVersion"`
	HasRefreshToken    bool            `json:"hasRefreshToken"`
	CreatedAt          time.Time       `json:"createdAt"`
	UpdatedAt          time.Time       `json:"updatedAt"`
}

// ProviderStatus summarizes account and credential configuration without exposing secrets.
type ProviderStatus struct {
	Provider             AccountProvider `json:"provider"`
	AccountCount         int             `json:"accountCount"`
	SelectedAccountID    string          `json:"selectedAccountId"`
	CredentialConfigured bool            `json:"credentialConfigured"`
	APIKeyConfigured     bool            `json:"apiKeyConfigured"`
}

// AccountSummary exports secret-free status across all 10 consolidated providers.
type AccountSummary struct {
	Providers map[AccountProvider]ProviderStatus `json:"providers"`
}

// RuntimeAccountSelection mirrors upstream { host: string | null, wsl: Record<string, string | null> }.
type RuntimeAccountSelection struct {
	Host *string            `json:"host"`
	WSL  map[string]*string `json:"wsl"`
}

// AccountSnapshotEntry is the secret-free upstream account summary shape used in accounts.list / accounts.subscribe.
type AccountSnapshotEntry struct {
	ID                  string   `json:"id"`
	Email               string   `json:"email"`
	DisplayName         string   `json:"displayName,omitempty"`
	Label               string    `json:"label,omitempty"`
	Integrations        *[]string `json:"integrations,omitempty"`
	ManagedAuthRuntime  string   `json:"managedAuthRuntime,omitempty"`
	ManagedHomeRuntime  string   `json:"managedHomeRuntime,omitempty"`
	AuthMethod          string   `json:"authMethod,omitempty"`
	CreatedAt           int64    `json:"createdAt"`
	UpdatedAt           int64    `json:"updatedAt"`
	LastAuthenticatedAt int64    `json:"lastAuthenticatedAt"`
}

// ProviderAccountsSnapshot mirrors upstream ClaudeRateLimitAccountsState / CodexRateLimitAccountsState.
type ProviderAccountsSnapshot struct {
	Accounts                  []AccountSnapshotEntry  `json:"accounts"`
	ActiveAccountID           *string                 `json:"activeAccountId"`
	ActiveAccountIdsByRuntime RuntimeAccountSelection `json:"activeAccountIdsByRuntime"`
}

// RateLimitTargetSnapshot mirrors upstream { runtime: 'host' | 'wsl', wslDistro: string | null }.
type RateLimitTargetSnapshot struct {
	Runtime   string  `json:"runtime"`
	WSLDistro *string `json:"wslDistro"`
}

// RateLimitStateSnapshot mirrors upstream createEmptyRateLimitState() with live credential-configured flags.
type RateLimitStateSnapshot struct {
	Claude                     any                     `json:"claude"`
	Codex                      any                     `json:"codex"`
	Gemini                     any                     `json:"gemini"`
	OpenCodeGo                 any                     `json:"opencodeGo"`
	Kimi                       any                     `json:"kimi"`
	Minimax                    any                     `json:"minimax"`
	Grok                       any                     `json:"grok"`
	Antigravity                any                     `json:"antigravity"`
	Cursor                     any                     `json:"cursor"`
	Copilot                    any                     `json:"copilot"`
	Zcode                      any                     `json:"zcode"`
	Muse                       any                     `json:"muse"`
	DeepSeek                   any                     `json:"deepseek"`
	MistralVibe                any                     `json:"mistralVibe"`
	MinimaxCookieConfigured    bool                    `json:"minimaxCookieConfigured"`
	MinimaxAPIKeyConfigured    bool                    `json:"minimaxApiKeyConfigured"`
	OpenCodeGoAPIKeyConfigured bool                    `json:"opencodeGoApiKeyConfigured"`
	GrokAuthConfigured         bool                    `json:"grokAuthConfigured"`
	CursorAuthConfigured       bool                    `json:"cursorAuthConfigured"`
	CopilotAuthConfigured      bool                    `json:"copilotAuthConfigured"`
	ZcodePlanAPIKeyConfigured  bool                    `json:"zcodePlanApiKeyConfigured"`
	DeepSeekAPIKeyConfigured   bool                    `json:"deepseekApiKeyConfigured"`
	ClaudeTarget               RateLimitTargetSnapshot `json:"claudeTarget"`
	CodexTarget                RateLimitTargetSnapshot `json:"codexTarget"`
	AntigravityTarget          RateLimitTargetSnapshot `json:"antigravityTarget"`
	InactiveClaudeAccounts     []any                   `json:"inactiveClaudeAccounts"`
	InactiveCodexAccounts      []any                   `json:"inactiveCodexAccounts"`
	AntigravityAccounts        []any                   `json:"antigravityAccounts"`
}

// AccountsListSnapshot mirrors upstream AccountsSnapshot / ProviderAccountsSnapshot returned by accounts.list and accounts.subscribe.
type AccountsListSnapshot struct {
	Claude      ProviderAccountsSnapshot `json:"claude"`
	Codex       ProviderAccountsSnapshot `json:"codex"`
	OpenCode    ProviderAccountsSnapshot `json:"opencode"`
	Devin       ProviderAccountsSnapshot `json:"devin"`
	Antigravity ProviderAccountsSnapshot `json:"antigravity"`
	Grok        ProviderAccountsSnapshot `json:"grok"`
	Cursor      ProviderAccountsSnapshot `json:"cursor"`
	Copilot     ProviderAccountsSnapshot `json:"copilot"`
	Minimax     ProviderAccountsSnapshot `json:"minimax"`
	Zcode       ProviderAccountsSnapshot `json:"zcode"`
	DeepSeek    ProviderAccountsSnapshot `json:"deepseek"`
	RateLimits  RateLimitStateSnapshot   `json:"rateLimits"`
}

type accountKey struct {
	provider  AccountProvider
	accountID string
}

type storedAccount struct {
	id          string
	provider    AccountProvider
	displayName string
	email       string
	subject     string
	authMethod  string
	createdAt   time.Time
	updatedAt   time.Time
}

type providerBucket struct {
	accounts       map[string]*storedAccount
	selectedID     string
	credentialKeys map[string]struct{}
}

// AccountsService consolidates all 10 upstream *Accounts / *Credentials keys
// into a single parameterized service over an injected Keyring and per-account
// SingleFlightRefresher instances.
//
// Lock order (strictly internal to the auth leaf tier):
//
//	opMu (serializes keyring I/O + mutations) -> persistMu (serializes metadata snapshots) -> mu (fast metadata snapshot)
//
// List, Status, and ExportSummary acquire only mu and never block on keyring or persistence I/O.
type AccountsService struct {
	opMu       sync.Mutex
	persistMu  sync.Mutex
	mu         sync.Mutex
	keyring    Keyring
	now        func() time.Time
	buckets    map[AccountProvider]*providerBucket
	refreshers map[accountKey]*SingleFlightRefresher
	persistSet func(key, val string) error
}

// NewAccountsService constructs an AccountsService backed by kr.
// If kr is nil, OSKeyring is used (never silently downgrading to plaintext).
func NewAccountsService(kr Keyring) *AccountsService {
	if kr == nil {
		kr = NewOSKeyring()
	}
	buckets := make(map[AccountProvider]*providerBucket, len(allAccountProviders))
	for _, p := range allAccountProviders {
		buckets[p] = &providerBucket{
			accounts:       make(map[string]*storedAccount),
			credentialKeys: make(map[string]struct{}),
		}
	}
	return &AccountsService{
		keyring:    kr,
		now:        time.Now,
		buckets:    buckets,
		refreshers: make(map[accountKey]*SingleFlightRefresher),
	}
}

func keyringService(p AccountProvider) string {
	return KeyringServicePrefix + ":" + string(p)
}

func validateProviderAndID(p AccountProvider, accountID string) error {
	if !IsValidAccountProvider(p) {
		return ErrUnknownProvider
	}
	if accountID == "" {
		return fmt.Errorf("%w: empty accountID", contracts.ErrInvalidParams)
	}
	return nil
}

func (s *AccountsService) refresherLocked(p AccountProvider, accountID string) *SingleFlightRefresher {
	key := accountKey{provider: p, accountID: accountID}
	r, ok := s.refreshers[key]
	if !ok {
		r = NewSingleFlightRefresher(true)
		s.refreshers[key] = r
	}
	return r
}

func (s *AccountsService) recordLocked(b *providerBucket, a *storedAccount) AccountRecord {
	_, hasCred := b.credentialKeys[a.id]
	r := s.refreshers[accountKey{provider: a.provider, accountID: a.id}]
	var gen, ver uint64
	var hasRT bool
	if r != nil {
		gen = r.LoginGeneration()
		ver = r.AccessTokenVersion()
		hasRT = r.HasRefreshToken()
	}
	return AccountRecord{
		ID:                 a.id,
		Provider:           a.provider,
		DisplayName:        a.displayName,
		Email:              a.email,
		Subject:            a.subject,
		AuthMethod:         a.authMethod,
		Selected:           b.selectedID == a.id,
		HasCredential:      hasCred,
		LoginGeneration:    gen,
		AccessTokenVersion: ver,
		HasRefreshToken:    hasRT,
		CreatedAt:          a.createdAt,
		UpdatedAt:          a.updatedAt,
	}
}

// List returns secret-free records for all accounts registered under p, sorted by ID.
func (s *AccountsService) List(p AccountProvider) ([]AccountRecord, error) {
	if !IsValidAccountProvider(p) {
		return nil, ErrUnknownProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[p]
	ids := make([]string, 0, len(b.accounts))
	for id := range b.accounts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]AccountRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.recordLocked(b, b.accounts[id]))
	}
	return out, nil
}

// WithPersistence wires optional KV persistence hooks for non-secret account
// metadata, selected account IDs, and credentialConfigured flags, loading any
// previously saved metadata immediately. Secret values are NEVER read or written
// through these hooks and remain strictly in the configured Keyring. Corrupt
// payloads or read errors fail closed without modifying in-memory state.
func (s *AccountsService) WithPersistence(get func(key string) (string, bool, error), set func(key, val string) error) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	var loaded *persistedAccountsState
	if get != nil {
		raw, found, err := get(AccountsMetadataPersistenceKey)
		if err != nil {
			return fmt.Errorf("load accounts metadata: %w", err)
		}
		if found && raw != "" {
			var env persistedAccountsState
			if err := json.Unmarshal([]byte(raw), &env); err != nil {
				return fmt.Errorf("%w: invalid persisted accounts metadata json: %v", contracts.ErrInvalidState, err)
			}
			if env.Version != 1 {
				return fmt.Errorf("%w: unsupported persisted accounts metadata version %d", contracts.ErrInvalidState, env.Version)
			}
			for p, pState := range env.Providers {
				if !IsValidAccountProvider(p) {
					return fmt.Errorf("%w: unknown persisted provider %q", contracts.ErrInvalidState, p)
				}
				seenIDs := make(map[string]struct{}, len(pState.Accounts))
				for _, acct := range pState.Accounts {
					if acct.ID == "" {
						return fmt.Errorf("%w: empty account id in persisted metadata for %s", contracts.ErrInvalidState, p)
					}
					if _, dup := seenIDs[acct.ID]; dup {
						return fmt.Errorf("%w: duplicate account id %q in persisted metadata for %s", contracts.ErrInvalidState, acct.ID, p)
					}
					seenIDs[acct.ID] = struct{}{}
				}
				for _, cid := range pState.CredentialAccountIDs {
					if cid == "" {
						return fmt.Errorf("%w: empty credential account id in persisted metadata for %s", contracts.ErrInvalidState, p)
					}
				}
				if pState.SelectedID != "" {
					if _, ok := seenIDs[pState.SelectedID]; !ok {
						return fmt.Errorf("%w: selected account %q missing from persisted metadata for %s", contracts.ErrInvalidState, pState.SelectedID, p)
					}
				}
			}
			loaded = &env
		}
	}

	s.mu.Lock()
	if loaded != nil {
		for _, p := range allAccountProviders {
			pState, ok := loaded.Providers[p]
			if !ok {
				continue
			}
			b := s.buckets[p]
			clear(b.accounts)
			clear(b.credentialKeys)
			b.selectedID = pState.SelectedID
			for _, acct := range pState.Accounts {
				b.accounts[acct.ID] = &storedAccount{
					id:          acct.ID,
					provider:    p,
					displayName: acct.DisplayName,
					email:       acct.Email,
					subject:     acct.Subject,
					authMethod:  acct.AuthMethod,
					createdAt:   acct.CreatedAt,
					updatedAt:   acct.UpdatedAt,
				}
				if acct.CredentialConfigured {
					b.credentialKeys[acct.ID] = struct{}{}
				}
				key := accountKey{provider: p, accountID: acct.ID}
				if _, exists := s.refreshers[key]; !exists {
					s.refreshers[key] = NewSingleFlightRefresher(true)
				}
			}
			for _, cid := range pState.CredentialAccountIDs {
				b.credentialKeys[cid] = struct{}{}
			}
		}
	}
	s.persistSet = set
	s.mu.Unlock()
	return nil
}

// persistLocked writes a secret-free metadata snapshot while holding persistMu
// (and NOT holding mu).
func (s *AccountsService) persistLocked() error {
	s.mu.Lock()
	set := s.persistSet
	if set == nil {
		s.mu.Unlock()
		return nil
	}
	providers := make(map[AccountProvider]persistedProviderState, len(allAccountProviders))
	for _, p := range allAccountProviders {
		b := s.buckets[p]
		if len(b.accounts) == 0 && len(b.credentialKeys) == 0 && b.selectedID == "" {
			continue
		}
		ids := make([]string, 0, len(b.accounts))
		for id := range b.accounts {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		accts := make([]persistedAccountEntry, 0, len(ids))
		for _, id := range ids {
			a := b.accounts[id]
			_, hasCred := b.credentialKeys[id]
			accts = append(accts, persistedAccountEntry{
				ID:                   a.id,
				DisplayName:          a.displayName,
				Email:                a.email,
				Subject:              a.subject,
				AuthMethod:           a.authMethod,
				CredentialConfigured: hasCred,
				CreatedAt:            a.createdAt,
				UpdatedAt:            a.updatedAt,
			})
		}
		credIDs := make([]string, 0, len(b.credentialKeys))
		for id := range b.credentialKeys {
			credIDs = append(credIDs, id)
		}
		slices.Sort(credIDs)
		providers[p] = persistedProviderState{
			SelectedID:           b.selectedID,
			CredentialConfigured: len(credIDs) > 0,
			CredentialAccountIDs: credIDs,
			Accounts:             accts,
		}
	}
	s.mu.Unlock()

	encoded, err := json.Marshal(persistedAccountsState{
		Version:   1,
		Providers: providers,
	})
	if err != nil {
		return fmt.Errorf("marshal accounts metadata: %w", err)
	}
	if err := set(AccountsMetadataPersistenceKey, string(encoded)); err != nil {
		return fmt.Errorf("persist accounts metadata: %w", err)
	}
	return nil
}

// Add registers a new account under p, auto-selecting it when it is the first
// account for that provider. If the accountID was previously removed, its
// retained refresher advances loginGeneration to fence any stale refresh.
func (s *AccountsService) Add(p AccountProvider, in AddAccountInput) (AccountRecord, error) {
	if err := validateProviderAndID(p, in.ID); err != nil {
		return AccountRecord{}, err
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	s.mu.Lock()
	b := s.buckets[p]
	if _, exists := b.accounts[in.ID]; exists {
		s.mu.Unlock()
		return AccountRecord{}, ErrAccountAlreadyExist
	}
	now := s.now()
	acct := &storedAccount{
		id:          in.ID,
		provider:    p,
		displayName: in.DisplayName,
		email:       in.Email,
		subject:     in.Subject,
		authMethod:  in.AuthMethod,
		createdAt:   now,
		updatedAt:   now,
	}
	b.accounts[in.ID] = acct
	if b.selectedID == "" {
		b.selectedID = in.ID
	}
	key := accountKey{provider: p, accountID: in.ID}
	if r, exists := s.refreshers[key]; exists {
		r.ReplaceAccount()
	} else {
		s.refreshers[key] = NewSingleFlightRefresher(true)
	}
	rec := s.recordLocked(b, acct)
	s.mu.Unlock()

	if err := s.persistLocked(); err != nil {
		return rec, err
	}
	return rec, nil
}

// Remove advances loginGeneration (superseding any in-flight refresh), deletes
// the stored secret from the keyring, and removes the account record.
func (s *AccountsService) Remove(p AccountProvider, accountID string) error {
	if err := validateProviderAndID(p, accountID); err != nil {
		return err
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()

	s.mu.Lock()
	b := s.buckets[p]
	if _, exists := b.accounts[accountID]; !exists {
		s.mu.Unlock()
		return ErrAccountNotFound
	}
	s.refresherLocked(p, accountID).Logout()
	s.mu.Unlock()

	if err := s.keyring.Delete(keyringService(p), accountID); err != nil && !errors.Is(err, ErrSecretNotFound) {
		return err
	}

	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	delete(b.accounts, accountID)
	delete(b.credentialKeys, accountID)
	if b.selectedID == accountID {
		b.selectedID = ""
	}
	s.mu.Unlock()
	return s.persistLocked()
}

// Select marks accountID as the active account for p.
func (s *AccountsService) Select(p AccountProvider, accountID string) error {
	if err := validateProviderAndID(p, accountID); err != nil {
		return err
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	s.mu.Lock()
	b := s.buckets[p]
	if _, exists := b.accounts[accountID]; !exists {
		s.mu.Unlock()
		return ErrAccountNotFound
	}
	b.selectedID = accountID
	s.mu.Unlock()
	return s.persistLocked()
}

// SetCredential stores secret for (p, accountID) in the keyring.
func (s *AccountsService) SetCredential(p AccountProvider, accountID, secret string) error {
	if err := validateProviderAndID(p, accountID); err != nil {
		return err
	}
	if secret == "" {
		return fmt.Errorf("%w: credential secret must be non-empty", contracts.ErrInvalidParams)
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if err := s.keyring.Set(keyringService(p), accountID, secret); err != nil {
		return err
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	b := s.buckets[p]
	b.credentialKeys[accountID] = struct{}{}
	if acct, ok := b.accounts[accountID]; ok {
		acct.updatedAt = s.now()
	}
	s.mu.Unlock()
	return s.persistLocked()
}

// GetCredential retrieves secret for (p, accountID) from the keyring.
func (s *AccountsService) GetCredential(p AccountProvider, accountID string) (string, error) {
	if err := validateProviderAndID(p, accountID); err != nil {
		return "", err
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.keyring.Get(keyringService(p), accountID)
}

// DeleteCredential removes secret for (p, accountID) from the keyring.
// Treating ErrSecretNotFound as success makes deletion idempotent.
func (s *AccountsService) DeleteCredential(p AccountProvider, accountID string) error {
	if err := validateProviderAndID(p, accountID); err != nil {
		return err
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if err := s.keyring.Delete(keyringService(p), accountID); err != nil && !errors.Is(err, ErrSecretNotFound) {
		return err
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	b := s.buckets[p]
	delete(b.credentialKeys, accountID)
	if acct, ok := b.accounts[accountID]; ok {
		acct.updatedAt = s.now()
	}
	s.mu.Unlock()
	return s.persistLocked()
}

// HasCredential reports whether a secret is stored in the keyring for (p, accountID).
// Real keyring errors fail closed and are returned to the caller.
func (s *AccountsService) HasCredential(p AccountProvider, accountID string) (bool, error) {
	if err := validateProviderAndID(p, accountID); err != nil {
		return false, err
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	_, err := s.keyring.Get(keyringService(p), accountID)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrSecretNotFound) {
		return false, nil
	}
	return false, err
}

// StartRefresh acquires the single-flight refresh slot for (p, accountID).
func (s *AccountsService) StartRefresh(p AccountProvider, accountID string) (uint64, error) {
	if err := validateProviderAndID(p, accountID); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refresherLocked(p, accountID).StartRefresh()
}

// RotateToken completes a single-flight refresh for (p, accountID) and persists
// newAccessToken to the keyring only when OutcomeRefreshed is produced.
// Stale generations after Logout/Remove/ClearProvider/ReplaceAccount return
// OutcomeSuperseded without modifying the keyring.
func (s *AccountsService) RotateToken(p AccountProvider, accountID string, startGen uint64, newAccessToken string, newRefreshToken *string, providerRotates bool) (RefreshOutcome, error) {
	if err := validateProviderAndID(p, accountID); err != nil {
		return OutcomeNone, err
	}
	if newAccessToken == "" {
		return OutcomeNone, fmt.Errorf("%w: newAccessToken must be non-empty", contracts.ErrInvalidParams)
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()

	s.mu.Lock()
	r := s.refresherLocked(p, accountID)
	var rotMarker *uint64
	if newRefreshToken != nil && *newRefreshToken != "" {
		v := uint64(1)
		rotMarker = &v
	}
	outcome, err := r.CompleteRefreshForGen(startGen, rotMarker, providerRotates)
	s.mu.Unlock()
	if err != nil {
		return OutcomeNone, err
	}
	if outcome != OutcomeRefreshed {
		return outcome, nil
	}
	if err := s.keyring.Set(keyringService(p), accountID, newAccessToken); err != nil {
		return OutcomeOffline, err
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	b := s.buckets[p]
	b.credentialKeys[accountID] = struct{}{}
	if acct, ok := b.accounts[accountID]; ok {
		acct.updatedAt = s.now()
	}
	s.mu.Unlock()
	if err := s.persistLocked(); err != nil {
		return OutcomeRefreshed, err
	}
	return OutcomeRefreshed, nil
}

func (s *AccountsService) statusLocked(p AccountProvider) ProviderStatus {
	b := s.buckets[p]
	configured := len(b.credentialKeys) > 0
	return ProviderStatus{
		Provider:             p,
		AccountCount:         len(b.accounts),
		SelectedAccountID:    b.selectedID,
		CredentialConfigured: configured,
		APIKeyConfigured:     configured,
	}
}

// Status returns secret-free status metadata for p.
func (s *AccountsService) Status(p AccountProvider) (ProviderStatus, error) {
	if !IsValidAccountProvider(p) {
		return ProviderStatus{}, ErrUnknownProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.statusLocked(p), nil
}

// ClearProvider supersedes all in-flight refreshes for p, deletes all stored
// secrets for p from the keyring, and clears account metadata for p.
func (s *AccountsService) ClearProvider(p AccountProvider) error {
	if !IsValidAccountProvider(p) {
		return ErrUnknownProvider
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()

	s.mu.Lock()
	b := s.buckets[p]
	idSet := make(map[string]struct{}, len(b.accounts)+len(b.credentialKeys))
	for id := range b.accounts {
		idSet[id] = struct{}{}
	}
	for id := range b.credentialKeys {
		idSet[id] = struct{}{}
	}
	ids := make([]string, 0, len(idSet))
	for id := range idSet {
		ids = append(ids, id)
		s.refresherLocked(p, id).Logout()
	}
	s.mu.Unlock()

	var errs []error
	for _, id := range ids {
		if err := s.keyring.Delete(keyringService(p), id); err != nil && !errors.Is(err, ErrSecretNotFound) {
			errs = append(errs, err)
		}
	}

	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	clear(b.accounts)
	clear(b.credentialKeys)
	b.selectedID = ""
	s.mu.Unlock()
	if err := s.persistLocked(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// ExportSummary returns secret-free status across all 10 consolidated providers.
func (s *AccountsService) ExportSummary() AccountSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[AccountProvider]ProviderStatus, len(allAccountProviders))
	for _, p := range allAccountProviders {
		out[p] = s.statusLocked(p)
	}
	return AccountSummary{Providers: out}
}

func emptyProviderAccountsSnapshot() ProviderAccountsSnapshot {
	return ProviderAccountsSnapshot{
		Accounts:        make([]AccountSnapshotEntry, 0),
		ActiveAccountID: nil,
		ActiveAccountIdsByRuntime: RuntimeAccountSelection{
			Host: nil,
			WSL:  make(map[string]*string),
		},
	}
}

func (s *AccountsService) providerSnapshotLocked(p AccountProvider) ProviderAccountsSnapshot {
	b, ok := s.buckets[p]
	if !ok || b == nil {
		return emptyProviderAccountsSnapshot()
	}
	ids := make([]string, 0, len(b.accounts))
	for id := range b.accounts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	entries := make([]AccountSnapshotEntry, 0, len(ids))
	for _, id := range ids {
		a := b.accounts[id]
		var createdAt, updatedAt int64
		if !a.createdAt.IsZero() {
			createdAt = a.createdAt.UnixMilli()
		}
		if !a.updatedAt.IsZero() {
			updatedAt = a.updatedAt.UnixMilli()
		}
		entry := AccountSnapshotEntry{
			ID:                  a.id,
			Email:               a.email,
			DisplayName:         a.displayName,
			CreatedAt:           createdAt,
			UpdatedAt:           updatedAt,
			LastAuthenticatedAt: updatedAt,
		}
		switch p {
		case ProviderClaudeAccounts:
			entry.ManagedAuthRuntime = "host"
			if a.authMethod == "subscription-oauth" || a.authMethod == "unknown" {
				entry.AuthMethod = a.authMethod
			} else {
				entry.AuthMethod = "unknown"
			}
		case ProviderCodexAccounts:
			entry.ManagedHomeRuntime = "host"
		case ProviderOpenCodeGo:
			label := a.displayName
			if label == "" {
				label = a.email
			}
			if label == "" {
				label = a.id
			}
			entry.Label = label
			ints := make([]string, 0)
			entry.Integrations = &ints
		}
		entries = append(entries, entry)
	}
	var activePtr *string
	if b.selectedID != "" {
		sel := b.selectedID
		activePtr = &sel
	}
	return ProviderAccountsSnapshot{
		Accounts:        entries,
		ActiveAccountID: activePtr,
		ActiveAccountIdsByRuntime: RuntimeAccountSelection{
			Host: activePtr,
			WSL:  make(map[string]*string),
		},
	}
}

func (s *AccountsService) credentialConfiguredLocked(p AccountProvider) bool {
	b, ok := s.buckets[p]
	return ok && b != nil && len(b.credentialKeys) > 0
}

// AccountsSnapshot returns a secret-free snapshot matching upstream AccountsSnapshot
// / ProviderAccountsSnapshot for accounts.list and accounts.subscribe.
// It acquires only mu and never blocks on keyring or persistence I/O.
func (s *AccountsService) AccountsSnapshot() AccountsListSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	hostTarget := RateLimitTargetSnapshot{Runtime: "host", WSLDistro: nil}
	return AccountsListSnapshot{
		Claude:      s.providerSnapshotLocked(ProviderClaudeAccounts),
		Codex:       s.providerSnapshotLocked(ProviderCodexAccounts),
		OpenCode:    s.providerSnapshotLocked(ProviderOpenCodeGo),
		Devin:       emptyProviderAccountsSnapshot(),
		Antigravity: s.providerSnapshotLocked(ProviderAntigravityAccounts),
		Grok:        s.providerSnapshotLocked(ProviderGrokAccounts),
		Cursor:      s.providerSnapshotLocked(ProviderCursorAccounts),
		Copilot:     s.providerSnapshotLocked(ProviderCopilotAccounts),
		Minimax:     s.providerSnapshotLocked(ProviderMinimax),
		Zcode:       s.providerSnapshotLocked(ProviderZcodePlan),
		DeepSeek:    s.providerSnapshotLocked(ProviderDeepSeek),
		RateLimits: RateLimitStateSnapshot{
			MinimaxAPIKeyConfigured:    s.credentialConfiguredLocked(ProviderMinimax),
			OpenCodeGoAPIKeyConfigured: s.credentialConfiguredLocked(ProviderOpenCodeGo),
			GrokAuthConfigured:         s.credentialConfiguredLocked(ProviderGrokAccounts),
			CursorAuthConfigured:       s.credentialConfiguredLocked(ProviderCursorAccounts),
			CopilotAuthConfigured:      s.credentialConfiguredLocked(ProviderCopilotAccounts),
			ZcodePlanAPIKeyConfigured:  s.credentialConfiguredLocked(ProviderZcodePlan),
			DeepSeekAPIKeyConfigured:   s.credentialConfiguredLocked(ProviderDeepSeek),
			ClaudeTarget:               hostTarget,
			CodexTarget:                hostTarget,
			AntigravityTarget:          hostTarget,
			InactiveClaudeAccounts:     make([]any, 0),
			InactiveCodexAccounts:      make([]any, 0),
			AntigravityAccounts:        make([]any, 0),
		},
	}
}
