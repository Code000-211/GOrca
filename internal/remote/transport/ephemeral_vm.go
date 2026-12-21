package transport

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// EphemeralVMStatus mirrors upstream EphemeralVmRuntimeRecord.status values.
type EphemeralVMStatus string

const (
	VMStatusProvisioning   EphemeralVMStatus = "provisioning"
	VMStatusRunning        EphemeralVMStatus = "running"
	VMStatusSuspending     EphemeralVMStatus = "suspending"
	VMStatusSuspended      EphemeralVMStatus = "suspended"
	VMStatusResuming       EphemeralVMStatus = "resuming"
	VMStatusSuspendFailed  EphemeralVMStatus = "suspend_failed"
	VMStatusResumeFailed   EphemeralVMStatus = "resume_failed"
	VMStatusCleanupPending EphemeralVMStatus = "cleanup_pending"
	VMStatusCleanupFailed  EphemeralVMStatus = "cleanup_failed"
	VMStatusCleaned        EphemeralVMStatus = "cleaned"
)

// CleanupStatus tracks destroy execution outcome for owned ephemeral VMs.
type CleanupStatus string

const (
	CleanupNone     CleanupStatus = ""
	CleanupOK       CleanupStatus = "ok"
	CleanupFailed   CleanupStatus = "failed"
	CleanupDisabled CleanupStatus = "disabled"
)

// ErrResumeIntegrityViolation indicates a provisioned-root VM changed root or
// SSH ownership across suspend/resume.
var ErrResumeIntegrityViolation = fmt.Errorf("%w: provisioned workspace resume integrity check failed", contracts.ErrInvalidState)

// SSHTargetOwnership carries the 7 SSH ownership fields checked by
// CheckProvisionedRootResumeIntegrity (matching upstream resume-integrity.ts).
type SSHTargetOwnership struct {
	ConfigHost     string
	Username       string
	IdentityFile   string
	IdentityAgent  string
	IdentitiesOnly bool
	ProxyCommand   string
	JumpHost       string
}

// EphemeralVMConnection describes how Orca attaches to a recipe VM.
type EphemeralVMConnection struct {
	Type   string // "ssh" or "orca-server"
	Target SSHTargetOwnership
}

// EphemeralVMRecipeResult captures the outcome of a recipe provision/resume call.
type EphemeralVMRecipeResult struct {
	CheckoutMode string // "provisioned-root" or ""
	ProjectRoot  string
	Connection   EphemeralVMConnection
	Metadata     map[string]string
}

// EphemeralVMRecipe configures an ephemeral VM recipe.
type EphemeralVMRecipe struct {
	ID              string
	CheckoutMode    string
	DestroyDisabled bool
}

// EphemeralVMRecord persists lifecycle state for one ephemeral VM runtime.
type EphemeralVMRecord struct {
	ID                   string
	RecipeID             string
	WorkspaceID          string
	RuntimeEnvironmentID string
	SSHTargetID          string
	Status               EphemeralVMStatus
	ConnectionMode       string
	CleanupStatus        CleanupStatus
	CleanupDisabled      bool
	CleanupLastError     string
	CleanupLastAttemptAt time.Time
	CreatedAt            time.Time
	UpdatedAt            time.Time
	RecipeResult         EphemeralVMRecipeResult
}

// EphemeralVMProvider executes VM provisioning, suspend, resume, and destroy operations.
type EphemeralVMProvider interface {
	Provision(ctx context.Context, recipe EphemeralVMRecipe, instanceID string) (EphemeralVMRecipeResult, error)
	Suspend(ctx context.Context, record EphemeralVMRecord) error
	Resume(ctx context.Context, record EphemeralVMRecord) (EphemeralVMRecipeResult, error)
	Destroy(ctx context.Context, record EphemeralVMRecord) (skipped bool, err error)
}

// EphemeralVMStore persists EphemeralVMRecord entries.
type EphemeralVMStore interface {
	Upsert(record EphemeralVMRecord) error
	Get(id string) (EphemeralVMRecord, bool)
	List() []EphemeralVMRecord
}

// MemoryEphemeralVMStore is a thread-safe in-memory EphemeralVMStore.
type MemoryEphemeralVMStore struct {
	mu      sync.Mutex
	records map[string]EphemeralVMRecord
}

// NewMemoryEphemeralVMStore creates an empty MemoryEphemeralVMStore.
func NewMemoryEphemeralVMStore() *MemoryEphemeralVMStore {
	return &MemoryEphemeralVMStore{records: make(map[string]EphemeralVMRecord)}
}

// Upsert stores a copy of record.
func (s *MemoryEphemeralVMStore) Upsert(record EphemeralVMRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[record.ID] = record
	return nil
}

// Get retrieves a record by ID.
func (s *MemoryEphemeralVMStore) Get(id string) (EphemeralVMRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[id]
	return r, ok
}

// List returns snapshots of all stored records.
func (s *MemoryEphemeralVMStore) List() []EphemeralVMRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]EphemeralVMRecord, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, r)
	}
	return out
}

// CheckProvisionedRootResumeIntegrity matches upstream getProvisionedRootResumeIntegrityError.
// Returns nil when checkout mode is not "provisioned-root" or when root, connection type,
// and all 7 SSH ownership fields remain identical.
func CheckProvisionedRootResumeIntegrity(previous, resumed EphemeralVMRecipeResult) error {
	if previous.CheckoutMode != "provisioned-root" {
		return nil
	}
	if normalizeRuntimePath(previous.ProjectRoot) != normalizeRuntimePath(resumed.ProjectRoot) {
		return fmt.Errorf("%w: the provisioned workspace root changed while the runtime was suspended", ErrResumeIntegrityViolation)
	}
	if previous.Connection.Type != resumed.Connection.Type {
		return fmt.Errorf("%w: the provisioned workspace connection type changed while the runtime was suspended", ErrResumeIntegrityViolation)
	}
	if previous.Connection.Type == "ssh" && previous.Connection.Target != resumed.Connection.Target {
		return fmt.Errorf("%w: the provisioned workspace SSH ownership changed while the runtime was suspended", ErrResumeIntegrityViolation)
	}
	return nil
}

func normalizeRuntimePath(p string) string {
	p = strings.ReplaceAll(strings.TrimSpace(p), "\\", "/")
	if p == "" {
		return ""
	}
	return path.Clean(p)
}

// IsEphemeralVMSuspended matches upstream isEphemeralVmSuspended.
func IsEphemeralVMSuspended(r EphemeralVMRecord) bool {
	return r.Status == VMStatusSuspended || r.Status == VMStatusResumeFailed
}

// IsVMAsleep matches upstream recipe-vm-asleep.ts: a VM is asleep while suspended
// (or resume_failed) and no wake is currently in progress.
func IsVMAsleep(r EphemeralVMRecord, waking bool) bool {
	if !IsEphemeralVMSuspended(r) {
		return false
	}
	return !waking
}

// RecipeVMContactEvidence reports observed SSH/server reachability without dialing.
type RecipeVMContactEvidence struct {
	ReadSSHStatus       func(targetID string) (HostConnStatus, bool)
	IsServerContactLost func(envID string) bool
}

// IsRecipeVMLostContact matches upstream recipe-vm-lost-contact.ts.
func IsRecipeVMLostContact(r EphemeralVMRecord, ev RecipeVMContactEvidence) bool {
	if r.Status != VMStatusRunning && r.Status != VMStatusSuspendFailed {
		return false
	}
	if r.ConnectionMode == "ssh" {
		if r.SSHTargetID == "" || ev.ReadSSHStatus == nil {
			return false
		}
		st, ok := ev.ReadSSHStatus(r.SSHTargetID)
		return ok && st == HostStatusReconnectFailed
	}
	if r.ConnectionMode == "orca-server" {
		return r.RuntimeEnvironmentID != "" && ev.IsServerContactLost != nil && ev.IsServerContactLost(r.RuntimeEnvironmentID)
	}
	return false
}

// EphemeralVMManager coordinates provisioning with failed-start cleanup,
// wake-pairing verification via T-10 (internal/auth), suspend/resume with
// resume-integrity verification, SSH attachment, and owned-runtime cleanup.
type EphemeralVMManager struct {
	mu       sync.Mutex
	provider EphemeralVMProvider
	store    EphemeralVMStore
	authMgr  *auth.Manager
	waking   map[string]bool
	now      func() time.Time
}

// NewEphemeralVMManager constructs an EphemeralVMManager.
func NewEphemeralVMManager(provider EphemeralVMProvider, store EphemeralVMStore, authMgr *auth.Manager) *EphemeralVMManager {
	if store == nil {
		store = NewMemoryEphemeralVMStore()
	}
	return &EphemeralVMManager{
		provider: provider,
		store:    store,
		authMgr:  authMgr,
		waking:   make(map[string]bool),
		now:      time.Now,
	}
}

// Provision runs the recipe provider and invokes attachFn to establish SSH/runtime attachment.
// If attachFn fails, Destroy is guaranteed to run; if Destroy fails or is disabled, a
// cleanup_failed recovery record is persisted so no VM is leaked silently.
func (m *EphemeralVMManager) Provision(
	ctx context.Context,
	recipe EphemeralVMRecipe,
	instanceID, workspaceID string,
	attachFn func(context.Context, EphemeralVMRecipeResult) error,
) (EphemeralVMRecord, bool, error) {
	if m.provider == nil {
		return EphemeralVMRecord{}, false, contracts.ErrUnavailable
	}
	now := m.now()
	res, err := m.provider.Provision(ctx, recipe, instanceID)
	if err != nil {
		return EphemeralVMRecord{}, false, err
	}
	rec := EphemeralVMRecord{
		ID:             instanceID,
		RecipeID:       recipe.ID,
		WorkspaceID:    workspaceID,
		Status:         VMStatusProvisioning,
		ConnectionMode: res.Connection.Type,
		CreatedAt:      now,
		UpdatedAt:      now,
		RecipeResult:   res,
	}
	if attachFn != nil {
		if attachErr := attachFn(ctx, res); attachErr != nil {
			cleaned := m.cleanupFailedStart(ctx, recipe, rec)
			return rec, cleaned, attachErr
		}
	}
	rec.Status = VMStatusRunning
	rec.UpdatedAt = m.now()
	if err := m.store.Upsert(rec); err != nil {
		return rec, false, err
	}
	return rec, true, nil
}

func (m *EphemeralVMManager) cleanupFailedStart(ctx context.Context, recipe EphemeralVMRecipe, rec EphemeralVMRecord) bool {
	if recipe.DestroyDisabled {
		rec.Status = VMStatusCleanupFailed
		rec.CleanupStatus = CleanupDisabled
		rec.CleanupDisabled = true
		rec.CleanupLastAttemptAt = m.now()
		rec.CleanupLastError = "destroy disabled by recipe"
		rec.UpdatedAt = rec.CleanupLastAttemptAt
		_ = m.store.Upsert(rec)
		return false
	}
	skipped, err := m.provider.Destroy(ctx, rec)
	if err == nil && !skipped {
		rec.Status = VMStatusCleaned
		rec.CleanupStatus = CleanupOK
		rec.UpdatedAt = m.now()
		_ = m.store.Upsert(rec)
		return true
	}
	rec.Status = VMStatusCleanupFailed
	if skipped {
		rec.CleanupStatus = CleanupDisabled
		rec.CleanupDisabled = true
		rec.CleanupLastError = "destroy skipped"
	} else {
		rec.CleanupStatus = CleanupFailed
		rec.CleanupLastError = err.Error()
	}
	rec.CleanupLastAttemptAt = m.now()
	rec.UpdatedAt = rec.CleanupLastAttemptAt
	_ = m.store.Upsert(rec)
	return false
}

// Suspend suspends a running VM, persisting suspend_failed on error so normal
// reconnects are not stranded.
func (m *EphemeralVMManager) Suspend(ctx context.Context, id string) (EphemeralVMRecord, error) {
	rec, ok := m.store.Get(id)
	if !ok {
		return EphemeralVMRecord{}, fmt.Errorf("%w: unknown vm %q", contracts.ErrInvalidParams, id)
	}
	rec.Status = VMStatusSuspending
	rec.UpdatedAt = m.now()
	_ = m.store.Upsert(rec)

	if err := m.provider.Suspend(ctx, rec); err != nil {
		rec.Status = VMStatusSuspendFailed
		rec.UpdatedAt = m.now()
		_ = m.store.Upsert(rec)
		return rec, err
	}
	rec.Status = VMStatusSuspended
	rec.UpdatedAt = m.now()
	_ = m.store.Upsert(rec)
	return rec, nil
}

// Resume wakes a suspended VM after verifying wake pairing revocation via T-10
// (internal/auth) and validating CheckProvisionedRootResumeIntegrity on the
// returned recipe result.
func (m *EphemeralVMManager) Resume(ctx context.Context, id, deviceID string) (EphemeralVMRecord, error) {
	if deviceID != "" && m.authMgr != nil && m.authMgr.IsPairingRevoked(deviceID) {
		return EphemeralVMRecord{}, auth.ErrPairingRevoked
	}
	rec, ok := m.store.Get(id)
	if !ok {
		return EphemeralVMRecord{}, fmt.Errorf("%w: unknown vm %q", contracts.ErrInvalidParams, id)
	}

	m.mu.Lock()
	m.waking[id] = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.waking, id)
		m.mu.Unlock()
	}()

	previous := rec.RecipeResult
	rec.Status = VMStatusResuming
	rec.UpdatedAt = m.now()
	_ = m.store.Upsert(rec)

	resumed, err := m.provider.Resume(ctx, rec)
	if err != nil {
		rec.Status = VMStatusResumeFailed
		rec.UpdatedAt = m.now()
		_ = m.store.Upsert(rec)
		return rec, err
	}
	if err := CheckProvisionedRootResumeIntegrity(previous, resumed); err != nil {
		rec.Status = VMStatusResumeFailed
		rec.UpdatedAt = m.now()
		_ = m.store.Upsert(rec)
		return rec, err
	}
	rec.RecipeResult = resumed
	rec.ConnectionMode = resumed.Connection.Type
	rec.Status = VMStatusRunning
	rec.UpdatedAt = m.now()
	_ = m.store.Upsert(rec)
	return rec, nil
}

// IsAsleep reports whether VM id is currently asleep (suspended/resume_failed and not waking).
func (m *EphemeralVMManager) IsAsleep(id string) bool {
	rec, ok := m.store.Get(id)
	if !ok {
		return false
	}
	m.mu.Lock()
	waking := m.waking[id]
	m.mu.Unlock()
	return IsVMAsleep(rec, waking)
}

// Remove destroys an owned ephemeral VM and records cleaned or cleanup_failed.
func (m *EphemeralVMManager) Remove(ctx context.Context, id string, destroyDisabled bool) (EphemeralVMRecord, error) {
	rec, ok := m.store.Get(id)
	if !ok {
		return EphemeralVMRecord{}, fmt.Errorf("%w: unknown vm %q", contracts.ErrInvalidParams, id)
	}
	if destroyDisabled {
		rec.Status = VMStatusCleanupFailed
		rec.CleanupStatus = CleanupDisabled
		rec.CleanupDisabled = true
		rec.CleanupLastAttemptAt = m.now()
		rec.CleanupLastError = "destroy disabled"
		rec.UpdatedAt = rec.CleanupLastAttemptAt
		_ = m.store.Upsert(rec)
		return rec, errors.New("destroy disabled")
	}
	rec.Status = VMStatusCleanupPending
	rec.UpdatedAt = m.now()
	_ = m.store.Upsert(rec)

	skipped, err := m.provider.Destroy(ctx, rec)
	if err != nil || skipped {
		rec.Status = VMStatusCleanupFailed
		if skipped {
			rec.CleanupStatus = CleanupDisabled
			rec.CleanupDisabled = true
			rec.CleanupLastError = "destroy skipped"
			err = errors.New("destroy skipped")
		} else {
			rec.CleanupStatus = CleanupFailed
			rec.CleanupLastError = err.Error()
		}
		rec.CleanupLastAttemptAt = m.now()
		rec.UpdatedAt = rec.CleanupLastAttemptAt
		_ = m.store.Upsert(rec)
		return rec, err
	}
	rec.Status = VMStatusCleaned
	rec.CleanupStatus = CleanupOK
	rec.UpdatedAt = m.now()
	_ = m.store.Upsert(rec)
	return rec, nil
}
