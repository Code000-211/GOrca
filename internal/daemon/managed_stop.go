package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// StopReceiptsDirName matches upstream ORCAD_STOP_RECEIPTS_DIRNAME.
	StopReceiptsDirName = "stop-receipts"
	// MaxReceiptBytes caps decision receipt reads so oversized files fail closed.
	MaxReceiptBytes = 64 * 1024

	managedStopDecisionKind = "orcad_managed_stop_decision"
)

// ManagedStopDecisionRecord is the JSON payload hardlinked atomically onto the
// single shared decision receipt path.
type ManagedStopDecisionRecord struct {
	SchemaVersion int         `json:"schemaVersion"`
	Kind          string      `json:"kind"`
	ReceiptID     string      `json:"receiptId"`
	Decision      StopReceipt `json:"decision"`
	CommittedAt   string      `json:"committedAt"`
}

// ManagedStopArbiter arbitrates stopCommitted vs cancelCommitted using atomic
// os.Link onto a single shared receipt path per receiptID. os.ErrExist maps
// directly to ErrReceiptAlreadyClaimed so stop and cancel can never both commit.
//
// Lock order: mu participates at daemon.mu rank (contracts.RankDaemon) and
// never calls synchronously into lower-layer packages while held.
type ManagedStopArbiter struct {
	mu          sync.Mutex
	receiptsDir string
	now         func() time.Time
	states      map[string]State
}

var _ contracts.ManagedStopArbitrator = (*ManagedStopArbiter)(nil)

// NewManagedStopArbiter creates an arbiter storing decision receipts under
// <dataRoot>/stop-receipts/.
func NewManagedStopArbiter(dataRoot string) *ManagedStopArbiter {
	return &ManagedStopArbiter{
		receiptsDir: filepath.Join(dataRoot, StopReceiptsDirName),
		now:         time.Now,
		states:      make(map[string]State),
	}
}

// DecisionPath returns the canonical shared decision receipt path for receiptID.
func (a *ManagedStopArbiter) DecisionPath(receiptID string) (string, error) {
	if err := validateReceiptID(receiptID); err != nil {
		return "", err
	}
	return filepath.Join(a.receiptsDir, receiptID+".decision.json"), nil
}

// CommitStop implements contracts.ManagedStopArbitrator.
func (a *ManagedStopArbiter) CommitStop(ctx context.Context, receiptID string) error {
	return a.commit(ctx, receiptID, ReceiptStopCommitted, ActionCommitStopReceipt)
}

// CommitStopReceipt commits a managed-stop decision receipt via atomic os.Link.
func (a *ManagedStopArbiter) CommitStopReceipt(ctx context.Context, receiptID string) error {
	return a.CommitStop(ctx, receiptID)
}

// CommitCancel implements contracts.ManagedStopArbitrator.
func (a *ManagedStopArbiter) CommitCancel(ctx context.Context, receiptID string) error {
	return a.commit(ctx, receiptID, ReceiptCancelCommitted, ActionCommitCancelReceipt)
}

// CommitCancelReceipt commits a cancel decision receipt via atomic os.Link.
func (a *ManagedStopArbiter) CommitCancelReceipt(ctx context.Context, receiptID string) error {
	return a.CommitCancel(ctx, receiptID)
}

// Outcome implements contracts.ManagedStopArbitrator.
func (a *ManagedStopArbiter) Outcome(receiptID string) contracts.StopReceipt {
	r, err := a.ReadReceipt(receiptID)
	if err != nil {
		return contracts.StopReceiptNone
	}
	return r.ToContract()
}

// ReadReceipt reads and validates the committed decision receipt for receiptID
// from disk. Returns (ReceiptNone, nil) when no receipt file exists yet.
func (a *ManagedStopArbiter) ReadReceipt(receiptID string) (StopReceipt, error) {
	path, err := a.DecisionPath(receiptID)
	if err != nil {
		return ReceiptNone, err
	}
	raw, _, err := readBoundedRegularFile(path, MaxReceiptBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ReceiptNone, nil
		}
		return ReceiptNone, fmt.Errorf("read stop receipt %s: %w", path, err)
	}
	rec, err := parseDecisionRecord(raw, receiptID)
	if err != nil {
		return ReceiptNone, fmt.Errorf("invalid stop receipt %s: %w", path, err)
	}
	return rec.Decision, nil
}

// State returns a snapshot of the pure formal model state tracked for receiptID.
func (a *ManagedStopArbiter) State(receiptID string) State {
	a.mu.Lock()
	defer a.mu.Unlock()
	if s, ok := a.states[receiptID]; ok {
		return s
	}
	return NewState()
}

func (a *ManagedStopArbiter) commit(ctx context.Context, receiptID string, decision StopReceipt, act ActionKind) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	path, err := a.DecisionPath(receiptID)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(a.receiptsDir, 0o700); err != nil {
		return fmt.Errorf("create receipts dir %s: %w", a.receiptsDir, err)
	}

	nonce, err := randomNonce()
	if err != nil {
		return fmt.Errorf("generate receipt nonce: %w", err)
	}
	rec := ManagedStopDecisionRecord{
		SchemaVersion: 1,
		Kind:          managedStopDecisionKind,
		ReceiptID:     receiptID,
		Decision:      decision,
		CommittedAt:   a.now().UTC().Format(time.RFC3339Nano),
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal decision receipt: %w", err)
	}

	staged := fmt.Sprintf("%s.%d.%s.staged", path, os.Getpid(), nonce)
	if err := writeDurableFileExcl(staged, payload); err != nil {
		return err
	}
	defer func() { _ = os.Remove(staged) }()

	// Exclusive hardlink arbitration: kernel guarantees at most one winner.
	if err := os.Link(staged, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ErrReceiptAlreadyClaimed
		}
		return fmt.Errorf("link decision receipt %s: %w", path, err)
	}
	if err := syncDir(a.receiptsDir); err != nil {
		return fmt.Errorf("sync receipts dir %s: %w", a.receiptsDir, err)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	cur, ok := a.states[receiptID]
	if !ok {
		cur = NewState()
	}
	next, stepErr := Step(cur, Action{Kind: act})
	if stepErr != nil {
		return stepErr
	}
	a.states[receiptID] = next
	return nil
}

func parseDecisionRecord(raw []byte, expectedID string) (ManagedStopDecisionRecord, error) {
	var rec ManagedStopDecisionRecord
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return ManagedStopDecisionRecord{}, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return ManagedStopDecisionRecord{}, errors.New("trailing data in decision receipt")
	}
	if rec.SchemaVersion != 1 || rec.Kind != managedStopDecisionKind {
		return ManagedStopDecisionRecord{}, errors.New("unexpected receipt schema or kind")
	}
	if rec.ReceiptID != expectedID {
		return ManagedStopDecisionRecord{}, fmt.Errorf("receiptId mismatch: got %q want %q", rec.ReceiptID, expectedID)
	}
	if rec.Decision != ReceiptStopCommitted && rec.Decision != ReceiptCancelCommitted {
		return ManagedStopDecisionRecord{}, fmt.Errorf("invalid receipt decision %q", rec.Decision)
	}
	return rec, nil
}

func validateReceiptID(receiptID string) error {
	if receiptID == "" || receiptID == "." || receiptID == ".." {
		return fmt.Errorf("%w: invalid receiptID %q", contracts.ErrInvalidParams, receiptID)
	}
	if strings.ContainsAny(receiptID, `/\`) {
		return fmt.Errorf("%w: receiptID must not contain path separators", contracts.ErrInvalidParams)
	}
	for i := 0; i < len(receiptID); i++ {
		c := receiptID[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("%w: receiptID contains disallowed character %q", contracts.ErrInvalidParams, c)
		}
	}
	return nil
}
