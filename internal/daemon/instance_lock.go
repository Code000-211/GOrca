package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// OrcadLockFileName is the canonical profile lock filename.
	OrcadLockFileName = "orcad.lock"
	// MaxOrcadLockBytes caps lock file reads so oversized files fail closed.
	MaxOrcadLockBytes = 64 * 1024
)

// Adapter-specific fail-closed errors supplementing the 7 formal model errors.
var (
	ErrLockUnreadable  = errors.New("orcad_instance_lock_unreadable")
	ErrForeignIdentity = errors.New("orcad_instance_lock_foreign_identity")
)

// DiskLockRecord is the JSON payload persisted atomically in orcad.lock.
type DiskLockRecord struct {
	PID             int    `json:"pid"`
	StartedAtMs     int64  `json:"startedAtMs,omitempty"`
	BootID          string `json:"bootId,omitempty"`
	LinuxPIDNs      string `json:"linuxPidNs,omitempty"`
	Identity        string `json:"identity,omitempty"`
	Version         string `json:"version,omitempty"`
	AcquiredAt      string `json:"acquiredAt"`
	Nonce           string `json:"nonce"`
	Role            string `json:"role"`
	MachineIdentity string `json:"machineIdentity,omitempty"`
	Host            string `json:"host,omitempty"`
}

// LockInspection reports the current on-disk orcad.lock status and the
// in-memory formal State snapshot.
type LockInspection struct {
	Exists  bool
	Garbled bool
	Record  *DiskLockRecord
	AgeMs   int64
	State   State
}

// LockOptions supplies injectable OS probes for deterministic testing.
// Zero values select real OS implementations.
type LockOptions struct {
	Now             func() time.Time
	ProcessIsAlive  func(pid int) bool
	BootID          func() string
	BootStartedAtMs func() int64
	LinuxPIDNs      func() string
	Identity        func() string
	Version         func() string
	Host            func() string
	Role            string
	DataRootIsLocal func(dataRoot string) bool
}

// InstanceLock enforces single-owner mutual exclusion for an orcad profile
// directory via atomic O_CREATE|O_EXCL staging + os.Link publication.
//
// Lock order: mu represents daemon.mu (contracts.RankDaemon), the leftmost
// root lock in contracts.GlobalLockOrderSpec. InstanceLock MUST NOT call
// synchronously into lower-layer packages while holding mu.
type InstanceLock struct {
	mu       sync.Mutex
	dataRoot string
	lockPath string
	opts     LockOptions

	held   bool
	record DiskLockRecord
	state  State
}

var _ contracts.InstanceLock = (*InstanceLock)(nil)

// NewInstanceLock creates an unlocked InstanceLock targeting dataRoot.
func NewInstanceLock(dataRoot string, opts LockOptions) *InstanceLock {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.ProcessIsAlive == nil {
		opts.ProcessIsAlive = defaultProcessIsAlive
	}
	if opts.BootID == nil {
		opts.BootID = defaultBootID
	}
	if opts.BootStartedAtMs == nil {
		opts.BootStartedAtMs = defaultBootStartedAtMs
	}
	if opts.LinuxPIDNs == nil {
		opts.LinuxPIDNs = defaultLinuxPIDNs
	}
	if opts.Identity == nil {
		opts.Identity = defaultIdentity
	}
	if opts.Version == nil {
		opts.Version = defaultVersion
	}
	if opts.Host == nil {
		opts.Host = defaultHost
	}
	if opts.Role == "" {
		opts.Role = "orcad"
	}
	if opts.DataRootIsLocal == nil {
		opts.DataRootIsLocal = func(string) bool { return true }
	}
	return &InstanceLock{
		dataRoot: dataRoot,
		lockPath: filepath.Join(dataRoot, OrcadLockFileName),
		opts:     opts,
		state:    NewState(),
	}
}

// LockPath returns the canonical path to orcad.lock.
func (l *InstanceLock) LockPath() string {
	return l.lockPath
}

// OwnerMachineID implements contracts.InstanceLock.
func (l *InstanceLock) OwnerMachineID() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.held {
		return ""
	}
	return l.record.MachineIdentity
}

// OwnerPID implements contracts.InstanceLock.
func (l *InstanceLock) OwnerPID() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.held {
		return 0
	}
	return l.record.PID
}

// State returns a snapshot of the pure formal model state.
func (l *InstanceLock) State() State {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state
}

// AcquireOrReclaim atomically acquires orcad.lock, or reclaims a provably stale
// same-machine lock. Foreign-machine records, live clone-machine records, live
// same-machine holders, and unreadable/in-grace garbled records fail closed.
func (l *InstanceLock) AcquireOrReclaim(ctx context.Context, machineID string, pid int) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if strings.TrimSpace(machineID) == "" || pid <= 0 {
		return fmt.Errorf("%w: machineID must be non-empty and pid must be > 0", contracts.ErrInvalidParams)
	}
	if strings.TrimSpace(l.dataRoot) == "" {
		return fmt.Errorf("%w: dataRoot must be non-empty", contracts.ErrInvalidParams)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.held {
		return ErrLockAlreadyHeld
	}
	if err := os.MkdirAll(l.dataRoot, 0o700); err != nil {
		return fmt.Errorf("create orcad data root %s: %w", l.dataRoot, err)
	}

	now := l.opts.Now().UTC()
	selfIdentity := l.opts.Identity()
	selfBootID := l.opts.BootID()
	selfBootStartMs := l.opts.BootStartedAtMs()
	selfPIDNs := l.opts.LinuxPIDNs()
	nonce, err := randomNonce()
	if err != nil {
		return fmt.Errorf("generate lock nonce: %w", err)
	}
	rec := DiskLockRecord{
		PID:             pid,
		StartedAtMs:     now.UnixMilli(),
		BootID:          selfBootID,
		LinuxPIDNs:      selfPIDNs,
		Identity:        selfIdentity,
		Version:         l.opts.Version(),
		AcquiredAt:      now.Format(time.RFC3339Nano),
		Nonce:           nonce,
		Role:            l.opts.Role,
		MachineIdentity: machineID,
		Host:            l.opts.Host(),
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal lock record: %w", err)
	}

	// Fast path + bounded retry across transient ENOENT during a peer's
	// atomic rename-then-link stale reclaim window.
	var (
		raw  []byte
		info os.FileInfo
	)
	const maxContendRetries = 16
	for attempt := 0; attempt < maxContendRetries; attempt++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		published, pubErr := l.publishAtomic(payload)
		if pubErr != nil {
			return pubErr
		}
		if published {
			next, stepErr := Step(l.state, Action{
				Kind:      ActionAcquireLock,
				OwnerID:   uint64(pid),
				MachineID: hashMachineID(machineID),
			})
			if stepErr != nil {
				_ = os.Remove(l.lockPath)
				_ = syncDir(l.dataRoot)
				return stepErr
			}
			l.held = true
			l.record = rec
			l.state = next
			return nil
		}

		// Contended path: inspect the existing lock before deciding whether reclaim is legal.
		var readErr error
		raw, info, readErr = readBoundedRegularFile(l.lockPath, MaxOrcadLockBytes)
		if readErr == nil {
			break
		}
		if errors.Is(readErr, os.ErrNotExist) && attempt+1 < maxContendRetries {
			time.Sleep(time.Millisecond)
			continue
		}
		return fmt.Errorf("%w: %v", ErrLockUnreadable, readErr)
	}
	existing, parseErr := parseDiskLockRecord(raw)
	if parseErr != nil {
		// Garbled/torn lock: honor grace window before treating it as abandoned.
		ageMs := now.Sub(info.ModTime()).Milliseconds()
		if ageMs <= GarbledLockGraceMs {
			return fmt.Errorf("%w: garbled lock within %dms grace window (age=%dms)", ErrLiveLockCannotReclaim, GarbledLockGraceMs, ageMs)
		}
		if err := l.reclaimAndPublish(raw, payload); err != nil {
			return err
		}
		return l.markAcquired(rec)
	}

	if existing.Identity != "" && selfIdentity != "" && existing.Identity != selfIdentity {
		return fmt.Errorf("%w: held by identity %s (pid %d), self is %s", ErrForeignIdentity, existing.Identity, existing.PID, selfIdentity)
	}

	// Clone/shared-FS guard: a foreign machineId can NEVER be reclaimed even when
	// its local PID appears dead.
	if existing.MachineIdentity == "" {
		if !l.opts.DataRootIsLocal(l.dataRoot) {
			return fmt.Errorf("%w: legacy lock without machineId on non-local data root", ErrForeignMachineClone)
		}
	} else if existing.MachineIdentity != machineID {
		return fmt.Errorf("%w: lock machineId=%q != caller machineId=%q", ErrForeignMachineClone, existing.MachineIdentity, machineID)
	}

	// Same-boot foreign Linux PID namespace: PIDs are invisible across namespaces.
	if existing.BootID != "" && selfBootID != "" && existing.BootID == selfBootID &&
		existing.LinuxPIDNs != "" && selfPIDNs != "" && existing.LinuxPIDNs != selfPIDNs {
		return fmt.Errorf("%w: lock held in foreign PID namespace %q", ErrForeignMachineClone, existing.LinuxPIDNs)
	}

	writtenAtMs := recordWrittenAtMs(existing, info.ModTime())
	nowMs := now.UnixMilli()
	dataRootLocal := l.opts.DataRootIsLocal(l.dataRoot)
	differentBoot := existing.BootID != "" && selfBootID != "" && existing.BootID != selfBootID

	// Live clone-machine guard: two machines sharing /etc/machine-id on a shared
	// filesystem differ by bootId; while the peer heartbeat is fresh (< 5m) and
	// written after this boot started, refuse to steal the lock.
	if differentBoot && !dataRootLocal {
		isFresh := nowMs-writtenAtMs < LockFreshMs
		if isFresh && (selfBootStartMs <= 0 || writtenAtMs > selfBootStartMs) {
			return fmt.Errorf("%w: live clone machine sharing machineId=%q (age=%dms < %dms)", ErrForeignMachineClone, machineID, nowMs-writtenAtMs, LockFreshMs)
		}
		// Heartbeat expired (>= LockFreshMs): stale clone may be reclaimed.
	} else if differentBoot && dataRootLocal {
		// Same machine rebooted on local disk: prior boot's PID cannot still be running.
	} else {
		// Same machine & same boot (or bootId unavailable): PID liveness governs reclaim.
		if l.opts.ProcessIsAlive(existing.PID) {
			return fmt.Errorf("%w: pid %d is still alive on machine %q", ErrLiveLockCannotReclaim, existing.PID, machineID)
		}
	}

	if err := l.reclaimAndPublish(raw, payload); err != nil {
		return err
	}
	return l.markReclaimed(existing, rec)
}

func (l *InstanceLock) markAcquired(rec DiskLockRecord) error {
	s := l.state
	if s.Lock.Kind == LockHeld {
		if s.Lock.Alive {
			s2, err := Step(s, Action{Kind: ActionHolderCrash})
			if err != nil {
				_ = os.Remove(l.lockPath)
				_ = syncDir(l.dataRoot)
				return err
			}
			s = s2
		}
		s2, err := Step(s, Action{
			Kind:      ActionReclaimStaleLock,
			OwnerID:   uint64(rec.PID),
			MachineID: hashMachineID(rec.MachineIdentity),
		})
		if err != nil {
			_ = os.Remove(l.lockPath)
			_ = syncDir(l.dataRoot)
			return err
		}
		s = s2
	} else {
		s2, err := Step(s, Action{
			Kind:      ActionAcquireLock,
			OwnerID:   uint64(rec.PID),
			MachineID: hashMachineID(rec.MachineIdentity),
		})
		if err != nil {
			_ = os.Remove(l.lockPath)
			_ = syncDir(l.dataRoot)
			return err
		}
		s = s2
	}
	l.held = true
	l.record = rec
	l.state = s
	return nil
}

func (l *InstanceLock) markReclaimed(existing, rec DiskLockRecord) error {
	existingMachine := hashMachineID(existing.MachineIdentity)
	newMachine := hashMachineID(rec.MachineIdentity)
	// Model the reclaimed dead holder explicitly so State follows init -> held -> dead -> reclaimed.
	s := NewState()
	s.Receipt = l.state.Receipt
	s.StopCommittedFlag = l.state.StopCommittedFlag
	s.CancelCommittedFlag = l.state.CancelCommittedFlag

	s, err := Step(s, Action{
		Kind:      ActionAcquireLock,
		OwnerID:   uint64(existing.PID),
		MachineID: existingMachine,
	})
	if err != nil {
		return err
	}
	s, err = Step(s, Action{Kind: ActionHolderCrash})
	if err != nil {
		return err
	}
	s, err = Step(s, Action{
		Kind:      ActionReclaimStaleLock,
		OwnerID:   uint64(rec.PID),
		MachineID: newMachine,
	})
	if err != nil {
		_ = os.Remove(l.lockPath)
		_ = syncDir(l.dataRoot)
		return err
	}
	l.held = true
	l.record = rec
	l.state = s
	return nil
}

// Release releases the lock if and only if the on-disk record still carries
// this holder's nonce. It never unlinks a successor's lock.
func (l *InstanceLock) Release() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.held {
		return ErrLockNotHeld
	}
	raw, _, readErr := readBoundedRegularFile(l.lockPath, MaxOrcadLockBytes)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			l.held = false
			l.record = DiskLockRecord{}
			l.state.Lock = LockRecord{Kind: LockUnlocked}
			l.state.ActiveOwners = 0
			return nil
		}
		return fmt.Errorf("%w: %v", ErrLockUnreadable, readErr)
	}
	current, parseErr := parseDiskLockRecord(raw)
	if parseErr != nil || current.Nonce != l.record.Nonce || current.PID != l.record.PID || current.MachineIdentity != l.record.MachineIdentity {
		l.held = false
		l.record = DiskLockRecord{}
		l.state.Lock = LockRecord{Kind: LockUnlocked}
		l.state.ActiveOwners = 0
		return ErrHolderNotOwner
	}
	if err := os.Remove(l.lockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove lock %s: %w", l.lockPath, err)
	}
	_ = syncDir(l.dataRoot)

	next, err := Step(l.state, Action{
		Kind:      ActionReleaseLock,
		OwnerID:   uint64(l.record.PID),
		MachineID: hashMachineID(l.record.MachineIdentity),
	})
	if err != nil {
		l.held = false
		l.record = DiskLockRecord{}
		l.state.Lock = LockRecord{Kind: LockUnlocked}
		l.state.ActiveOwners = 0
		return err
	}
	l.held = false
	l.record = DiskLockRecord{}
	l.state = next
	return nil
}

// Heartbeat verifies ownership by nonce and refreshes orcad.lock's mtime well
// inside LockFreshMs. If the lock vanished while held, it atomically restores
// the record; if another holder replaced it, exclusivity is lost and
// ErrHolderNotOwner is returned.
func (l *InstanceLock) Heartbeat() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.held {
		return ErrLockNotHeld
	}
	raw, _, readErr := readBoundedRegularFile(l.lockPath, MaxOrcadLockBytes)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			payload, err := json.Marshal(l.record)
			if err != nil {
				return fmt.Errorf("marshal lock record for restore: %w", err)
			}
			published, err := l.publishAtomic(payload)
			if err != nil {
				return err
			}
			if published {
				return nil
			}
			// Another contender won the race to republish.
			raw, _, readErr = readBoundedRegularFile(l.lockPath, MaxOrcadLockBytes)
			if readErr != nil {
				return fmt.Errorf("%w: %v", ErrLockUnreadable, readErr)
			}
		} else {
			return fmt.Errorf("%w: %v", ErrLockUnreadable, readErr)
		}
	}
	current, parseErr := parseDiskLockRecord(raw)
	if parseErr != nil || current.Nonce != l.record.Nonce {
		l.held = false
		l.record = DiskLockRecord{}
		l.state.Lock = LockRecord{Kind: LockUnlocked}
		l.state.ActiveOwners = 0
		return ErrHolderNotOwner
	}
	now := l.opts.Now()
	if err := os.Chtimes(l.lockPath, now, now); err != nil {
		return fmt.Errorf("refresh lock heartbeat %s: %w", l.lockPath, err)
	}
	return nil
}

// Inspect returns a snapshot of the on-disk lock state and the pure State.
func (l *InstanceLock) Inspect() (LockInspection, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	insp := LockInspection{State: l.state}
	raw, info, err := readBoundedRegularFile(l.lockPath, MaxOrcadLockBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return insp, nil
		}
		return insp, fmt.Errorf("%w: %v", ErrLockUnreadable, err)
	}
	insp.Exists = true
	insp.AgeMs = l.opts.Now().Sub(info.ModTime()).Milliseconds()
	rec, parseErr := parseDiskLockRecord(raw)
	if parseErr != nil {
		insp.Garbled = true
		return insp, nil
	}
	insp.Record = &rec
	return insp, nil
}

// publishAtomic writes payload to a unique temp file using O_CREATE|O_EXCL,
// fsyncs it, hardlinks it to l.lockPath, removes the staged file, and fsyncs
// the parent directory. Returns (false, nil) on os.ErrExist without overwriting.
func (l *InstanceLock) publishAtomic(payload []byte) (bool, error) {
	nonce, err := randomNonce()
	if err != nil {
		return false, fmt.Errorf("generate staging nonce: %w", err)
	}
	staged := fmt.Sprintf("%s.staged-%d-%s", l.lockPath, os.Getpid(), nonce)
	if err := writeDurableFileExcl(staged, payload); err != nil {
		return false, err
	}
	defer func() { _ = os.Remove(staged) }()

	err = os.Link(staged, l.lockPath)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		return false, fmt.Errorf("link lock %s: %w", l.lockPath, err)
	}
	if err := syncDir(l.dataRoot); err != nil {
		return true, fmt.Errorf("sync data root %s: %w", l.dataRoot, err)
	}
	return true, nil
}

// reclaimAndPublish serializes stale-lock replacement behind a kernel flock on
// a dedicated sidecar file, re-reads orcad.lock to confirm it still matches the
// exact inspected stale bytes, and atomically replaces it with os.Rename so
// orcad.lock is never absent and a newly published live holder can never be displaced.
func (l *InstanceLock) reclaimAndPublish(inspected, payload []byte) error {
	flockPath := l.lockPath + ".flock"
	ff, err := os.OpenFile(flockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open reclaim flock %s: %w", flockPath, err)
	}
	defer ff.Close()
	if err := syscall.Flock(int(ff.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("acquire reclaim flock %s: %w", flockPath, err)
	}
	defer func() { _ = syscall.Flock(int(ff.Fd()), syscall.LOCK_UN) }()

	current, _, readErr := readBoundedRegularFile(l.lockPath, MaxOrcadLockBytes)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			published, pubErr := l.publishAtomic(payload)
			if pubErr != nil {
				return pubErr
			}
			if !published {
				return fmt.Errorf("%w: another contender acquired lock during reclaim", ErrLiveLockCannotReclaim)
			}
			return nil
		}
		return fmt.Errorf("%w: %v", ErrLockUnreadable, readErr)
	}
	if !bytes.Equal(current, inspected) {
		return fmt.Errorf("%w: lock changed during reclaim", ErrLiveLockCannotReclaim)
	}

	nonce, err := randomNonce()
	if err != nil {
		return fmt.Errorf("generate reclaim nonce: %w", err)
	}
	staged := fmt.Sprintf("%s.staged-%d-%s", l.lockPath, os.Getpid(), nonce)
	if err := writeDurableFileExcl(staged, payload); err != nil {
		return err
	}
	if err := os.Rename(staged, l.lockPath); err != nil {
		_ = os.Remove(staged)
		return fmt.Errorf("replace stale lock %s: %w", l.lockPath, err)
	}
	if err := syncDir(l.dataRoot); err != nil {
		return fmt.Errorf("sync data root %s: %w", l.dataRoot, err)
	}
	return nil
}

func writeDurableFileExcl(path string, payload []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open staged file %s: %w", path, err)
	}
	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("write staged file %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("sync staged file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("close staged file %s: %w", path, err)
	}
	return nil
}

func readBoundedRegularFile(path string, maxBytes int64) ([]byte, os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, info, errors.New("not a regular file")
	}
	if info.Size() > maxBytes {
		return nil, info, fmt.Errorf("file size %d exceeds limit %d", info.Size(), maxBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, info, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, info, err
	}
	if int64(len(data)) > maxBytes {
		return nil, info, fmt.Errorf("file grew beyond limit %d", maxBytes)
	}
	return data, info, nil
}

func parseDiskLockRecord(raw []byte) (DiskLockRecord, error) {
	var rec DiskLockRecord
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return DiskLockRecord{}, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return DiskLockRecord{}, errors.New("trailing data in lock record")
	}
	if rec.PID <= 0 || rec.Nonce == "" || rec.AcquiredAt == "" {
		return DiskLockRecord{}, errors.New("incomplete lock record")
	}
	if _, err := time.Parse(time.RFC3339Nano, rec.AcquiredAt); err != nil {
		return DiskLockRecord{}, fmt.Errorf("invalid acquiredAt: %w", err)
	}
	return rec, nil
}

func recordWrittenAtMs(rec DiskLockRecord, mtime time.Time) int64 {
	var acquiredMs int64
	if t, err := time.Parse(time.RFC3339Nano, rec.AcquiredAt); err == nil {
		acquiredMs = t.UnixMilli()
	}
	mtimeMs := mtime.UnixMilli()
	if mtimeMs > acquiredMs {
		return mtimeMs
	}
	return acquiredMs
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

func randomNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func hashMachineID(machineID string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(machineID))
	return h.Sum64()
}

func defaultProcessIsAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func defaultBootID() string {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func defaultBootStartedAtMs() int64 {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "btime ") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if sec, err := strconv.ParseInt(fields[1], 10, 64); err == nil && sec > 0 {
					return sec * 1000
				}
			}
		}
	}
	return 0
}

func defaultLinuxPIDNs() string {
	link, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		return ""
	}
	return link
}

func defaultIdentity() string {
	return strconv.Itoa(os.Getuid())
}

func defaultVersion() string {
	if v := os.Getenv("ORCA_VERSION"); v != "" {
		return v
	}
	return "unknown"
}

func defaultHost() string {
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return h
}
