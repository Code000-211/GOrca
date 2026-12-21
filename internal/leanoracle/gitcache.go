package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// GitCacheRacyMarginMs mirrors Orca.GitCache.racyMarginMs.
const GitCacheRacyMarginMs uint64 = 2000

// CacheFreshnessKind mirrors constructors of Orca.GitCache.CacheFreshness.
type CacheFreshnessKind string

const (
	CacheStale CacheFreshnessKind = "stale"
	CacheFresh CacheFreshnessKind = "fresh"
)

// CacheFreshness mirrors Orca.GitCache.CacheFreshness.
type CacheFreshness struct {
	Kind CacheFreshnessKind `json:"kind"`
	Gen  uint64             `json:"gen,omitempty"`
}

// AdmissionClass mirrors Orca.GitCache.AdmissionClass.
type AdmissionClass string

const (
	AdmissionGeneral  AdmissionClass = "general"
	AdmissionNetwork  AdmissionClass = "network"
	AdmissionCheckout AdmissionClass = "checkout"
)

// GitPriority mirrors Orca.GitCache.Priority.
type GitPriority string

const (
	GitInteractive GitPriority = "interactive"
	GitBackground  GitPriority = "background"
)

// GitCacheState mirrors Orca.GitCache.State.
type GitCacheState struct {
	MaxWorkers          uint64          `json:"maxWorkers"`
	InteractiveHeadroom uint64          `json:"interactiveHeadroom"`
	OtherWorkers        uint64          `json:"otherWorkers"`
	DeferredSlots       uint64          `json:"deferredSlots"`
	ActiveWorkers       uint64          `json:"activeWorkers"`
	CurrentGen          uint64          `json:"currentGen"`
	MutationRevision    uint64          `json:"mutationRevision"`
	CatalogEpoch        uint64          `json:"catalogEpoch"`
	ScanInFlight        *uint64         `json:"scanInFlight"`
	ScanClass           *AdmissionClass `json:"scanClass"`
	MutationInFlight    bool            `json:"mutationInFlight"`
	Cache               CacheFreshness  `json:"cache"`
}

// GitCacheActionKind names constructors of Orca.GitCache.Action.
type GitCacheActionKind string

const (
	GitCacheFsNotify           GitCacheActionKind = "fsNotify"
	GitCacheStartScan          GitCacheActionKind = "startScan"
	GitCacheFinishScan         GitCacheActionKind = "finishScan"
	GitCacheTimeoutScanCaller  GitCacheActionKind = "timeoutScanCaller"
	GitCacheReapDeferredSlot   GitCacheActionKind = "reapDeferredSlot"
	GitCacheStartMutation      GitCacheActionKind = "startMutation"
	GitCacheFinishMutation     GitCacheActionKind = "finishMutation"
	GitCacheOtherWorkerAcquire GitCacheActionKind = "otherWorkerAcquire"
	GitCacheOtherWorkerRelease GitCacheActionKind = "otherWorkerRelease"
	GitCacheRestartDaemon      GitCacheActionKind = "restartDaemon"
)

// GitCacheAction mirrors Orca.GitCache.Action.
type GitCacheAction struct {
	Kind        GitCacheActionKind `json:"kind"`
	Class       AdmissionClass     `json:"class,omitempty"`
	Priority    GitPriority        `json:"priority,omitempty"`
	ScanTimeMs  uint64             `json:"scanTimeMs,omitempty"`
	FileMtimeMs uint64             `json:"fileMtimeMs,omitempty"`
}

// AdmissionClassPtr returns a pointer to c.
func AdmissionClassPtr(c AdmissionClass) *AdmissionClass { return &c }

func validAdmissionClass(c AdmissionClass) bool {
	return c == AdmissionGeneral || c == AdmissionNetwork || c == AdmissionCheckout
}

func validGitPriority(p GitPriority) bool {
	return p == GitInteractive || p == GitBackground
}

// EncodeGitCacheState encodes s to the canonical Lean oracle wire format.
func EncodeGitCacheState(s GitCacheState) (string, error) {
	scanCls := "none"
	if s.ScanClass != nil {
		if !validAdmissionClass(*s.ScanClass) {
			return "", fmt.Errorf("leanoracle: invalid admission class %q", *s.ScanClass)
		}
		scanCls = string(*s.ScanClass)
	}
	var cacheWire string
	switch s.Cache.Kind {
	case CacheStale:
		cacheWire = "stale"
	case CacheFresh:
		cacheWire = "fresh:" + strconv.FormatUint(s.Cache.Gen, 10)
	default:
		return "", fmt.Errorf("leanoracle: invalid cache freshness %q", s.Cache.Kind)
	}
	return strings.Join([]string{
		strconv.FormatUint(s.MaxWorkers, 10),
		strconv.FormatUint(s.InteractiveHeadroom, 10),
		strconv.FormatUint(s.OtherWorkers, 10),
		strconv.FormatUint(s.DeferredSlots, 10),
		strconv.FormatUint(s.ActiveWorkers, 10),
		strconv.FormatUint(s.CurrentGen, 10),
		strconv.FormatUint(s.MutationRevision, 10),
		strconv.FormatUint(s.CatalogEpoch, 10),
		encOptUint(s.ScanInFlight),
		scanCls,
		encBool(s.MutationInFlight),
		cacheWire,
	}, "|"), nil
}

// DecodeGitCacheState parses the canonical Lean oracle wire format.
func DecodeGitCacheState(wire string) (GitCacheState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 12 {
		return GitCacheState{}, fmt.Errorf("leanoracle: invalid gitcache state %q", wire)
	}
	var s GitCacheState
	var err error
	if s.MaxWorkers, err = decUint(parts[0]); err != nil {
		return GitCacheState{}, err
	}
	if s.InteractiveHeadroom, err = decUint(parts[1]); err != nil {
		return GitCacheState{}, err
	}
	if s.OtherWorkers, err = decUint(parts[2]); err != nil {
		return GitCacheState{}, err
	}
	if s.DeferredSlots, err = decUint(parts[3]); err != nil {
		return GitCacheState{}, err
	}
	if s.ActiveWorkers, err = decUint(parts[4]); err != nil {
		return GitCacheState{}, err
	}
	if s.CurrentGen, err = decUint(parts[5]); err != nil {
		return GitCacheState{}, err
	}
	if s.MutationRevision, err = decUint(parts[6]); err != nil {
		return GitCacheState{}, err
	}
	if s.CatalogEpoch, err = decUint(parts[7]); err != nil {
		return GitCacheState{}, err
	}
	if s.ScanInFlight, err = decOptUint(parts[8]); err != nil {
		return GitCacheState{}, err
	}
	if parts[9] != "none" {
		c := AdmissionClass(parts[9])
		if !validAdmissionClass(c) {
			return GitCacheState{}, fmt.Errorf("leanoracle: invalid admission class %q", parts[9])
		}
		s.ScanClass = &c
	}
	if s.MutationInFlight, err = decBool(parts[10]); err != nil {
		return GitCacheState{}, err
	}
	cp := strings.Split(parts[11], ":")
	switch cp[0] {
	case "stale":
		if len(cp) != 1 {
			return GitCacheState{}, fmt.Errorf("leanoracle: invalid stale token %q", parts[11])
		}
		s.Cache = CacheFreshness{Kind: CacheStale}
	case "fresh":
		if len(cp) != 2 {
			return GitCacheState{}, fmt.Errorf("leanoracle: invalid fresh token %q", parts[11])
		}
		g, err := decUint(cp[1])
		if err != nil {
			return GitCacheState{}, err
		}
		s.Cache = CacheFreshness{Kind: CacheFresh, Gen: g}
	default:
		return GitCacheState{}, fmt.Errorf("leanoracle: invalid cache freshness %q", parts[11])
	}
	return s, nil
}

// EncodeGitCacheAction encodes a to the canonical Lean oracle wire format.
func EncodeGitCacheAction(a GitCacheAction) (string, error) {
	switch a.Kind {
	case GitCacheFsNotify, GitCacheTimeoutScanCaller, GitCacheReapDeferredSlot, GitCacheFinishMutation, GitCacheOtherWorkerRelease, GitCacheRestartDaemon:
		return string(a.Kind), nil
	case GitCacheStartScan, GitCacheOtherWorkerAcquire:
		if !validAdmissionClass(a.Class) {
			return "", fmt.Errorf("leanoracle: invalid admission class %q", a.Class)
		}
		if !validGitPriority(a.Priority) {
			return "", fmt.Errorf("leanoracle: invalid priority %q", a.Priority)
		}
		return string(a.Kind) + "|" + string(a.Class) + "|" + string(a.Priority), nil
	case GitCacheFinishScan:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ScanTimeMs, 10) + "|" + strconv.FormatUint(a.FileMtimeMs, 10), nil
	case GitCacheStartMutation:
		if !validGitPriority(a.Priority) {
			return "", fmt.Errorf("leanoracle: invalid priority %q", a.Priority)
		}
		return string(a.Kind) + "|" + string(a.Priority), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid gitcache action kind %q", a.Kind)
	}
}

// InitGitCache returns Orca.GitCache.init from the Lean oracle.
func InitGitCache() (GitCacheState, error) {
	wire, err := callInit(modGitCache)
	if err != nil {
		return GitCacheState{}, err
	}
	return DecodeGitCacheState(wire)
}

// StepGitCache executes Orca.GitCache.step in the Lean oracle.
func StepGitCache(s GitCacheState, a GitCacheAction) (next GitCacheState, errCode string, err error) {
	swIn, err := EncodeGitCacheState(s)
	if err != nil {
		return GitCacheState{}, "", err
	}
	aw, err := EncodeGitCacheAction(a)
	if err != nil {
		return GitCacheState{}, "", err
	}
	resp, err := callStep(modGitCache, swIn, aw)
	if err != nil {
		return GitCacheState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return GitCacheState{}, code, err
	}
	next, err = DecodeGitCacheState(sw)
	return next, "", err
}

// CanMarkFreshByTimestamp calls Orca.GitCache.canMarkFreshByTimestamp.
func CanMarkFreshByTimestamp(scanTimeMs, fileMtimeMs uint64) (bool, error) {
	return callCanMarkFreshByTimestamp(scanTimeMs, fileMtimeMs)
}

// OracleGitCache wraps the GitCache oracle as a method receiver.
type OracleGitCache struct{}

func (OracleGitCache) Init() (GitCacheState, error) { return InitGitCache() }
func (OracleGitCache) Step(s GitCacheState, a GitCacheAction) (GitCacheState, string, error) {
	return StepGitCache(s, a)
}
