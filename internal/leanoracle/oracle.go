//go:build leanoracle

package leanoracle

/*
#include <stdlib.h>
#include "oracle_shim.h"
*/
import "C"

import (
	"fmt"
	"runtime"
	"sync"
	"unsafe"
)

var (
	workerOnce  sync.Once
	workerReady chan struct{}
	workerCh    chan func()
	workerErr   error
)

// Available reports whether the compiled Lean-4 oracle archive is linked into this build.
func Available() bool { return true }

func startWorker() {
	workerOnce.Do(func() {
		workerReady = make(chan struct{})
		workerCh = make(chan func())
		go func() {
			runtime.LockOSThread()
			if rc := C.orca_oracle_init(); rc != 0 {
				workerErr = fmt.Errorf("leanoracle: orca_oracle_init failed with code %d", int(rc))
			}
			close(workerReady)
			if workerErr != nil {
				return
			}
			for fn := range workerCh {
				fn()
			}
		}()
	})
}

func runOnOracleThread(fn func()) error {
	startWorker()
	<-workerReady
	if workerErr != nil {
		return workerErr
	}
	done := make(chan struct{})
	workerCh <- func() {
		defer close(done)
		fn()
	}
	<-done
	return nil
}

func takeCString(ptr *C.char) (string, error) {
	if ptr == nil {
		return "", fmt.Errorf("leanoracle: C shim returned NULL")
	}
	defer C.orca_oracle_free(ptr)
	return C.GoString(ptr), nil
}

// Version returns the oracle wire-format version reported by Lean.
func Version() (string, error) {
	var out string
	var callErr error
	if err := runOnOracleThread(func() {
		out, callErr = takeCString(C.orca_oracle_version())
	}); err != nil {
		return "", err
	}
	return out, callErr
}

func callInit(mod OracleModule) (string, error) {
	var out string
	var callErr error
	err := runOnOracleThread(func() {
		var ptr *C.char
		switch mod {
		case modPersistence:
			ptr = C.orca_oracle_persistence_init()
		case modInstanceLock:
			ptr = C.orca_oracle_instancelock_init()
		case modWorktree:
			ptr = C.orca_oracle_worktree_init()
		case modGitCache:
			ptr = C.orca_oracle_gitcache_init()
		case modPty:
			ptr = C.orca_oracle_pty_init()
		case modBrowser:
			ptr = C.orca_oracle_browser_init()
		case modOrchestration:
			ptr = C.orca_oracle_orchestration_init()
		case modApprovals:
			ptr = C.orca_oracle_approvals_init()
		case modOAuth:
			ptr = C.orca_oracle_oauth_init()
		case modRelay:
			ptr = C.orca_oracle_relay_init()
		case modWindow:
			ptr = C.orca_oracle_window_init()
		case modPlugins:
			ptr = C.orca_oracle_plugins_init()
		case modPlaces:
			ptr = C.orca_oracle_places_init()
		default:
			callErr = fmt.Errorf("leanoracle: unknown module %d", mod)
			return
		}
		out, callErr = takeCString(ptr)
	})
	if err != nil {
		return "", err
	}
	return out, callErr
}

func callStep(mod OracleModule, stateWire, actionWire string) (string, error) {
	var out string
	var callErr error
	err := runOnOracleThread(func() {
		cs := C.CString(stateWire)
		defer C.free(unsafe.Pointer(cs))
		ca := C.CString(actionWire)
		defer C.free(unsafe.Pointer(ca))
		var ptr *C.char
		switch mod {
		case modPersistence:
			ptr = C.orca_oracle_persistence_step(cs, ca)
		case modInstanceLock:
			ptr = C.orca_oracle_instancelock_step(cs, ca)
		case modWorktree:
			ptr = C.orca_oracle_worktree_step(cs, ca)
		case modGitCache:
			ptr = C.orca_oracle_gitcache_step(cs, ca)
		case modPty:
			ptr = C.orca_oracle_pty_step(cs, ca)
		case modBrowser:
			ptr = C.orca_oracle_browser_step(cs, ca)
		case modOrchestration:
			ptr = C.orca_oracle_orchestration_step(cs, ca)
		case modApprovals:
			ptr = C.orca_oracle_approvals_step(cs, ca)
		case modOAuth:
			ptr = C.orca_oracle_oauth_step(cs, ca)
		case modRelay:
			ptr = C.orca_oracle_relay_step(cs, ca)
		case modWindow:
			ptr = C.orca_oracle_window_step(cs, ca)
		case modPlugins:
			ptr = C.orca_oracle_plugins_step(cs, ca)
		case modPlaces:
			ptr = C.orca_oracle_places_step(cs, ca)
		default:
			callErr = fmt.Errorf("leanoracle: unknown module %d", mod)
			return
		}
		out, callErr = takeCString(ptr)
	})
	if err != nil {
		return "", err
	}
	return out, callErr
}

func callIsSqliteWalResetUnsafe(major, minor, patch uint64) (bool, error) {
	var out bool
	err := runOnOracleThread(func() {
		out = C.orca_oracle_persistence_is_sqlite_wal_reset_unsafe(
			C.uint64_t(major), C.uint64_t(minor), C.uint64_t(patch)) != 0
	})
	return out, err
}

func callWalCheckpointSafe(walResetUnsafe bool, requested string) (string, error) {
	var out string
	var callErr error
	err := runOnOracleThread(func() {
		cr := C.CString(requested)
		defer C.free(unsafe.Pointer(cr))
		var flag C.uint8_t
		if walResetUnsafe {
			flag = 1
		}
		out, callErr = takeCString(C.orca_oracle_persistence_wal_checkpoint_safe(flag, cr))
	})
	if err != nil {
		return "", err
	}
	return out, callErr
}

func callCanMarkFreshByTimestamp(scanTimeMs, fileMtimeMs uint64) (bool, error) {
	var out bool
	err := runOnOracleThread(func() {
		out = C.orca_oracle_gitcache_can_mark_fresh(
			C.uint64_t(scanTimeMs), C.uint64_t(fileMtimeMs)) != 0
	})
	return out, err
}

func callEvaluateDagConvergence(pending, ready, dispatched, completed, failed, blocked uint64) (string, error) {
	var out string
	var callErr error
	err := runOnOracleThread(func() {
		out, callErr = takeCString(C.orca_oracle_orchestration_eval_dag_convergence(
			C.uint64_t(pending), C.uint64_t(ready), C.uint64_t(dispatched),
			C.uint64_t(completed), C.uint64_t(failed), C.uint64_t(blocked)))
	})
	if err != nil {
		return "", err
	}
	return out, callErr
}
