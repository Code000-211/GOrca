package leanoracle

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrOracleDisabled is returned when init/step/helper calls are invoked in a
// build without the `leanoracle` build tag (production / default CGO_ENABLED=0).
var ErrOracleDisabled = errors.New("leanoracle: built without -tags leanoracle")

// OracleModule identifies one of the 12 compiled Lean-4 modules.
type OracleModule uint8

const (
	modPersistence OracleModule = iota
	modInstanceLock
	modWorktree
	modGitCache
	modPty
	modBrowser
	modOrchestration
	modApprovals
	modOAuth
	modRelay
	modWindow
	modPlugins
	modPlaces
)

// Uint64Ptr returns a pointer to v for optional Nat fields.
func Uint64Ptr(v uint64) *uint64 { return &v }

// BoolPtr returns a pointer to v for optional Bool fields.
func BoolPtr(v bool) *bool { return &v }

func encBool(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func decBool(s string) (bool, error) {
	switch s {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("leanoracle: invalid bool %q", s)
	}
}

func decUint(s string) (uint64, error) {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("leanoracle: invalid uint64 %q: %w", s, err)
	}
	return v, nil
}

func decInt(s string) (int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("leanoracle: invalid int64 %q: %w", s, err)
	}
	return v, nil
}

func encOptUint(p *uint64) string {
	if p == nil {
		return "none"
	}
	return strconv.FormatUint(*p, 10)
}

func decOptUint(s string) (*uint64, error) {
	if s == "none" {
		return nil, nil
	}
	v, err := decUint(s)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func encOptBool(p *bool) string {
	if p == nil {
		return "none"
	}
	return encBool(*p)
}

func decOptBool(s string) (*bool, error) {
	if s == "none" {
		return nil, nil
	}
	v, err := decBool(s)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// parseStepWire parses "ok|<state>" or "err|<code>".
func parseStepWire(resp string) (stateWire string, errCode string, err error) {
	if strings.HasPrefix(resp, "ok|") {
		return resp[3:], "", nil
	}
	if strings.HasPrefix(resp, "err|") {
		code := resp[4:]
		if strings.HasPrefix(code, "oracleBadInput:") {
			return "", "", fmt.Errorf("leanoracle: %s", code)
		}
		return "", code, nil
	}
	return "", "", fmt.Errorf("leanoracle: malformed step response %q", resp)
}

// parseStepEventWire parses "ok|<state>|<event>" or "err|<code>" for event-emitting modules.
func parseStepEventWire(resp string) (stateWire string, eventWire string, errCode string, err error) {
	if strings.HasPrefix(resp, "ok|") {
		body := resp[3:]
		idx := strings.LastIndexByte(body, '|')
		if idx < 0 {
			return "", "", "", fmt.Errorf("leanoracle: missing event delimiter in %q", resp)
		}
		return body[:idx], body[idx+1:], "", nil
	}
	if strings.HasPrefix(resp, "err|") {
		code := resp[4:]
		if strings.HasPrefix(code, "oracleBadInput:") {
			return "", "", "", fmt.Errorf("leanoracle: %s", code)
		}
		return "", "", code, nil
	}
	return "", "", "", fmt.Errorf("leanoracle: malformed step response %q", resp)
}
