package main

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
)

// OutputWriter formats command results and errors in either deterministic JSON
// or human-readable form.
type OutputWriter struct {
	JSON   bool
	Stdout io.Writer
	Stderr io.Writer
}

type jsonErrorEnvelope struct {
	OK    bool           `json:"ok"`
	Error jsonErrorField `json:"error"`
}

type jsonErrorField struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// WriteResult writes a successful command payload.
func (o OutputWriter) WriteResult(v any) error {
	if o.JSON {
		raw, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(o.Stdout, "%s\n", raw)
		return err
	}
	switch val := v.(type) {
	case string:
		_, err := fmt.Fprintln(o.Stdout, val)
		return err
	case json.RawMessage:
		return o.writeHumanJSON(val)
	default:
		raw, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(o.Stdout, "%s\n", raw)
		return err
	}
}

func (o OutputWriter) writeHumanJSON(raw json.RawMessage) error {
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		_, wErr := fmt.Fprintln(o.Stdout, string(raw))
		return wErr
	}
	if m, ok := parsed.(map[string]any); ok {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) == 0 {
			_, err := fmt.Fprintln(o.Stdout, "{}")
			return err
		}
		if len(keys) <= 6 && isFlatMap(m) {
			for _, k := range keys {
				if _, err := fmt.Fprintf(o.Stdout, "%s: %v\n", k, m[k]); err != nil {
					return err
				}
			}
			return nil
		}
	}
	pretty, err := json.MarshalIndent(parsed, "", "  ")
	if err != nil {
		_, wErr := fmt.Fprintln(o.Stdout, string(raw))
		return wErr
	}
	_, err = fmt.Fprintf(o.Stdout, "%s\n", pretty)
	return err
}

func isFlatMap(m map[string]any) bool {
	for _, v := range m {
		switch v.(type) {
		case map[string]any, []any:
			return false
		}
	}
	return true
}

// WriteError formats an error to Stdout (when --json so callers always get a
// single machine-readable JSON document on stdout) or Stderr (human mode).
func (o OutputWriter) WriteError(err error) int {
	code := ErrorCodeOf(err)
	exitCode := ExitCodeForError(err)
	msg := err.Error()
	if o.JSON {
		env := jsonErrorEnvelope{
			OK: false,
			Error: jsonErrorField{
				Code:    code,
				Message: msg,
			},
		}
		if raw, mErr := json.MarshalIndent(env, "", "  "); mErr == nil {
			_, _ = fmt.Fprintf(o.Stdout, "%s\n", raw)
		}
	} else {
		if code != "" && !strings.Contains(msg, code) {
			_, _ = fmt.Fprintf(o.Stderr, "error [%s]: %s\n", code, msg)
		} else {
			_, _ = fmt.Fprintf(o.Stderr, "error: %s\n", msg)
		}
	}
	return exitCode
}
