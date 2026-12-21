//go:build linux

package screencast

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
)

type fakeDBusCall struct {
	dest   string
	path   string
	iface  string
	method string
	args   []any
}

type fakeDBusClient struct {
	mu       sync.Mutex
	addrErr  error
	calls    []fakeDBusCall
	snapshot string
}

func (f *fakeDBusClient) GetAtspiAddress(_ context.Context) (string, error) {
	if f.addrErr != nil {
		return "", f.addrErr
	}
	return "unix:path=/tmp/fake-atspi.sock", nil
}

func (f *fakeDBusClient) Call(_ context.Context, dest, path, iface, method string, args ...any) (any, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fakeDBusCall{dest, path, iface, method, args})
	snap := f.snapshot
	f.mu.Unlock()
	if method == "GetSnapshot" {
		return snap, nil
	}
	if method == "CaptureScreenshot" {
		return "ZmFrZS1wbmc=", nil
	}
	return true, nil
}

func (f *fakeDBusClient) Close() error { return nil }

func TestLinuxAtspiBridgeActionContracts(t *testing.T) {
	env := func(k string) string {
		switch k {
		case "XDG_RUNTIME_DIR":
			return "/run/user/1000"
		case "DBUS_SESSION_BUS_ADDRESS":
			return "unix:path=/run/user/1000/bus"
		default:
			return ""
		}
	}

	// Missing desktop env fails closed with unavailable.
	noEnv := NewAtspiBridge(&fakeDBusClient{}, func(string) string { return "" })
	resp := noEnv.Execute(context.Background(), AtspiOperation{Tool: "snapshot", App: "gedit"})
	if resp.OK || !strings.Contains(resp.Error, contracts.ErrUnavailable.Error()) {
		t.Fatalf("expected ErrUnavailable without desktop env, got %+v", resp)
	}

	// Nil DBusClient fails closed.
	nilBus := NewAtspiBridge(nil, env)
	resp = nilBus.Execute(context.Background(), AtspiOperation{Tool: "snapshot", App: "gedit"})
	if resp.OK || !strings.Contains(resp.Error, contracts.ErrUnavailable.Error()) {
		t.Fatalf("expected ErrUnavailable with nil dbus client, got %+v", resp)
	}

	// Blocked password manager app refused.
	fake := &fakeDBusClient{snapshot: "Window: Editor\n[0] button \"OK\""}
	b := NewAtspiBridge(fake, env)
	resp = b.Execute(context.Background(), AtspiOperation{Tool: "click", App: "1Password 8"})
	if resp.OK || !strings.Contains(resp.Error, "blocked") {
		t.Fatalf("expected password manager blocked, got %+v", resp)
	}

	// Accessibility click by element_index.
	idx := 0
	raw := b.ExecuteJSON(context.Background(), []byte(`{"tool":"click","app":"gedit","element_index":0,"screenshot":true}`))
	var parsed AtspiResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("Unmarshal response: %v", err)
	}
	if !parsed.OK || parsed.Action == nil || parsed.Action.Path != "accessibility" || parsed.Action.Delivery != "background" {
		t.Fatalf("unexpected click response: %+v", parsed)
	}
	if parsed.Snapshot == nil || parsed.Snapshot.Screenshot != "ZmFrZS1wbmc=" {
		t.Fatalf("expected screenshot in snapshot, got %+v", parsed.Snapshot)
	}
	_ = idx

	// Synthetic type_text / press_key / hotkey / paste_text / set_value / unknown.
	for _, tc := range []struct {
		name     string
		op       AtspiOperation
		wantOK   bool
		wantPath string
	}{
		{"type_text", AtspiOperation{Tool: "type_text", App: "gedit", Text: "hi"}, true, "synthetic"},
		{"press_key", AtspiOperation{Tool: "press_key", App: "gedit", Key: "Return"}, true, "synthetic"},
		{"hotkey", AtspiOperation{Tool: "hotkey", App: "gedit", Key: "ctrl+s"}, true, "synthetic"},
		{"paste_text", AtspiOperation{Tool: "paste_text", App: "gedit", Text: "clip"}, true, "clipboard"},
		{"set_value", AtspiOperation{Tool: "set_value", App: "gedit", ElementIndex: &idx, Value: "42"}, true, "accessibility"},
		{"unknown", AtspiOperation{Tool: "explode", App: "gedit"}, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := b.Execute(context.Background(), tc.op)
			if r.OK != tc.wantOK {
				t.Fatalf("OK = %v, want %v (err=%q)", r.OK, tc.wantOK, r.Error)
			}
			if tc.wantOK && (r.Action == nil || r.Action.Path != tc.wantPath) {
				t.Fatalf("Action = %+v, want path=%q", r.Action, tc.wantPath)
			}
		})
	}
}
