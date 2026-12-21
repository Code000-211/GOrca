package auth_test

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/auth"
)

func TestAccountsSnapshotJSONShapeAndSecretHygiene(t *testing.T) {
	kr := auth.NewMemoryKeyring()
	svc := auth.NewAccountsService(kr)

	// Empty state: every provider must serialize non-nil accounts, null activeAccountId,
	// activeAccountIdsByRuntime: { host: null, wsl: {} }, and full rateLimits object.
	emptyJSON, err := json.Marshal(svc.AccountsSnapshot())
	if err != nil {
		t.Fatalf("marshal empty snapshot: %v", err)
	}
	var empty map[string]any
	if err := json.Unmarshal(emptyJSON, &empty); err != nil {
		t.Fatalf("unmarshal empty snapshot: %v", err)
	}
	if _, bad := empty["Providers"]; bad {
		t.Fatalf("unexpected PascalCase Providers key in snapshot: %s", emptyJSON)
	}
	for _, key := range []string{
		"claude", "codex", "opencode", "devin", "antigravity",
		"grok", "cursor", "copilot", "minimax", "zcode", "deepseek",
	} {
		raw, ok := empty[key].(map[string]any)
		if !ok {
			t.Fatalf("missing provider snapshot key %q in %s", key, emptyJSON)
		}
		accts, ok := raw["accounts"].([]any)
		if !ok || accts == nil || len(accts) != 0 {
			t.Fatalf("provider %q expected empty non-nil accounts array, got %#v", key, raw["accounts"])
		}
		if raw["activeAccountId"] != nil {
			t.Fatalf("provider %q expected activeAccountId=null, got %#v", key, raw["activeAccountId"])
		}
		rt, ok := raw["activeAccountIdsByRuntime"].(map[string]any)
		if !ok {
			t.Fatalf("provider %q missing activeAccountIdsByRuntime, got %#v", key, raw["activeAccountIdsByRuntime"])
		}
		if rt["host"] != nil {
			t.Fatalf("provider %q expected activeAccountIdsByRuntime.host=null, got %#v", key, rt["host"])
		}
		wsl, ok := rt["wsl"].(map[string]any)
		if !ok || wsl == nil || len(wsl) != 0 {
			t.Fatalf("provider %q expected empty non-nil wsl map, got %#v", key, rt["wsl"])
		}
	}

	rl, ok := empty["rateLimits"].(map[string]any)
	if !ok {
		t.Fatalf("missing rateLimits object in %s", emptyJSON)
	}
	for _, nullField := range []string{"claude", "codex", "gemini", "opencodeGo", "antigravity", "deepseek"} {
		val, present := rl[nullField]
		if !present || val != nil {
			t.Fatalf("rateLimits.%s expected present null, present=%v val=%#v", nullField, present, val)
		}
	}
	for _, arrField := range []string{"inactiveClaudeAccounts", "inactiveCodexAccounts", "antigravityAccounts"} {
		arr, ok := rl[arrField].([]any)
		if !ok || arr == nil {
			t.Fatalf("rateLimits.%s expected non-nil array, got %#v", arrField, rl[arrField])
		}
	}

	// Populate accounts & credentials and verify camelCase fields + zero secret leakage.
	if _, err := svc.Add(auth.ProviderClaudeAccounts, auth.AddAccountInput{
		ID:          "cl-1",
		DisplayName: "Primary Claude",
		Email:       "claude@example.com",
		AuthMethod:  "subscription-oauth",
	}); err != nil {
		t.Fatalf("add claude account: %v", err)
	}
	if _, err := svc.Add(auth.ProviderCodexAccounts, auth.AddAccountInput{
		ID:    "cx-1",
		Email: "codex@example.com",
	}); err != nil {
		t.Fatalf("add codex account: %v", err)
	}
	if _, err := svc.Add(auth.ProviderOpenCodeGo, auth.AddAccountInput{
		ID:    "oc-1",
		Email: "oc@example.com",
	}); err != nil {
		t.Fatalf("add opencode account: %v", err)
	}
	const secret = "super-secret-token-never-emit"
	if err := svc.SetCredential(auth.ProviderDeepSeek, "api-key", secret); err != nil {
		t.Fatalf("set deepseek credential: %v", err)
	}
	if err := svc.SetCredential(auth.ProviderClaudeAccounts, "cl-1", secret); err != nil {
		t.Fatalf("set claude credential: %v", err)
	}

	popJSON, err := json.Marshal(svc.AccountsSnapshot())
	if err != nil {
		t.Fatalf("marshal populated snapshot: %v", err)
	}
	if strings.Contains(string(popJSON), secret) {
		t.Fatalf("snapshot leaked secret: %s", popJSON)
	}

	var pop map[string]any
	if err := json.Unmarshal(popJSON, &pop); err != nil {
		t.Fatalf("unmarshal populated snapshot: %v", err)
	}
	claude := pop["claude"].(map[string]any)
	if claude["activeAccountId"] != "cl-1" {
		t.Fatalf("expected claude.activeAccountId=cl-1, got %#v", claude["activeAccountId"])
	}
	clAccts := claude["accounts"].([]any)
	if len(clAccts) != 1 {
		t.Fatalf("expected 1 claude account, got %d", len(clAccts))
	}
	cl0 := clAccts[0].(map[string]any)
	if cl0["email"] != "claude@example.com" || cl0["displayName"] != "Primary Claude" ||
		cl0["managedAuthRuntime"] != "host" || cl0["authMethod"] != "subscription-oauth" {
		t.Fatalf("unexpected claude entry: %#v", cl0)
	}
	if _, ok := cl0["createdAt"].(float64); !ok {
		t.Fatalf("expected numeric createdAt, got %#v", cl0["createdAt"])
	}

	codex0 := pop["codex"].(map[string]any)["accounts"].([]any)[0].(map[string]any)
	if codex0["managedHomeRuntime"] != "host" {
		t.Fatalf("expected codex managedHomeRuntime=host, got %#v", codex0)
	}
	oc0 := pop["opencode"].(map[string]any)["accounts"].([]any)[0].(map[string]any)
	if oc0["label"] != "oc@example.com" {
		t.Fatalf("expected opencode label fallback to email, got %#v", oc0)
	}
	if ints, ok := oc0["integrations"].([]any); !ok || ints == nil {
		t.Fatalf("expected non-nil opencode integrations slice, got %#v", oc0["integrations"])
	}
	if pop["rateLimits"].(map[string]any)["deepseekApiKeyConfigured"] != true {
		t.Fatalf("expected deepseekApiKeyConfigured=true, got %#v", pop["rateLimits"])
	}

	// ExportSummary must also use camelCase JSON tags.
	sumJSON, err := json.Marshal(svc.ExportSummary())
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	var sum map[string]any
	if err := json.Unmarshal(sumJSON, &sum); err != nil {
		t.Fatalf("unmarshal summary: %v", err)
	}
	provs, ok := sum["providers"].(map[string]any)
	if !ok || len(provs) != 10 {
		t.Fatalf("expected camelCase providers map of 10, got %s", sumJSON)
	}
	dsStatus := provs[string(auth.ProviderDeepSeek)].(map[string]any)
	if dsStatus["apiKeyConfigured"] != true || dsStatus["credentialConfigured"] != true {
		t.Fatalf("unexpected camelCase ProviderStatus: %#v", dsStatus)
	}

	// Concurrent snapshot reads vs mutations must remain race-free.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_ = svc.AccountsSnapshot()
			_ = svc.SetCredential(auth.ProviderGrokAccounts, "acct", "tok")
			_ = svc.ExportSummary()
		}(i)
	}
	wg.Wait()
}
