package parity_test

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", ".."))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("could not locate go.mod at repo root %s: %v", root, err)
	}
	return root
}

// extractTSStringArray parses `export const <name> = [ 'a', 'b', ... ] as const`.
func extractTSStringArray(t *testing.T, src, constName string) []string {
	t.Helper()
	arrayRe := regexp.MustCompile(`(?s)export const ` + regexp.QuoteMeta(constName) + `\s*=\s*\[(.*?)\]\s*as const`)
	m := arrayRe.FindStringSubmatch(src)
	if len(m) != 2 {
		t.Fatalf("could not find `export const %s = [...] as const`", constName)
	}
	itemRe := regexp.MustCompile(`['"]([A-Za-z0-9_]+)['"]`)
	matches := itemRe.FindAllStringSubmatch(m[1], -1)
	out := make([]string, 0, len(matches))
	for _, item := range matches {
		out = append(out, item[1])
	}
	return out
}

func assertExactSet(t *testing.T, label string, got, want []string) {
	t.Helper()
	gotSet := make(map[string]int, len(got))
	for _, k := range got {
		gotSet[k]++
		if gotSet[k] > 1 {
			t.Errorf("%s: duplicate key %q", label, k)
		}
	}
	wantSet := make(map[string]struct{}, len(want))
	for _, k := range want {
		wantSet[k] = struct{}{}
		if gotSet[k] == 0 {
			t.Errorf("%s: missing key %q", label, k)
		}
	}
	for k := range gotSet {
		if _, ok := wantSet[k]; !ok {
			t.Errorf("%s: unexpected extra key %q", label, k)
		}
	}
}

func TestWindowAPICatalogAndClassificationParity(t *testing.T) {
	if contracts.WindowAPIKeyCount != 107 {
		t.Fatalf("contracts.WindowAPIKeyCount = %d, want 107", contracts.WindowAPIKeyCount)
	}
	if len(contracts.WindowAPIKeys) != contracts.WindowAPIKeyCount {
		t.Fatalf("len(contracts.WindowAPIKeys) = %d, want %d", len(contracts.WindowAPIKeys), contracts.WindowAPIKeyCount)
	}
	if !sort.StringsAreSorted(contracts.WindowAPIKeys) {
		t.Fatal("contracts.WindowAPIKeys must be sorted")
	}

	catalogSet := make(map[string]struct{}, len(contracts.WindowAPIKeys))
	for _, k := range contracts.WindowAPIKeys {
		if _, dup := catalogSet[k]; dup {
			t.Fatalf("duplicate key %q in contracts.WindowAPIKeys", k)
		}
		catalogSet[k] = struct{}{}
		entry, ok := contracts.ClassifyWindowAPIKey(k)
		if !ok {
			t.Errorf("key %q in contracts.WindowAPIKeys is unclassified", k)
			continue
		}
		switch entry.Classification {
		case contracts.WindowAPIActive, contracts.WindowAPIConsolidated, contracts.WindowAPIDropBackend, contracts.WindowAPIDrop:
		default:
			t.Errorf("key %q has invalid classification %q", k, entry.Classification)
		}
	}

	// Verify exact inverse: every classified entry exists in WindowAPIKeys with zero duplicates.
	seenClassified := make(map[string]struct{}, len(contracts.WindowAPIClassifications))
	var activeKeys, usageKeys, accountsKeys, dropBackendKeys, dropKeys []string
	for _, e := range contracts.WindowAPIClassifications {
		if _, dup := seenClassified[e.Key]; dup {
			t.Errorf("duplicate classification entry for %q", e.Key)
		}
		seenClassified[e.Key] = struct{}{}
		if _, ok := catalogSet[e.Key]; !ok {
			t.Errorf("classified key %q missing from contracts.WindowAPIKeys", e.Key)
		}
		switch e.Classification {
		case contracts.WindowAPIActive:
			if e.TargetService == "" {
				t.Errorf("active key %q has empty TargetService", e.Key)
			}
			activeKeys = append(activeKeys, e.Key)
		case contracts.WindowAPIConsolidated:
			switch e.TargetService {
			case "usage":
				usageKeys = append(usageKeys, e.Key)
			case "accounts":
				accountsKeys = append(accountsKeys, e.Key)
			default:
				t.Errorf("consolidated key %q has unexpected TargetService %q", e.Key, e.TargetService)
			}
		case contracts.WindowAPIDropBackend:
			if e.Reason == "" {
				t.Errorf("drop_backend key %q missing Reason", e.Key)
			}
			dropBackendKeys = append(dropBackendKeys, e.Key)
		case contracts.WindowAPIDrop:
			if e.Reason == "" {
				t.Errorf("drop key %q missing Reason", e.Key)
			}
			dropKeys = append(dropKeys, e.Key)
		}
	}

	if len(activeKeys) != 62 || len(usageKeys) != 5 || len(accountsKeys) != 10 || len(dropBackendKeys) != 19 || len(dropKeys) != 11 {
		t.Fatalf("classification partition mismatch: active=%d usage=%d accounts=%d drop_backend=%d drop=%d (want 62/5/10/19/11)",
			len(activeKeys), len(usageKeys), len(accountsKeys), len(dropBackendKeys), len(dropKeys))
	}

	// Verify unknown key lookup fails closed.
	if _, ok := contracts.ClassifyWindowAPIKey("__does_not_exist__"); ok {
		t.Fatal("ClassifyWindowAPIKey unexpectedly matched unknown key")
	}

	// Parse frontend/src/window-api-adapter.ts and frontend/src/drop-stubs.ts directly.
	root := repoRoot(t)
	adapterBytes, err := os.ReadFile(filepath.Join(root, "frontend", "src", "window-api-adapter.ts"))
	if err != nil {
		t.Fatalf("read window-api-adapter.ts: %v", err)
	}
	dropBytes, err := os.ReadFile(filepath.Join(root, "frontend", "src", "drop-stubs.ts"))
	if err != nil {
		t.Fatalf("read drop-stubs.ts: %v", err)
	}
	adapterSrc := string(adapterBytes)
	dropSrc := string(dropBytes)

	tsActive := extractTSStringArray(t, adapterSrc, "ACTIVE_KEYS")
	tsUsage := extractTSStringArray(t, adapterSrc, "CONSOLIDATED_USAGE_KEYS")
	tsAccounts := extractTSStringArray(t, adapterSrc, "CONSOLIDATED_ACCOUNTS_KEYS")
	tsDropBackend := extractTSStringArray(t, dropSrc, "DROP_BACKEND_KEYS")
	tsDrop := extractTSStringArray(t, dropSrc, "DROP_KEYS")

	assertExactSet(t, "window-api-adapter.ts ACTIVE_KEYS", tsActive, activeKeys)
	assertExactSet(t, "window-api-adapter.ts CONSOLIDATED_USAGE_KEYS", tsUsage, usageKeys)
	assertExactSet(t, "window-api-adapter.ts CONSOLIDATED_ACCOUNTS_KEYS", tsAccounts, accountsKeys)
	assertExactSet(t, "drop-stubs.ts DROP_BACKEND_KEYS", tsDropBackend, dropBackendKeys)
	assertExactSet(t, "drop-stubs.ts DROP_KEYS", tsDrop, dropKeys)

	// Verify combined TS union covers all 107 catalog keys with zero overlap.
	allTS := make([]string, 0, len(tsActive)+len(tsUsage)+len(tsAccounts)+len(tsDropBackend)+len(tsDrop))
	allTS = append(allTS, tsActive...)
	allTS = append(allTS, tsUsage...)
	allTS = append(allTS, tsAccounts...)
	allTS = append(allTS, tsDropBackend...)
	allTS = append(allTS, tsDrop...)
	assertExactSet(t, "frontend combined window.api keys", allTS, contracts.WindowAPIKeys)

	// Verify every consolidated key is explicitly wired in createDesktopWindowApi.
	for _, k := range append(append([]string(nil), usageKeys...), accountsKeys...) {
		keyAssignRe := regexp.MustCompile(`\b` + regexp.QuoteMeta(k) + `\s*:\s*createConsolidated`)
		if !keyAssignRe.MatchString(adapterSrc) {
			t.Errorf("consolidated key %q is not wired via createConsolidated* in window-api-adapter.ts", k)
		}
	}

	// Verify all 5 custom URL schemes are registered in window-api-adapter.ts.
	wantSchemes := []string{
		"orca-media",
		"orca-preview",
		"orca-jira-image",
		"orca-plugin-image",
		"orca-connector-avatar",
	}
	schemeRe := regexp.MustCompile(`(?s)export const CUSTOM_SCHEMES\s*=\s*\[(.*?)\]\s*as const`)
	sm := schemeRe.FindStringSubmatch(adapterSrc)
	if len(sm) != 2 {
		t.Fatal("could not find CUSTOM_SCHEMES in window-api-adapter.ts")
	}
	litRe := regexp.MustCompile(`['"]([a-z0-9-]+)['"]`)
	var gotSchemes []string
	for _, m := range litRe.FindAllStringSubmatch(sm[1], -1) {
		gotSchemes = append(gotSchemes, m[1])
	}
	assertExactSet(t, "window-api-adapter.ts CUSTOM_SCHEMES", gotSchemes, wantSchemes)
}
