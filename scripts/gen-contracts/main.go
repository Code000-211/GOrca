package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const (
	rpcCatalogRelPath     = "upstream/src/shared/rpc-contract/rpc-params-catalog.generated.ts"
	mobileRoutingRelPath  = "upstream/src/main/runtime/rpc/server/runtime-rpc-mobile-method-routing.ts"
	preloadAPITypesRel    = "upstream/src/preload/api-types.ts"
	outRPCCatalogRel      = "internal/contracts/rpc_catalog_gen.go"
	outWindowAPICatalog   = "internal/contracts/window_api_catalog_gen.go"
)

type mobileRouteEntry struct {
	Method string
	Route  string
}

type parsedContracts struct {
	RPCMethods   []string
	Namespaces   []string
	MobileRoutes []mobileRouteEntry
	WindowKeys   []string
}

func main() {
	root := flag.String("root", ".", "repository root containing upstream/ and internal/contracts/")
	check := flag.Bool("check", false, "verify generated files match upstream without writing")
	flag.Parse()

	if err := run(*root, *check); err != nil {
		fmt.Fprintf(os.Stderr, "gen-contracts: %v\n", err)
		os.Exit(1)
	}
}

func run(root string, check bool) error {
	parsed, err := parseAll(root)
	if err != nil {
		return err
	}

	rpcBytes, err := renderRPCCatalog(parsed)
	if err != nil {
		return err
	}
	winBytes, err := renderWindowAPICatalog(parsed)
	if err != nil {
		return err
	}

	outputs := []struct {
		rel  string
		data []byte
	}{
		{rel: outRPCCatalogRel, data: rpcBytes},
		{rel: outWindowAPICatalog, data: winBytes},
	}

	for _, out := range outputs {
		target := filepath.Join(root, out.rel)
		if check {
			existing, err := os.ReadFile(target)
			if err != nil {
				return fmt.Errorf("check failed for %s: %w (run `go run ./scripts/gen-contracts`)", out.rel, err)
			}
			if !bytes.Equal(existing, out.data) {
				return fmt.Errorf("drift detected in %s (run `go run ./scripts/gen-contracts`)", out.rel)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(target, out.data, 0o644); err != nil {
			return err
		}
	}

	if check {
		fmt.Printf("gen-contracts --check ok: %d RPC methods (%d namespaces), %d mobile routes, %d window.api keys\n",
			len(parsed.RPCMethods), len(parsed.Namespaces), len(parsed.MobileRoutes), len(parsed.WindowKeys))
	} else {
		fmt.Printf("gen-contracts wrote: %d RPC methods (%d namespaces), %d mobile routes, %d window.api keys\n",
			len(parsed.RPCMethods), len(parsed.Namespaces), len(parsed.MobileRoutes), len(parsed.WindowKeys))
	}
	return nil
}

func parseAll(root string) (parsedContracts, error) {
	rpcMethods, err := parseRPCMethods(filepath.Join(root, rpcCatalogRelPath))
	if err != nil {
		return parsedContracts{}, err
	}
	nsSet := make(map[string]struct{})
	for _, m := range rpcMethods {
		ns := m
		if idx := strings.IndexByte(m, '.'); idx >= 0 {
			ns = m[:idx]
		}
		nsSet[ns] = struct{}{}
	}
	namespaces := sortedKeys(nsSet)

	mobileRoutes, err := parseMobileRoutes(filepath.Join(root, mobileRoutingRelPath))
	if err != nil {
		return parsedContracts{}, err
	}

	windowKeys, err := parsePreloadAPIKeys(filepath.Join(root, preloadAPITypesRel))
	if err != nil {
		return parsedContracts{}, err
	}

	return parsedContracts{
		RPCMethods:   rpcMethods,
		Namespaces:   namespaces,
		MobileRoutes: mobileRoutes,
		WindowKeys:   windowKeys,
	}, nil
}

var (
	reRPCMapBlock     = regexp.MustCompile(`(?s)export const RPC_PARAMS_BY_METHOD\s*=\s*\{(.*?)\n\}\s*as const`)
	reRPCMapKey       = regexp.MustCompile(`(?m)^\s*'([^']+)'\s*:`)
	reRPCWithoutBlock = regexp.MustCompile(`(?s)export const RPC_METHODS_WITHOUT_SHARED_PARAMS[^=]*=\s*\[(.*?)\]`)
	reSingleQuoted    = regexp.MustCompile(`'([^']+)'`)
)

func parseRPCMethods(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read rpc catalog: %w", err)
	}
	text := string(raw)

	methodSet := make(map[string]struct{})
	mapMatch := reRPCMapBlock.FindStringSubmatch(text)
	if len(mapMatch) < 2 {
		return nil, fmt.Errorf("RPC_PARAMS_BY_METHOD block not found in %s", path)
	}
	for _, m := range reRPCMapKey.FindAllStringSubmatch(mapMatch[1], -1) {
		methodSet[m[1]] = struct{}{}
	}

	if extraMatch := reRPCWithoutBlock.FindStringSubmatch(text); len(extraMatch) >= 2 {
		cleaned := stripTSComments(extraMatch[1])
		for _, m := range reSingleQuoted.FindAllStringSubmatch(cleaned, -1) {
			methodSet[m[1]] = struct{}{}
		}
	}

	methods := sortedKeys(methodSet)
	if len(methods) == 0 {
		return nil, fmt.Errorf("no RPC methods parsed from %s", path)
	}
	return methods, nil
}

var (
	rePreloadBlock = regexp.MustCompile(`(?s)export type PreloadApi\s*=\s*\{(.*?)\n\}`)
	rePreloadKey   = regexp.MustCompile(`^([A-Za-z0-9_]+)\??\s*:`)
)

func parsePreloadAPIKeys(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read preload api-types: %w", err)
	}
	match := rePreloadBlock.FindStringSubmatch(string(raw))
	if len(match) < 2 {
		return nil, fmt.Errorf("PreloadApi block not found in %s", path)
	}

	seen := make(map[string]struct{})
	var keys []string
	depth := 0
	for _, line := range strings.Split(match[1], "\n") {
		trimmed := strings.TrimSpace(line)
		if depth == 0 && trimmed != "" &&
			!strings.HasPrefix(trimmed, "//") &&
			!strings.HasPrefix(trimmed, "/*") &&
			!strings.HasPrefix(trimmed, "*") {
			if km := rePreloadKey.FindStringSubmatch(trimmed); len(km) >= 2 {
				k := km[1]
				if _, dup := seen[k]; !dup {
					seen[k] = struct{}{}
					keys = append(keys, k)
				}
			}
		}
		depth += strings.Count(line, "{") - strings.Count(line, "}")
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		return nil, fmt.Errorf("no PreloadApi keys parsed from %s", path)
	}
	return keys, nil
}

var (
	reImportStmt = regexp.MustCompile(`(?s)import\s+\{([^}]+)\}\s+from\s+'(\.[^']+)'`)
	reConstStr   = regexp.MustCompile(`(?m)^(?:export\s+)?const\s+([A-Za-z0-9_]+)\s*=\s*'([^']+)'`)
	reConstArr   = regexp.MustCompile(`(?m)^(?:export\s+)?const\s+([A-Za-z0-9_]+)(?:\s*:[^=]+)?\s*=\s*\[`)
	reSpreadIdent = regexp.MustCompile(`^\.\.\.\s*([A-Za-z0-9_]+)$`)
	reIdentOnly   = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
)

func parseMobileRoutes(entryPath string) ([]mobileRouteEntry, error) {
	resolver := &tsConstResolver{
		files: make(map[string]string),
		strs:  make(map[string]string),
		arrs:  make(map[string][]string),
		busy:  make(map[string]bool),
	}

	paired, err := resolver.resolveArray(entryPath, "PAIRED_DESKTOP_METHODS")
	if err != nil {
		return nil, fmt.Errorf("resolve PAIRED_DESKTOP_METHODS: %w", err)
	}
	defaultScope, err := resolver.resolveArray(entryPath, "DEFAULT_SCOPE_HOST_METHODS")
	if err != nil {
		return nil, fmt.Errorf("resolve DEFAULT_SCOPE_HOST_METHODS: %w", err)
	}
	execHost, err := resolver.resolveArray(entryPath, "EXECUTION_HOST_METHODS")
	if err != nil {
		return nil, fmt.Errorf("resolve EXECUTION_HOST_METHODS: %w", err)
	}

	// Match upstream Map construction order: last write wins if any key overlaps.
	routeMap := make(map[string]string, len(paired)+len(defaultScope)+len(execHost))
	for _, m := range paired {
		routeMap[m] = "paired-desktop"
	}
	for _, m := range defaultScope {
		routeMap[m] = "default-scope-host"
	}
	for _, m := range execHost {
		routeMap[m] = "execution-host"
	}

	methods := sortedKeys(mapToSet(routeMap))
	entries := make([]mobileRouteEntry, 0, len(methods))
	for _, m := range methods {
		entries = append(entries, mobileRouteEntry{Method: m, Route: routeMap[m]})
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("no mobile routes parsed from %s", entryPath)
	}
	return entries, nil
}

type tsConstResolver struct {
	files map[string]string
	strs  map[string]string
	arrs  map[string][]string
	busy  map[string]bool
}

func (r *tsConstResolver) readTS(path string) (string, error) {
	if s, ok := r.files[path]; ok {
		return s, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	s := stripTSComments(string(raw))
	r.files[path] = s
	return s, nil
}

func (r *tsConstResolver) resolveImports(path string) (map[string]string, error) {
	text, err := r.readTS(path)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(path)
	out := make(map[string]string)
	for _, m := range reImportStmt.FindAllStringSubmatch(text, -1) {
		rel := m[2]
		if !strings.HasSuffix(rel, ".ts") {
			rel += ".ts"
		}
		target := filepath.Clean(filepath.Join(dir, rel))
		for _, spec := range strings.Split(m[1], ",") {
			spec = strings.TrimSpace(spec)
			if spec == "" || strings.HasPrefix(spec, "type ") {
				continue
			}
			parts := strings.Split(spec, " as ")
			localName := strings.TrimSpace(parts[len(parts)-1])
			origName := strings.TrimSpace(parts[0])
			out[localName] = target + "#" + origName
		}
	}
	return out, nil
}

func (r *tsConstResolver) resolveString(path, name string) (string, bool, error) {
	key := path + "#" + name
	if v, ok := r.strs[key]; ok {
		return v, true, nil
	}
	text, err := r.readTS(path)
	if err != nil {
		return "", false, err
	}
	for _, m := range reConstStr.FindAllStringSubmatch(text, -1) {
		if m[1] == name {
			r.strs[key] = m[2]
			return m[2], true, nil
		}
	}
	imports, err := r.resolveImports(path)
	if err != nil {
		return "", false, err
	}
	if ref, ok := imports[name]; ok {
		parts := strings.SplitN(ref, "#", 2)
		return r.resolveString(parts[0], parts[1])
	}
	return "", false, nil
}

func (r *tsConstResolver) resolveArray(path, name string) ([]string, error) {
	key := path + "#" + name
	if v, ok := r.arrs[key]; ok {
		return v, nil
	}
	if r.busy[key] {
		return nil, fmt.Errorf("cyclic constant reference: %s", key)
	}
	r.busy[key] = true
	defer delete(r.busy, key)

	text, err := r.readTS(path)
	if err != nil {
		return nil, err
	}
	body, found := extractConstArrayBody(text, name)
	if !found {
		imports, err := r.resolveImports(path)
		if err != nil {
			return nil, err
		}
		ref, ok := imports[name]
		if !ok {
			return nil, fmt.Errorf("array constant %s not found in %s", name, path)
		}
		parts := strings.SplitN(ref, "#", 2)
		vals, err := r.resolveArray(parts[0], parts[1])
		if err != nil {
			return nil, err
		}
		r.arrs[key] = vals
		return vals, nil
	}

	var result []string
	for _, item := range splitTopLevelCommas(body) {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		// Skip build-flag conditional spreads (e.g. ORCA_SIDEBAR_INPUTS_IS_MAIN ? ... : []).
		if strings.HasPrefix(item, "...(") && strings.Contains(item, "?") {
			continue
		}
		// Handle inline constant tuple spreads like ...(['session.tabs.reopenClosed'] as const).
		if strings.HasPrefix(item, "...(") {
			for _, sm := range reSingleQuoted.FindAllStringSubmatch(item, -1) {
				result = append(result, sm[1])
			}
			continue
		}
		// Handle quoted string literal.
		if strings.HasPrefix(item, "'") && strings.HasSuffix(item, "'") {
			result = append(result, item[1:len(item)-1])
			continue
		}
		// Handle spread identifier ...OTHER_ARRAY.
		if sm := reSpreadIdent.FindStringSubmatch(item); len(sm) == 2 {
			nested, err := r.resolveArray(path, sm[1])
			if err != nil {
				return nil, err
			}
			result = append(result, nested...)
			continue
		}
		// Handle imported/local string constant identifier.
		if reIdentOnly.MatchString(item) {
			val, ok, err := r.resolveString(path, item)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("unresolved string constant %s in %s", item, path)
			}
			result = append(result, val)
			continue
		}
		return nil, fmt.Errorf("unsupported mobile route array element %q in %s (%s)", item, name, path)
	}
	r.arrs[key] = result
	return result, nil
}

func extractConstArrayBody(text, name string) (string, bool) {
	for _, loc := range reConstArr.FindAllStringSubmatchIndex(text, -1) {
		if text[loc[2]:loc[3]] != name {
			continue
		}
		openIdx := loc[1] - 1
		depth := 0
		inSingle := false
		for i := openIdx; i < len(text); i++ {
			ch := text[i]
			if ch == '\'' && (i == 0 || text[i-1] != '\\') {
				inSingle = !inSingle
				continue
			}
			if inSingle {
				continue
			}
			switch ch {
			case '[':
				depth++
			case ']':
				depth--
				if depth == 0 {
					return text[openIdx+1 : i], true
				}
			}
		}
		return "", false
	}
	return "", false
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	start := 0
	paren := 0
	bracket := 0
	inSingle := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' && (i == 0 || s[i-1] != '\\') {
			inSingle = !inSingle
			continue
		}
		if inSingle {
			continue
		}
		switch ch {
		case '(':
			paren++
		case ')':
			paren--
		case '[':
			bracket++
		case ']':
			bracket--
		case ',':
			if paren == 0 && bracket == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	if start < len(s) {
		parts = append(parts, s[start:])
	}
	return parts
}

func stripTSComments(src string) string {
	var b strings.Builder
	b.Grow(len(src))
	inSingle := false
	inDouble := false
	inLineComment := false
	inBlockComment := false
	for i := 0; i < len(src); i++ {
		ch := src[i]
		var next byte
		if i+1 < len(src) {
			next = src[i+1]
		}
		if inLineComment {
			if ch == '\n' {
				inLineComment = false
				b.WriteByte('\n')
			}
			continue
		}
		if inBlockComment {
			if ch == '*' && next == '/' {
				inBlockComment = false
				i++
			}
			continue
		}
		if inSingle {
			b.WriteByte(ch)
			if ch == '\'' && src[i-1] != '\\' {
				inSingle = false
			}
			continue
		}
		if inDouble {
			b.WriteByte(ch)
			if ch == '"' && src[i-1] != '\\' {
				inDouble = false
			}
			continue
		}
		if ch == '/' && next == '/' {
			inLineComment = true
			i++
			continue
		}
		if ch == '/' && next == '*' {
			inBlockComment = true
			i++
			continue
		}
		if ch == '\'' {
			inSingle = true
		} else if ch == '"' {
			inDouble = true
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func renderRPCCatalog(p parsedContracts) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Code generated by scripts/gen-contracts; DO NOT EDIT.\n\n")
	b.WriteString("package contracts\n\n")
	fmt.Fprintf(&b, "// RPCMethodCount is the total count of upstream Protocol v3 RPC methods.\nconst RPCMethodCount = %d\n\n", len(p.RPCMethods))
	fmt.Fprintf(&b, "// RPCNamespaceCount is the total count of upstream Protocol v3 RPC namespaces.\nconst RPCNamespaceCount = %d\n\n", len(p.Namespaces))
	fmt.Fprintf(&b, "// MobileRPCAllowlistCount is the total count of upstream allowlisted mobile RPC routes.\nconst MobileRPCAllowlistCount = %d\n\n", len(p.MobileRoutes))

	b.WriteString("// RPCNamespaces lists every upstream Protocol v3 RPC namespace in sorted order.\nvar RPCNamespaces = []string{\n")
	for _, ns := range p.Namespaces {
		fmt.Fprintf(&b, "\t%q,\n", ns)
	}
	b.WriteString("}\n\n")

	b.WriteString("// RPCMethods lists every upstream Protocol v3 RPC method in sorted order.\nvar RPCMethods = []string{\n")
	for _, m := range p.RPCMethods {
		fmt.Fprintf(&b, "\t%q,\n", m)
	}
	b.WriteString("}\n\n")

	b.WriteString("// MobileRPCMethodRoutes maps every upstream mobile-allowlisted RPC method to its route.\nvar MobileRPCMethodRoutes = map[string]MobileRPCMethodRoute{\n")
	for _, e := range p.MobileRoutes {
		var routeConst string
		switch e.Route {
		case "execution-host":
			routeConst = "MobileRouteExecutionHost"
		case "paired-desktop":
			routeConst = "MobileRoutePairedDesktop"
		case "default-scope-host":
			routeConst = "MobileRouteDefaultScopeHost"
		default:
			return nil, fmt.Errorf("unknown mobile route %q for %s", e.Route, e.Method)
		}
		fmt.Fprintf(&b, "\t%q: %s,\n", e.Method, routeConst)
	}
	b.WriteString("}\n\n")

	b.WriteString("// IsMobileRPCAllowed reports whether method is in the upstream mobile RPC allowlist.\n")
	b.WriteString("func IsMobileRPCAllowed(method string) (MobileRPCMethodRoute, bool) {\n")
	b.WriteString("\troute, ok := MobileRPCMethodRoutes[method]\n")
	b.WriteString("\treturn route, ok\n")
	b.WriteString("}\n")

	return format.Source([]byte(b.String()))
}

func renderWindowAPICatalog(p parsedContracts) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Code generated by scripts/gen-contracts; DO NOT EDIT.\n\n")
	b.WriteString("package contracts\n\n")
	fmt.Fprintf(&b, "// WindowAPIKeyCount is the total count of top-level keys in upstream PreloadApi.\nconst WindowAPIKeyCount = %d\n\n", len(p.WindowKeys))
	b.WriteString("// WindowAPIKeys lists every top-level key in upstream src/preload/api-types.ts in sorted order.\nvar WindowAPIKeys = []string{\n")
	for _, k := range p.WindowKeys {
		fmt.Fprintf(&b, "\t%q,\n", k)
	}
	b.WriteString("}\n")
	return format.Source([]byte(b.String()))
}

func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func mapToSet[V any](m map[string]V) map[string]struct{} {
	s := make(map[string]struct{}, len(m))
	for k := range m {
		s[k] = struct{}{}
	}
	return s
}
