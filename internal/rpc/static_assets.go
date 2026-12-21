package rpc

import (
	"compress/gzip"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

const staticWebCompressMinBytes = 1024

var (
	staticWebAllowedPrefixes = []string{"/assets/", "/cmaps/", "/standard_fonts/", "/wasm/"}
	staticWebContentTypes    = map[string]string{
		".css":   "text/css; charset=utf-8",
		".html":  "text/html; charset=utf-8",
		".js":    "text/javascript; charset=utf-8",
		".json":  "application/json; charset=utf-8",
		".mjs":   "text/javascript; charset=utf-8",
		".png":   "image/png",
		".svg":   "image/svg+xml; charset=utf-8",
		".wasm":  "application/wasm",
		".webp":  "image/webp",
		".woff2": "font/woff2",
	}
	staticWebCompressible = map[string]bool{
		".css":  true,
		".html": true,
		".js":   true,
		".json": true,
		".mjs":  true,
		".svg":  true,
		".wasm": true,
	}
)

// AnswerWithoutWebClient returns 404 immediately so plain HTTP requests never hang.
func AnswerWithoutWebClient(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNotFound)
}

// StaticAssetsOptions configures NewStaticAssetsHandler.
// Supply either FS (embedded assets) or RootDir (filesystem path).
type StaticAssetsOptions struct {
	RootDir string
	FS      fs.FS
}

// NewStaticAssetsHandler serves bundled/configured web client assets with safe
// path normalization, symlink escape protection, MIME types, gzip negotiation,
// and SPA fallback for extensionless client routes.
func NewStaticAssetsHandler(opts StaticAssetsOptions) http.Handler {
	if opts.FS == nil && opts.RootDir == "" {
		return http.HandlerFunc(AnswerWithoutWebClient)
	}
	var resolvedRoot string
	if opts.RootDir != "" {
		abs, err := filepath.Abs(opts.RootDir)
		if err != nil {
			return http.HandlerFunc(AnswerWithoutWebClient)
		}
		if eval, err := filepath.EvalSymlinks(abs); err == nil {
			resolvedRoot = eval
		} else {
			resolvedRoot = abs
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveStaticAsset(w, r, opts.FS, resolvedRoot)
	})
}

func serveStaticAsset(w http.ResponseWriter, r *http.Request, embedded fs.FS, rootDir string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if r.RequestURI != "" {
		if idx := strings.IndexByte(r.RequestURI, '?'); idx >= 0 {
			rawPath = r.RequestURI[:idx]
		} else {
			rawPath = r.RequestURI
		}
	}

	cleanPath, ok := parseStaticPathname(rawPath)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if !isAllowedStaticWebPath(cleanPath) {
		// SPA fallback for extensionless client routes (e.g. /workspace/alpha/pane).
		if path.Ext(cleanPath) == "" {
			cleanPath = "/web-index.html"
		} else {
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}

	relName := strings.TrimPrefix(cleanPath, "/")
	data, err := readStaticAsset(embedded, rootDir, relName)
	if err != nil && cleanPath == "/web-index.html" {
		// Fall back cleanly from web-index.html to index.html when only index.html exists.
		data, err = readStaticAsset(embedded, rootDir, "index.html")
	}
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	ext := strings.ToLower(path.Ext(cleanPath))
	ct := staticWebContentTypes[ext]
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	if strings.HasPrefix(cleanPath, "/assets/") {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		w.Header().Set("Cache-Control", "no-cache")
	}

	compressible := staticWebCompressible[ext] && len(data) >= staticWebCompressMinBytes
	if compressible {
		w.Header().Set("Vary", "Accept-Encoding")
	}
	useGzip := compressible && acceptsGzip(r.Header.Values("Accept-Encoding"))
	if useGzip {
		w.Header().Set("Content-Encoding", "gzip")
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	if !useGzip {
		_, _ = w.Write(data)
		return
	}
	gz := gzip.NewWriter(w)
	_, _ = gz.Write(data)
	_ = gz.Close()
}

func readStaticAsset(embedded fs.FS, rootDir, relName string) ([]byte, error) {
	if embedded != nil {
		return readFromFS(embedded, relName)
	}
	return readFromRootDir(rootDir, relName)
}

func readFromFS(fsys fs.FS, relName string) ([]byte, error) {
	info, err := fs.Stat(fsys, relName)
	if err != nil || info.IsDir() {
		return nil, os.ErrNotExist
	}
	f, err := fsys.Open(relName)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func readFromRootDir(rootDir, relName string) ([]byte, error) {
	candidate := filepath.Join(rootDir, filepath.FromSlash(relName))
	absCandidate, err := filepath.Abs(candidate)
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(rootDir, absCandidate)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return nil, os.ErrNotExist
	}
	resolved, err := filepath.EvalSymlinks(absCandidate)
	if err != nil {
		return nil, err
	}
	relResolved, err := filepath.Rel(rootDir, resolved)
	if err != nil || relResolved == "." || relResolved == ".." || strings.HasPrefix(relResolved, ".."+string(os.PathSeparator)) || filepath.IsAbs(relResolved) {
		return nil, os.ErrNotExist
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.Mode().IsRegular() {
		return nil, os.ErrNotExist
	}
	return os.ReadFile(resolved)
}

func parseStaticPathname(rawURLPath string) (string, bool) {
	if rawURLPath == "" || rawURLPath == "/" || rawURLPath == "/index.html" {
		return "/web-index.html", true
	}
	decoded, err := url.PathUnescape(rawURLPath)
	if err != nil {
		return "", false
	}
	if strings.ContainsRune(decoded, '\x00') || strings.ContainsRune(decoded, '\\') {
		return "", false
	}
	if !strings.HasPrefix(decoded, "/") {
		return "", false
	}
	for _, seg := range strings.Split(decoded, "/") {
		if seg == ".." || seg == "." {
			return "", false
		}
	}
	if path.Clean(decoded) != decoded {
		return "", false
	}
	return mapProxyPrefixedStaticPathname(decoded), true
}

func mapProxyPrefixedStaticPathname(pathname string) string {
	for _, page := range []string{"/web-index.html", "/popout.html", "/space.html"} {
		if pathname == page || strings.HasSuffix(pathname, page) {
			return page
		}
	}
	deepest := -1
	for _, prefix := range staticWebAllowedPrefixes {
		if idx := strings.Index(pathname, prefix); idx > deepest {
			deepest = idx
		}
	}
	if deepest >= 0 {
		return pathname[deepest:]
	}
	return pathname
}

func isAllowedStaticWebPath(pathname string) bool {
	switch pathname {
	case "/web-index.html", "/index.html", "/popout.html", "/space.html":
		return true
	}
	for _, prefix := range staticWebAllowedPrefixes {
		if strings.HasPrefix(pathname, prefix) {
			return true
		}
	}
	return false
}

func acceptsGzip(headers []string) bool {
	accepted := false
	for _, header := range headers {
		for _, item := range strings.Split(strings.ToLower(header), ",") {
			parts := strings.Split(item, ";")
			coding := strings.TrimSpace(parts[0])
			if coding != "gzip" && coding != "x-gzip" {
				continue
			}
			quality := 1.0
			for _, param := range parts[1:] {
				k, v, ok := strings.Cut(param, "=")
				if !ok || strings.TrimSpace(k) != "q" {
					continue
				}
				q, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
				if err != nil || q < 0 || q > 1 {
					quality = 0
					break
				}
				quality = q
			}
			if quality == 0 {
				return false
			}
			accepted = true
		}
	}
	return accepted
}
