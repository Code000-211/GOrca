package shell

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The five upstream custom URL schemes registered by the desktop shell.
const (
	SchemeMedia           = "orca-media"
	SchemePreview         = "orca-preview"
	SchemeJiraImage       = "orca-jira-image"
	SchemePluginImage     = "orca-plugin-image"
	SchemeConnectorAvatar = "orca-connector-avatar"

	JiraImageMaxBytes       = 8 * 1024 * 1024
	ConnectorAvatarMaxBytes = 4 * 1024 * 1024
	MaxAvatarRedirects      = 3
)

var (
	previewGrantIDRE = regexp.MustCompile(`^[0-9a-f]{32}$`)
	jiraUUIDRE       = regexp.MustCompile(`(?i)^/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$`)
	pluginSHA256RE   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	pluginHashRE     = regexp.MustCompile(`^(?:[0-9a-f]{64}|[0-9a-f]{32}|dev)$`)
	pluginSlotRE     = regexp.MustCompile(`^(?:icon|cover|(?:screenshot|editor|new-file)-\d{1,2}|theme-(?:0|[1-9]\d{0,2})(?:-video)?|font-\d-\d)$`)
	avatarB64RE      = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

	jiraAllowedMIMEs = map[string]bool{
		"image/png":                true,
		"image/apng":               true,
		"image/jpeg":               true,
		"image/jpg":                true,
		"image/gif":                true,
		"image/webp":               true,
		"image/bmp":                true,
		"image/avif":               true,
		"image/tiff":               true,
		"image/x-icon":             true,
		"image/vnd.microsoft.icon": true,
	}

	mediaAllowedMIMEs = map[string]string{
		".png":  "image/png",
		".apng": "image/apng",
		".jpg":  "image/jpeg",
		".jpeg": "image/jpeg",
		".gif":  "image/gif",
		".webp": "image/webp",
		".bmp":  "image/bmp",
		".avif": "image/avif",
		".pdf":  "application/pdf",
		".mp4":  "video/mp4",
		".webm": "video/webm",
		".mov":  "video/quicktime",
		".mp3":  "audio/mpeg",
		".wav":  "audio/wav",
		".ogg":  "audio/ogg",
		".flac": "audio/flac",
		".m4a":  "audio/mp4",
	}

	previewContentTypes = map[string]string{
		".html":  "text/html; charset=utf-8",
		".htm":   "text/html; charset=utf-8",
		".css":   "text/css; charset=utf-8",
		".js":    "text/javascript; charset=utf-8",
		".mjs":   "text/javascript; charset=utf-8",
		".json":  "application/json; charset=utf-8",
		".txt":   "text/plain; charset=utf-8",
		".md":    "text/markdown; charset=utf-8",
		".svg":   "image/svg+xml",
		".png":   "image/png",
		".jpg":   "image/jpeg",
		".jpeg":  "image/jpeg",
		".gif":   "image/gif",
		".webp":  "image/webp",
		".woff2": "font/woff2",
		".pdf":   "application/pdf",
		".mp4":   "video/mp4",
		".webm":  "video/webm",
	}

	// Exact upstream connector avatar host allowlist.
	connectorAvatarAllowedHosts = []string{
		".slack-edge.com",
		"avatars.githubusercontent.com",
		"public.linear.app",
	}
)

// MediaGrant binds an opaque token to a single local regular file.
type MediaGrant struct {
	Token    string
	OwnerKey string
	FilePath string
	MIMEType string
}

// PreviewGrant binds a 32-hex grant ID to a sandboxed local directory root.
type PreviewGrant struct {
	GrantID  string
	OwnerKey string
	RootDir  string
}

// AssetBytes carries verified binary asset bytes and their MIME type.
type AssetBytes struct {
	Data      []byte
	MIMEType  string
	Immutable bool
	IsFont    bool
}

// JiraImageReader fetches verified Jira attachment bytes by UUID reference.
type JiraImageReader func(ctx context.Context, reference string) (*AssetBytes, error)

// PluginAssetReader loads verified plugin SHA images, installed assets, or fonts.
type PluginAssetReader interface {
	ReadBySHA(ctx context.Context, sha256 string) (*AssetBytes, error)
	ReadInstalled(ctx context.Context, pluginKey, contentHash, slot string, isFont bool) (*AssetBytes, error)
}

// AvatarFetcher fetches a connector avatar over HTTPS after allowlist & SSRF checks.
type AvatarFetcher func(ctx context.Context, targetURL string) (*AssetBytes, error)

// HostResolver resolves a hostname to IP addresses for SSRF validation.
type HostResolver func(ctx context.Context, host string) ([]netip.Addr, error)

// GrantRegistry stores active orca-media: and orca-preview: grants.
type GrantRegistry struct {
	mu           sync.RWMutex
	mediaGrants  map[string]MediaGrant
	previewGrant map[string]PreviewGrant
}

// NewGrantRegistry returns an empty GrantRegistry.
func NewGrantRegistry() *GrantRegistry {
	return &GrantRegistry{
		mediaGrants:  make(map[string]MediaGrant),
		previewGrant: make(map[string]PreviewGrant),
	}
}

// MintMediaGrant registers a local file grant for orca-media://file/<token>.
func (g *GrantRegistry) MintMediaGrant(grant MediaGrant) error {
	if grant.Token == "" || strings.ContainsAny(grant.Token, `/\`) || strings.Contains(grant.Token, "..") {
		return fmt.Errorf("%w: invalid media grant token", ErrInvalidSchemeURL)
	}
	if !filepath.IsAbs(grant.FilePath) {
		return fmt.Errorf("%w: media grant path must be absolute", ErrInvalidSchemeURL)
	}
	if grant.MIMEType == "" {
		ext := strings.ToLower(filepath.Ext(grant.FilePath))
		mt, ok := mediaAllowedMIMEs[ext]
		if !ok {
			return fmt.Errorf("%w: unsupported media extension %q", ErrInvalidSchemeURL, ext)
		}
		grant.MIMEType = mt
	}
	g.mu.Lock()
	g.mediaGrants[grant.Token] = grant
	g.mu.Unlock()
	return nil
}

// RevokeMediaGrant removes a media grant.
func (g *GrantRegistry) RevokeMediaGrant(token string) {
	g.mu.Lock()
	delete(g.mediaGrants, token)
	g.mu.Unlock()
}

// MintPreviewGrant registers a directory grant for orca-preview://<grantId>/<path>.
func (g *GrantRegistry) MintPreviewGrant(grant PreviewGrant) error {
	if !previewGrantIDRE.MatchString(grant.GrantID) {
		return fmt.Errorf("%w: preview grantId must be 32 lowercase hex chars", ErrInvalidSchemeURL)
	}
	abs, err := filepath.Abs(grant.RootDir)
	if err != nil {
		return fmt.Errorf("%w: invalid preview root: %v", ErrInvalidSchemeURL, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return fmt.Errorf("%w: preview root unreadable: %v", ErrInvalidSchemeURL, err)
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%w: preview root must be a directory", ErrInvalidSchemeURL)
	}
	grant.RootDir = resolved
	g.mu.Lock()
	g.previewGrant[grant.GrantID] = grant
	g.mu.Unlock()
	return nil
}

// RevokePreviewGrant removes a preview grant.
func (g *GrantRegistry) RevokePreviewGrant(grantID string) {
	g.mu.Lock()
	delete(g.previewGrant, grantID)
	g.mu.Unlock()
}

// RevokeOwnerGrants removes all media and preview grants owned by ownerKey.
func (g *GrantRegistry) RevokeOwnerGrants(ownerKey string) {
	if ownerKey == "" {
		return
	}
	g.mu.Lock()
	for k, v := range g.mediaGrants {
		if v.OwnerKey == ownerKey {
			delete(g.mediaGrants, k)
		}
	}
	for k, v := range g.previewGrant {
		if v.OwnerKey == ownerKey {
			delete(g.previewGrant, k)
		}
	}
	g.mu.Unlock()
}

func (g *GrantRegistry) getMedia(token string) (MediaGrant, bool) {
	g.mu.RLock()
	v, ok := g.mediaGrants[token]
	g.mu.RUnlock()
	return v, ok
}

func (g *GrantRegistry) getPreview(grantID string) (PreviewGrant, bool) {
	g.mu.RLock()
	v, ok := g.previewGrant[grantID]
	g.mu.RUnlock()
	return v, ok
}

// SchemeHandlerOptions configures SchemeHandler.
type SchemeHandlerOptions struct {
	Grants        *GrantRegistry
	JiraReader    JiraImageReader
	PluginReader  PluginAssetReader
	AvatarFetcher AvatarFetcher
	HostResolver  HostResolver
	HTTPClient    *http.Client
}

// SchemeHandler serves all 5 Orca custom URL schemes with strict path-traversal,
// symlink-escape, MIME, SSRF, and RFC 7233 byte-range guards.
//
// It accepts both direct custom-scheme requests (orca-media://file/<tok>) and
// Wails AssetServer proxy requests (/__orca_scheme/orca-media/file/<tok>).
type SchemeHandler struct {
	grants        *GrantRegistry
	jiraReader    JiraImageReader
	pluginReader  PluginAssetReader
	avatarFetcher AvatarFetcher
	resolver      HostResolver
	httpClient    *http.Client
}

// NewSchemeHandler constructs a SchemeHandler with safe defaults.
func NewSchemeHandler(opts SchemeHandlerOptions) *SchemeHandler {
	grants := opts.Grants
	if grants == nil {
		grants = NewGrantRegistry()
	}
	resolver := opts.HostResolver
	if resolver == nil {
		resolver = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &SchemeHandler{
		grants:        grants,
		jiraReader:    opts.JiraReader,
		pluginReader:  opts.PluginReader,
		avatarFetcher: opts.AvatarFetcher,
		resolver:      resolver,
		httpClient:    client,
	}
}

// Grants returns the handler's GrantRegistry.
func (h *SchemeHandler) Grants() *GrantRegistry {
	return h.grants
}

// IsSchemeRequest reports whether r targets one of the 5 custom URL schemes,
// either via its URL scheme or via the /__orca_scheme/<scheme>/... AssetServer prefix.
func IsSchemeRequest(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	if isKnownScheme(strings.ToLower(r.URL.Scheme)) {
		return true
	}
	return strings.HasPrefix(r.URL.Path, DefaultSchemeBase+"/")
}

func isKnownScheme(scheme string) bool {
	switch scheme {
	case SchemeMedia, SchemePreview, SchemeJiraImage, SchemePluginImage, SchemeConnectorAvatar:
		return true
	default:
		return false
	}
}

// ServeHTTP dispatches the request to the appropriate custom URL scheme handler.
func (h *SchemeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	scheme, host, rawPath, ok := parseIncomingSchemeRequest(r)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	switch scheme {
	case SchemeMedia:
		h.serveMedia(w, r, host, rawPath)
	case SchemePreview:
		h.servePreview(w, r, host, rawPath)
	case SchemeJiraImage:
		h.serveJiraImage(w, r, host, rawPath)
	case SchemePluginImage:
		h.servePluginImage(w, r, host, rawPath)
	case SchemeConnectorAvatar:
		h.serveConnectorAvatar(w, r, host, rawPath)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func parseIncomingSchemeRequest(r *http.Request) (scheme, host, rawPath string, ok bool) {
	if r.URL == nil {
		return "", "", "", false
	}
	if s := strings.ToLower(r.URL.Scheme); isKnownScheme(s) {
		rp := r.URL.RawPath
		if rp == "" {
			rp = r.URL.Path
		}
		return s, r.URL.Host, rp, true
	}
	raw := r.URL.RawPath
	if raw == "" {
		raw = r.URL.Path
	}
	prefix := DefaultSchemeBase + "/"
	if !strings.HasPrefix(raw, prefix) {
		return "", "", "", false
	}
	rest := strings.TrimPrefix(raw, prefix)
	schemePart, afterScheme, hasSlash := strings.Cut(rest, "/")
	scheme = strings.ToLower(schemePart)
	if !hasSlash || !isKnownScheme(scheme) {
		return "", "", "", false
	}
	hostPart, pathPart, hasPath := strings.Cut(afterScheme, "/")
	if hostPart == "" {
		return "", "", "", false
	}
	if !hasPath {
		return scheme, hostPart, "/", true
	}
	return scheme, hostPart, "/" + pathPart, true
}

func (h *SchemeHandler) serveMedia(w http.ResponseWriter, r *http.Request, host, rawPath string) {
	if host != "file" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	token, ok := decodeSafeSingleSegment(strings.TrimPrefix(rawPath, "/"))
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	grant, found := h.grants.getMedia(token)
	if !found {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	resolved, err := filepath.EvalSymlinks(grant.FilePath)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.Mode().IsRegular() {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	f, err := os.Open(resolved)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	defer f.Close()

	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	serveRangeContent(w, r, grant.MIMEType, info.Size(), f)
}

func (h *SchemeHandler) servePreview(w http.ResponseWriter, r *http.Request, host, rawPath string) {
	if !previewGrantIDRE.MatchString(host) {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	grant, found := h.grants.getPreview(host)
	if !found {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	segments, ok := decodeSafeSegments(rawPath)
	if !ok || len(segments) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	resolved, err := resolveSafeChild(grant.RootDir, segments)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			w.WriteHeader(http.StatusNotFound)
		} else {
			w.WriteHeader(http.StatusForbidden)
		}
		return
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.Mode().IsRegular() {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	f, err := os.Open(resolved)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	defer f.Close()

	ext := strings.ToLower(filepath.Ext(resolved))
	ct := previewContentTypes[ext]
	if ct == "" {
		ct = mime.TypeByExtension(ext)
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	if ext == ".html" || ext == ".htm" || ext == ".svg" {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; sandbox")
	}
	serveRangeContent(w, r, ct, info.Size(), f)
}

func (h *SchemeHandler) serveJiraImage(w http.ResponseWriter, r *http.Request, host, rawPath string) {
	if host != "attachment" || h.jiraReader == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	m := jiraUUIDRE.FindStringSubmatch(rawPath)
	if m == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	asset, err := h.jiraReader(r.Context(), m[1])
	if err != nil || asset == nil || len(asset.Data) > JiraImageMaxBytes || !jiraAllowedMIMEs[asset.MIMEType] {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	writeAssetBytes(w, r, asset, "no-store", false)
}

func (h *SchemeHandler) servePluginImage(w http.ResponseWriter, r *http.Request, host, rawPath string) {
	if h.pluginReader == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	segments, ok := decodeSafeSegments(rawPath)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var (
		asset  *AssetBytes
		err    error
		isDev  bool
		isFont bool
	)
	switch host {
	case "sha":
		if len(segments) != 1 || !pluginSHA256RE.MatchString(segments[0]) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		asset, err = h.pluginReader.ReadBySHA(r.Context(), segments[0])
	case "installed":
		if len(segments) != 3 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		pluginKey, contentHash, slot := segments[0], segments[1], segments[2]
		if pluginKey == "" || !pluginHashRE.MatchString(contentHash) || !pluginSlotRE.MatchString(slot) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		isDev = contentHash == "dev"
		isFont = strings.HasPrefix(slot, "font-")
		asset, err = h.pluginReader.ReadInstalled(r.Context(), pluginKey, contentHash, slot, isFont)
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if err != nil || asset == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if strings.HasPrefix(asset.MIMEType, "video/") {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if isDev {
			w.Header().Set("Cache-Control", "no-store")
		} else {
			w.Header().Set("Cache-Control", "private, max-age=31536000, immutable")
		}
		serveRangeContent(w, r, asset.MIMEType, int64(len(asset.Data)), bytes.NewReader(asset.Data))
		return
	}
	cacheControl := "private, max-age=31536000, immutable"
	if isDev {
		cacheControl = "no-store"
	}
	writeAssetBytes(w, r, asset, cacheControl, isFont || asset.IsFont)
}

func (h *SchemeHandler) serveConnectorAvatar(w http.ResponseWriter, r *http.Request, host, rawPath string) {
	if host != "image" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	encoded := strings.TrimPrefix(rawPath, "/")
	if encoded == "" || !avatarB64RE.MatchString(encoded) {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	decoded, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	targetURL := string(decoded)
	if _, err := ValidateConnectorAvatarURL(r.Context(), targetURL, h.resolver); err != nil {
		if errors.Is(err, ErrSSRFBlocked) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		return
	}

	var asset *AssetBytes
	if h.avatarFetcher != nil {
		asset, err = h.avatarFetcher(r.Context(), targetURL)
	} else {
		asset, err = h.fetchAvatarSafe(r.Context(), targetURL)
	}
	if err != nil {
		if errors.Is(err, ErrSSRFBlocked) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if asset == nil || len(asset.Data) > ConnectorAvatarMaxBytes || !jiraAllowedMIMEs[asset.MIMEType] {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	writeAssetBytes(w, r, asset, "private, max-age=86400", false)
}

func (h *SchemeHandler) fetchAvatarSafe(ctx context.Context, rawURL string) (*AssetBytes, error) {
	current := rawURL
	for redirects := 0; redirects <= MaxAvatarRedirects; redirects++ {
		if _, err := ValidateConnectorAvatarURL(ctx, current, h.resolver); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, current, nil)
		if err != nil {
			return nil, err
		}
		resp, err := h.httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			loc := resp.Header.Get("Location")
			_ = resp.Body.Close()
			if loc == "" || redirects == MaxAvatarRedirects {
				return nil, ErrSSRFBlocked
			}
			base, err := url.Parse(current)
			if err != nil {
				return nil, ErrSSRFBlocked
			}
			next, err := base.Parse(loc)
			if err != nil {
				return nil, ErrSSRFBlocked
			}
			current = next.String()
			continue
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("avatar upstream status %d", resp.StatusCode)
		}
		ct := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
		if !jiraAllowedMIMEs[ct] {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("disallowed avatar mime %q", ct)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, ConnectorAvatarMaxBytes+1))
		_ = resp.Body.Close()
		if err != nil || len(data) > ConnectorAvatarMaxBytes {
			return nil, fmt.Errorf("avatar body invalid or oversized")
		}
		return &AssetBytes{Data: data, MIMEType: ct}, nil
	}
	return nil, ErrSSRFBlocked
}

// ValidateConnectorAvatarURL enforces upstream host allowlisting plus SSRF
// defenses (HTTPS only, no userinfo, no custom port, no private/loopback/link-local IPs).
func ValidateConnectorAvatarURL(ctx context.Context, rawURL string, resolver HostResolver) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed url", ErrSSRFBlocked)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return nil, fmt.Errorf("%w: avatar must use https", ErrSSRFBlocked)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: avatar url must not include userinfo", ErrSSRFBlocked)
	}
	if u.Port() != "" {
		return nil, fmt.Errorf("%w: avatar url must not include custom port", ErrSSRFBlocked)
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" {
		return nil, fmt.Errorf("%w: empty avatar host", ErrSSRFBlocked)
	}
	allowed := false
	for _, pattern := range connectorAvatarAllowedHosts {
		if strings.HasPrefix(pattern, ".") {
			if strings.HasSuffix(host, pattern) && len(host) > len(pattern) {
				allowed = true
				break
			}
		} else if host == pattern {
			allowed = true
			break
		}
	}
	if !allowed {
		return nil, fmt.Errorf("%w: host %q not in avatar allowlist", ErrSSRFBlocked, host)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if isBlockedIP(addr) {
			return nil, fmt.Errorf("%w: blocked ip %s", ErrSSRFBlocked, addr)
		}
		return u, nil
	}
	if resolver != nil {
		addrs, err := resolver(ctx, host)
		if err != nil || len(addrs) == 0 {
			return nil, fmt.Errorf("%w: host %q resolution failed", ErrSSRFBlocked, host)
		}
		for _, addr := range addrs {
			if isBlockedIP(addr) {
				return nil, fmt.Errorf("%w: host %q resolved to blocked ip %s", ErrSSRFBlocked, host, addr)
			}
		}
	}
	return u, nil
}

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

func isBlockedIP(addr netip.Addr) bool {
	addr = addr.Unmap()
	return addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() ||
		cgnatPrefix.Contains(addr)
}

// ValidateExternalURL enforces an explicit safe-scheme allowlist (http, https, mailto)
// before handing URLs to the native OS browser opener.
func ValidateExternalURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" {
		return nil, fmt.Errorf("%w: %q", ErrExternalURLBlocked, raw)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		if u.Host == "" {
			return nil, fmt.Errorf("%w: missing host", ErrExternalURLBlocked)
		}
		return u, nil
	case "mailto":
		return u, nil
	default:
		return nil, fmt.Errorf("%w: scheme %q", ErrExternalURLBlocked, u.Scheme)
	}
}

func writeAssetBytes(w http.ResponseWriter, r *http.Request, asset *AssetBytes, cacheControl string, allowCORS bool) {
	w.Header().Set("Content-Type", asset.MIMEType)
	w.Header().Set("Content-Length", strconv.Itoa(len(asset.Data)))
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if allowCORS {
		w.Header().Set("Access-Control-Allow-Origin", "*")
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(asset.Data)
}

func decodeSafeSingleSegment(raw string) (string, bool) {
	if raw == "" || strings.ContainsRune(raw, '/') {
		return "", false
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil || decoded == "" || decoded == "." || decoded == ".." {
		return "", false
	}
	if strings.ContainsAny(decoded, "/\\\x00") {
		return "", false
	}
	return decoded, true
}

func decodeSafeSegments(rawPath string) ([]string, bool) {
	trimmed := strings.TrimPrefix(rawPath, "/")
	if trimmed == "" {
		return nil, false
	}
	parts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			return nil, false
		}
		decoded, err := url.PathUnescape(p)
		if err != nil || decoded == "" || decoded == "." || decoded == ".." {
			return nil, false
		}
		if strings.ContainsAny(decoded, "/\\\x00") {
			return nil, false
		}
		out = append(out, decoded)
	}
	return out, true
}

func resolveSafeChild(rootDir string, segments []string) (string, error) {
	candidate := filepath.Join(append([]string{rootDir}, segments...)...)
	absCandidate, err := filepath.Abs(candidate)
	if err != nil {
		return "", ErrInvalidSchemeURL
	}
	rel, err := filepath.Rel(rootDir, absCandidate)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return "", ErrInvalidSchemeURL
	}
	resolved, err := filepath.EvalSymlinks(absCandidate)
	if err != nil {
		return "", err
	}
	relResolved, err := filepath.Rel(rootDir, resolved)
	if err != nil || relResolved == "." || relResolved == ".." || strings.HasPrefix(relResolved, ".."+string(os.PathSeparator)) || filepath.IsAbs(relResolved) {
		return "", ErrInvalidSchemeURL
	}
	return resolved, nil
}

// serveRangeContent implements RFC 7233 single-range byte serving (200 / 206 / 416)
// for GET and HEAD requests.
func serveRangeContent(w http.ResponseWriter, r *http.Request, contentType string, size int64, rs io.ReadSeeker) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Accept-Ranges", "bytes")

	rangeHeader := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHeader == "" {
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = rs.Seek(0, io.SeekStart)
		_, _ = io.Copy(w, rs)
		return
	}

	start, end, ok := parseSingleByteRange(rangeHeader, size)
	if !ok {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	length := end - start + 1
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.WriteHeader(http.StatusPartialContent)
	if r.Method == http.MethodHead {
		return
	}
	if _, err := rs.Seek(start, io.SeekStart); err != nil {
		return
	}
	_, _ = io.CopyN(w, rs, length)
}

func parseSingleByteRange(header string, size int64) (start, end int64, ok bool) {
	if size <= 0 || !strings.HasPrefix(header, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(header, "bytes="))
	// Reject multi-range specs cleanly with 416.
	if strings.Contains(spec, ",") {
		return 0, 0, false
	}
	startStr, endStr, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)
	if startStr == "" && endStr == "" {
		return 0, 0, false
	}
	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= size {
			return 0, size - 1, true
		}
		return size - suffix, size - 1, true
	}
	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false
	}
	if endStr == "" {
		return s, size - 1, true
	}
	e, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	if e >= size {
		e = size - 1
	}
	return s, e, true
}
