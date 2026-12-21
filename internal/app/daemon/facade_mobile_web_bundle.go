package daemon

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

// Upstream mobile-web-bundle contract constants matching:
//   - upstream/src/shared/mobile-web-bundle/manifest-contract.ts
//   - upstream/src/shared/mobile-web-bundle/bundle-rpc-contract.ts
//   - upstream/src/shared/mobile-web-bundle/locale-catalog-contract.ts
//   - upstream/src/main/runtime/rpc/methods/mobile-delivery/mobile-web-bundle.ts
const (
	mobileWebBundleSchemaVersion = 1
	mobileWebBundleEntrypoint    = "index.html"
	mobileWebBundleManifestFile  = "manifest.json"
	mobileWebBundleChunkBytes    = 48 * 1024
	mobileWebBundleRangeBytes    = 48 * 1024
	mobileWebBundleMaxAssets     = 256
	mobileWebBundleMaxTotalBytes = 32 * 1024 * 1024
	mobileWebBundleMaxAssetBytes = 10 * 1024 * 1024
	mobileWebBundleMaxCatalogs   = 32

	errCodeMobileWebBundleUnavailable   = "mobile_web_bundle_unavailable"
	errCodeMobileWebBundleBuildChanged  = "mobile_web_bundle_build_changed"
	errCodeMobileWebBundleAssetUnknown  = "mobile_web_bundle_asset_unknown"
	errCodeMobileWebBundleAssetChanged  = "mobile_web_bundle_asset_changed"
	errCodeMobileWebBundleOffsetInvalid = "mobile_web_bundle_offset_invalid"
)

var (
	mobileWebBundleSHA256Re    = regexp.MustCompile(`^[a-f0-9]{64}$`)
	mobileWebBundleAssetPathRe = regexp.MustCompile(`^[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*$`)
	mobileWebBundleWinResRe    = regexp.MustCompile(`(?i)^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\..*)?$`)
)

type mobileWebBundleAsset struct {
	Path             string `json:"path"`
	SHA256           string `json:"sha256"`
	ByteLength       int64  `json:"byteLength"`
	ContentType      string `json:"contentType"`
	BrotliByteLength *int64 `json:"brotliByteLength,omitempty"`
	Kind             string `json:"kind,omitempty"`
}

type mobileWebBundleCatalog struct {
	Locale     string `json:"locale"`
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	ByteLength int64  `json:"byteLength"`
}

type mobileWebBundleManifest struct {
	SchemaVersion                       int                      `json:"schemaVersion"`
	BuildID                             string                   `json:"buildId"`
	DesktopVersion                      string                   `json:"desktopVersion"`
	MinCompatibleRuntimeProtocolVersion int                      `json:"minCompatibleRuntimeProtocolVersion"`
	RuntimeProtocolVersion              int                      `json:"runtimeProtocolVersion"`
	PageVersion                         *int                     `json:"pageVersion,omitempty"`
	Entrypoint                          string                   `json:"entrypoint"`
	TotalBytes                          int64                    `json:"totalBytes"`
	Assets                              []mobileWebBundleAsset   `json:"assets"`
	Catalogs                            []mobileWebBundleCatalog `json:"catalogs,omitempty"`
}

type loadedMobileWebBundle struct {
	root        string
	rawManifest json.RawMessage
	manifest    mobileWebBundleManifest
	assetsByKey map[string]mobileWebBundleAsset
	catalogsByL map[string]mobileWebBundleCatalog
}

type mobileWebBundleStore struct {
	mu           sync.Mutex
	cachedRoot   string
	cachedRaw    []byte
	cachedBundle *loadedMobileWebBundle
	verdicts     map[string]bool
}

func newMobileWebBundleStore() *mobileWebBundleStore {
	return &mobileWebBundleStore{
		verdicts: make(map[string]bool),
	}
}

func mobileWebBundleErr(code string) error {
	return contracts.NewCodedError("invalid_params", code, nil, contracts.ErrInvalidParams)
}

func isPortableBundleAssetPath(p string) bool {
	if p == "" || len(p) > 255 || !mobileWebBundleAssetPathRe.MatchString(p) {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "." || seg == ".." || strings.HasSuffix(seg, ".") || mobileWebBundleWinResRe.MatchString(seg) {
			return false
		}
	}
	return true
}

// computeMobileWebBundleID mirrors upstream computeMobileWebBundleId in manifest-contract.ts:
// canonical path-sorted JSON array of {path, sha256, byteLength, contentType} hashed with SHA-256.
func computeMobileWebBundleID(assets []mobileWebBundleAsset) (string, error) {
	type hashedAsset struct {
		Path        string `json:"path"`
		SHA256      string `json:"sha256"`
		ByteLength  int64  `json:"byteLength"`
		ContentType string `json:"contentType"`
	}
	sorted := make([]hashedAsset, len(assets))
	for i, a := range assets {
		sorted[i] = hashedAsset{
			Path:        a.Path,
			SHA256:      a.SHA256,
			ByteLength:  a.ByteLength,
			ContentType: a.ContentType,
		}
	}
	slices.SortFunc(sorted, func(a, b hashedAsset) int {
		if a.Path < b.Path {
			return -1
		}
		if a.Path > b.Path {
			return 1
		}
		return 0
	})
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(sorted); err != nil {
		return "", err
	}
	// json.Encoder.Encode appends a trailing newline; strip it to match JSON.stringify.
	payload := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func parseMobileWebBundleManifest(root string, raw []byte) (*loadedMobileWebBundle, error) {
	var m mobileWebBundleManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m.SchemaVersion != mobileWebBundleSchemaVersion {
		return nil, errors.New("unsupported schemaVersion")
	}
	if !mobileWebBundleSHA256Re.MatchString(m.BuildID) {
		return nil, errors.New("invalid buildId")
	}
	if m.Entrypoint != mobileWebBundleEntrypoint {
		return nil, errors.New("invalid entrypoint")
	}
	if m.MinCompatibleRuntimeProtocolVersion < 0 || m.MinCompatibleRuntimeProtocolVersion > m.RuntimeProtocolVersion {
		return nil, errors.New("invalid protocol window")
	}
	if len(m.Assets) == 0 || len(m.Assets) > mobileWebBundleMaxAssets {
		return nil, errors.New("invalid asset count")
	}
	if len(m.Catalogs) > mobileWebBundleMaxCatalogs {
		return nil, errors.New("too many catalogs")
	}

	assetsByKey := make(map[string]mobileWebBundleAsset, len(m.Assets))
	foldedPaths := make(map[string]struct{}, len(m.Assets))
	var summedBytes int64
	prevPath := ""
	hasEntrypoint := false
	for i, a := range m.Assets {
		if !isPortableBundleAssetPath(a.Path) || !mobileWebBundleSHA256Re.MatchString(a.SHA256) {
			return nil, errors.New("invalid asset entry")
		}
		if a.ByteLength < 0 || a.ByteLength > mobileWebBundleMaxAssetBytes {
			return nil, errors.New("asset exceeds byte limit")
		}
		if a.BrotliByteLength != nil && (*a.BrotliByteLength < 0 || *a.BrotliByteLength > mobileWebBundleMaxAssetBytes) {
			return nil, errors.New("brotli asset exceeds byte limit")
		}
		if i > 0 && a.Path <= prevPath {
			return nil, errors.New("assets must be sorted and unique")
		}
		folded := strings.ToLower(a.Path)
		if _, dup := foldedPaths[folded]; dup {
			return nil, errors.New("case-folded asset collision")
		}
		foldedPaths[folded] = struct{}{}
		prevPath = a.Path
		summedBytes += a.ByteLength
		if a.Path == m.Entrypoint {
			hasEntrypoint = true
		}
		assetsByKey[a.Path] = a
	}
	if summedBytes != m.TotalBytes || m.TotalBytes > mobileWebBundleMaxTotalBytes {
		return nil, errors.New("invalid totalBytes")
	}
	if !hasEntrypoint {
		return nil, errors.New("missing entrypoint asset")
	}

	computedID, err := computeMobileWebBundleID(m.Assets)
	if err != nil || computedID != m.BuildID {
		return nil, errors.New("buildId mismatch")
	}

	catalogsByL := make(map[string]mobileWebBundleCatalog, len(m.Catalogs))
	for _, c := range m.Catalogs {
		if c.Locale == "" || !isPortableBundleAssetPath(c.Path) || !mobileWebBundleSHA256Re.MatchString(c.SHA256) {
			return nil, errors.New("invalid catalog entry")
		}
		if _, dup := catalogsByL[c.Locale]; dup {
			return nil, errors.New("duplicate catalog locale")
		}
		catalogsByL[c.Locale] = c
	}

	// Preserve raw JSON object verbatim (compacted) so optional fields like routes/grants
	// survive unchanged when returned to Orca Mobile.
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, raw); err != nil {
		return nil, err
	}

	return &loadedMobileWebBundle{
		root:        root,
		rawManifest: json.RawMessage(compacted.Bytes()),
		manifest:    m,
		assetsByKey: assetsByKey,
		catalogsByL: catalogsByL,
	}, nil
}

func (d *Daemon) candidateMobileWebBundleRoots() []string {
	var roots []string
	add := func(dir string) {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			return
		}
		clean := filepath.Clean(dir)
		if !slices.Contains(roots, clean) {
			roots = append(roots, clean)
		}
	}
	if d.cfg.MobileWebRoot != "" {
		add(d.cfg.MobileWebRoot)
	}
	if webRoot := strings.TrimSpace(d.cfg.WebRoot); webRoot != "" {
		cleanWeb := filepath.Clean(webRoot)
		// Sibling out/mobile-web next to out/web (standard upstream build layout).
		add(filepath.Join(filepath.Dir(cleanWeb), "mobile-web"))
		add(filepath.Join(cleanWeb, "mobile-web"))
		// Allow tests pointing WebRoot directly at a bundle directory with manifest.json.
		add(cleanWeb)
	}
	return roots
}

func (d *Daemon) loadMobileWebBundle() *loadedMobileWebBundle {
	if d.mobileWebBundle == nil {
		return nil
	}
	for _, root := range d.candidateMobileWebBundleRoots() {
		raw, err := os.ReadFile(filepath.Join(root, mobileWebBundleManifestFile))
		if err != nil {
			continue
		}
		d.mobileWebBundle.mu.Lock()
		if d.mobileWebBundle.cachedRoot == root && bytes.Equal(d.mobileWebBundle.cachedRaw, raw) {
			bundle := d.mobileWebBundle.cachedBundle
			d.mobileWebBundle.mu.Unlock()
			if bundle != nil {
				return bundle
			}
			continue
		}
		d.mobileWebBundle.mu.Unlock()

		bundle, parseErr := parseMobileWebBundleManifest(root, raw)
		d.mobileWebBundle.mu.Lock()
		d.mobileWebBundle.cachedRoot = root
		d.mobileWebBundle.cachedRaw = slices.Clone(raw)
		if parseErr != nil {
			d.mobileWebBundle.cachedBundle = nil
			d.mobileWebBundle.mu.Unlock()
			continue
		}
		d.mobileWebBundle.cachedBundle = bundle
		d.mobileWebBundle.mu.Unlock()
		return bundle
	}
	return nil
}

func (d *Daemon) hasValidMobileWebBundle() bool {
	return d.loadMobileWebBundle() != nil
}

func (d *Daemon) verifyBundleAssetSHA256(bundle *loadedMobileWebBundle, asset mobileWebBundleAsset) bool {
	key := bundle.manifest.BuildID + " " + asset.Path
	d.mobileWebBundle.mu.Lock()
	if ok, exists := d.mobileWebBundle.verdicts[key]; exists && ok {
		d.mobileWebBundle.mu.Unlock()
		return true
	}
	d.mobileWebBundle.mu.Unlock()

	f, err := os.Open(filepath.Join(bundle.root, filepath.FromSlash(asset.Path)))
	if err != nil {
		return false
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	matches := hex.EncodeToString(h.Sum(nil)) == asset.SHA256
	if matches {
		d.mobileWebBundle.mu.Lock()
		d.mobileWebBundle.verdicts[key] = true
		d.mobileWebBundle.mu.Unlock()
	}
	return matches
}

func readBundleFileWindow(root, relPath string, totalBytes, offset, windowBytes int64) ([]byte, error) {
	wanted := totalBytes - offset
	if wanted < 0 {
		wanted = 0
	}
	if wanted > windowBytes {
		wanted = windowBytes
	}
	if wanted == 0 {
		return []byte{}, nil
	}
	f, err := os.Open(filepath.Join(root, filepath.FromSlash(relPath)))
	if err != nil {
		return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
	}
	defer f.Close()

	buf := make([]byte, wanted)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
	}
	if int64(n) != wanted {
		return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
	}
	return buf, nil
}

func encodeMobileWebBundleRangeWindow(raw []byte) (string, []byte) {
	if len(raw) == 0 {
		return "identity", raw
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, 6)
	if err != nil {
		return "identity", raw
	}
	if _, err := zw.Write(raw); err != nil {
		_ = zw.Close()
		return "identity", raw
	}
	if err := zw.Close(); err != nil {
		return "identity", raw
	}
	if buf.Len() < len(raw) {
		return "gzip", buf.Bytes()
	}
	return "identity", raw
}

type mobileWebBundleWindowParams struct {
	BuildID string `json:"buildId"`
	Path    string `json:"path"`
	Offset  int64  `json:"offset"`
}

func (d *Daemon) readVerifiedBundleWindow(
	params json.RawMessage,
	windowBytes int64,
	useBrotli bool,
) (mobileWebBundleAsset, string, int64, []byte, bool, error) {
	var p mobileWebBundleWindowParams
	if err := decodeParams(params, &p); err != nil {
		return mobileWebBundleAsset{}, "", 0, nil, false, err
	}
	bundle := d.loadMobileWebBundle()
	if bundle == nil {
		return mobileWebBundleAsset{}, "", 0, nil, false, mobileWebBundleErr(errCodeMobileWebBundleUnavailable)
	}
	if p.BuildID != bundle.manifest.BuildID {
		return mobileWebBundleAsset{}, "", 0, nil, false, mobileWebBundleErr(errCodeMobileWebBundleBuildChanged)
	}
	asset, ok := bundle.assetsByKey[p.Path]
	if !ok {
		return mobileWebBundleAsset{}, "", 0, nil, false, mobileWebBundleErr(errCodeMobileWebBundleAssetUnknown)
	}

	sourcePath := asset.Path
	sourceLen := asset.ByteLength
	if useBrotli {
		if asset.BrotliByteLength == nil {
			return mobileWebBundleAsset{}, "", 0, nil, false, mobileWebBundleErr(errCodeMobileWebBundleAssetUnknown)
		}
		sourcePath = asset.Path + ".br"
		sourceLen = *asset.BrotliByteLength
	}

	if p.Offset < 0 || p.Offset%windowBytes != 0 || (p.Offset > 0 && p.Offset >= sourceLen) {
		return mobileWebBundleAsset{}, "", 0, nil, false, mobileWebBundleErr(errCodeMobileWebBundleOffsetInvalid)
	}
	if !d.verifyBundleAssetSHA256(bundle, asset) {
		return mobileWebBundleAsset{}, "", 0, nil, false, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
	}
	data, err := readBundleFileWindow(bundle.root, sourcePath, sourceLen, p.Offset, windowBytes)
	if err != nil {
		return mobileWebBundleAsset{}, "", 0, nil, false, err
	}
	eof := p.Offset+int64(len(data)) >= sourceLen
	return asset, bundle.manifest.BuildID, p.Offset, data, eof, nil
}

func (d *Daemon) registerMobileWebBundleRPCs(r *rpc.Router) {
	r.Register("mobileWeb.bundle.manifest", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		bundle := d.loadMobileWebBundle()
		if bundle == nil {
			return nil, mobileWebBundleErr(errCodeMobileWebBundleUnavailable)
		}
		return map[string]any{
			"manifest":   bundle.rawManifest,
			"chunkBytes": mobileWebBundleChunkBytes,
			"rangeBytes": mobileWebBundleRangeBytes,
		}, nil
	})

	r.Register("mobileWeb.bundle.chunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		asset, buildID, offset, data, eof, err := d.readVerifiedBundleWindow(params, mobileWebBundleChunkBytes, false)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"buildId":         buildID,
			"path":            asset.Path,
			"offset":          offset,
			"assetByteLength": asset.ByteLength,
			"sha256":          asset.SHA256,
			"eof":             eof,
			"dataBase64":      base64.StdEncoding.EncodeToString(data),
		}, nil
	})

	r.Register("mobileWeb.bundle.range", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		asset, buildID, offset, data, eof, err := d.readVerifiedBundleWindow(params, mobileWebBundleRangeBytes, false)
		if err != nil {
			return nil, err
		}
		encoding, encoded := encodeMobileWebBundleRangeWindow(data)
		return map[string]any{
			"buildId":         buildID,
			"path":            asset.Path,
			"offset":          offset,
			"assetByteLength": asset.ByteLength,
			"sha256":          asset.SHA256,
			"eof":             eof,
			"encoding":        encoding,
			"dataBase64":      base64.StdEncoding.EncodeToString(encoded),
		}, nil
	})

	r.Register("mobileWeb.bundle.brotliRange", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		asset, buildID, offset, data, eof, err := d.readVerifiedBundleWindow(params, mobileWebBundleRangeBytes, true)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"buildId":         buildID,
			"path":            asset.Path,
			"offset":          offset,
			"assetByteLength": asset.ByteLength,
			"sha256":          asset.SHA256,
			"eof":             eof,
			"dataBase64":      base64.StdEncoding.EncodeToString(data),
		}, nil
	})

	r.Register("mobileWeb.bundle.localeCatalog", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Locale      string `json:"locale"`
			KnownSHA256 string `json:"knownSha256"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		bundle := d.loadMobileWebBundle()
		if bundle == nil {
			return nil, mobileWebBundleErr(errCodeMobileWebBundleUnavailable)
		}
		entry, ok := bundle.catalogsByL[p.Locale]
		if !ok {
			return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetUnknown)
		}
		if p.KnownSHA256 != "" && p.KnownSHA256 == entry.SHA256 {
			return map[string]any{
				"locale":  entry.Locale,
				"sha256":  entry.SHA256,
				"catalog": nil,
			}, nil
		}
		raw, err := os.ReadFile(filepath.Join(bundle.root, filepath.FromSlash(entry.Path)))
		if err != nil {
			return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != entry.SHA256 {
			return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
		}
		var catalog map[string]any
		if err := json.Unmarshal(raw, &catalog); err != nil || catalog == nil {
			return nil, mobileWebBundleErr(errCodeMobileWebBundleAssetChanged)
		}
		return map[string]any{
			"locale":  entry.Locale,
			"sha256":  entry.SHA256,
			"catalog": catalog,
		}, nil
	})
}
