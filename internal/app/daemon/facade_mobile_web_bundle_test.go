package daemon

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func sha256HexBytes(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func writeTestMobileWebBundle(t *testing.T, root string) string {
	t.Helper()
	indexBytes := []byte("<html>orca-mobile</html>")
	appBytes := []byte(strings.Repeat("console.log('orca-mobile');\n", 10))
	appBrBytes := []byte("fake-br-bytes")
	enCatalogBytes := []byte(`{"hello":"world"}`)

	if err := os.MkdirAll(filepath.Join(root, "catalogs"), 0o700); err != nil {
		t.Fatalf("mkdir catalogs: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "index.html"), indexBytes, 0o600); err != nil {
		t.Fatalf("write index.html: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "app.js"), appBytes, 0o600); err != nil {
		t.Fatalf("write app.js: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "app.js.br"), appBrBytes, 0o600); err != nil {
		t.Fatalf("write app.js.br: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "catalogs", "en.json"), enCatalogBytes, 0o600); err != nil {
		t.Fatalf("write en.json: %v", err)
	}

	brLen := int64(len(appBrBytes))
	assets := []mobileWebBundleAsset{
		{
			Path:             "app.js",
			SHA256:           sha256HexBytes(appBytes),
			ByteLength:       int64(len(appBytes)),
			ContentType:      "text/javascript; charset=utf-8",
			BrotliByteLength: &brLen,
		},
		{
			Path:        "index.html",
			SHA256:      sha256HexBytes(indexBytes),
			ByteLength:  int64(len(indexBytes)),
			ContentType: "text/html; charset=utf-8",
		},
	}
	buildID, err := computeMobileWebBundleID(assets)
	if err != nil {
		t.Fatalf("computeMobileWebBundleID: %v", err)
	}
	pageVer := 7
	manifest := map[string]any{
		"schemaVersion":                       1,
		"buildId":                             buildID,
		"desktopVersion":                      Version,
		"minCompatibleRuntimeProtocolVersion": 2,
		"runtimeProtocolVersion":              3,
		"pageVersion":                         pageVer,
		"entrypoint":                          "index.html",
		"totalBytes":                          int64(len(appBytes) + len(indexBytes)),
		"assets":                              assets,
		"routes": []map[string]any{
			{"pathname": "/", "grants": []string{"rpc"}, "canOwnHostArea": true},
		},
		"catalogs": []mobileWebBundleCatalog{
			{
				Locale:     "en",
				Path:       "catalogs/en.json",
				SHA256:     sha256HexBytes(enCatalogBytes),
				ByteLength: int64(len(enCatalogBytes)),
			},
		},
	}
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "manifest.json"), raw, 0o600); err != nil {
		t.Fatalf("write manifest.json: %v", err)
	}
	return buildID
}

func TestMobileWebBundleContractAndStatusCapability(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sockDir, err := os.MkdirTemp("/tmp", "orca-mwb-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	defer os.RemoveAll(sockDir)

	outDir := t.TempDir()
	webRoot := filepath.Join(outDir, "web")
	mobileWebRoot := filepath.Join(outDir, "mobile-web")
	if err := os.MkdirAll(webRoot, 0o700); err != nil {
		t.Fatalf("mkdir webRoot: %v", err)
	}
	if err := os.MkdirAll(mobileWebRoot, 0o700); err != nil {
		t.Fatalf("mkdir mobileWebRoot: %v", err)
	}
	buildID := writeTestMobileWebBundle(t, mobileWebRoot)

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.WebRoot = webRoot
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.AutoImportSSHConfig = false
	cfg.MachineID = "test-mwb"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer d.Stop(context.Background())

	// 1. status.get as CallerScopeMobile must advertise mobileWeb.bundle.v1 and minCompatibleMobileVersion.
	statusResp := d.router.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeMobile, DeviceID: "dev-iphone"}, contracts.RPCRequest{
		ID:     "st-1",
		Method: "status.get",
	})
	if statusResp.OK == nil || !*statusResp.OK {
		t.Fatalf("status.get failed: %+v", statusResp.Error)
	}
	var st rpc.StatusResponse
	rawSt, _ := json.Marshal(statusResp.Result)
	if err := json.Unmarshal(rawSt, &st); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if !slices.Contains(st.Capabilities, rpc.MobileWebBundleCapability) {
		t.Fatalf("expected %q in status capabilities, got %v", rpc.MobileWebBundleCapability, st.Capabilities)
	}
	if st.MinCompatibleMobileVersion != rpc.MinCompatibleRuntimeClientVersion {
		t.Fatalf("expected minCompatibleMobileVersion=%d, got %d", rpc.MinCompatibleRuntimeClientVersion, st.MinCompatibleMobileVersion)
	}
	if st.MachineName == "" {
		t.Fatalf("expected non-empty machineName in status.get")
	}

	callMobile := func(method string, params any) contracts.RPCResponse {
		var p json.RawMessage
		if params != nil {
			b, _ := json.Marshal(params)
			p = b
		}
		return d.router.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeMobile, DeviceID: "dev-iphone"}, contracts.RPCRequest{
			ID:     "m-" + method,
			Method: method,
			Params: p,
		})
	}

	// 2. mobileWeb.bundle.manifest
	manResp := callMobile("mobileWeb.bundle.manifest", nil)
	if manResp.OK == nil || !*manResp.OK {
		t.Fatalf("manifest failed: %+v", manResp.Error)
	}
	var man map[string]any
	bMan, _ := json.Marshal(manResp.Result)
	_ = json.Unmarshal(bMan, &man)
	if int(man["chunkBytes"].(float64)) != mobileWebBundleChunkBytes || int(man["rangeBytes"].(float64)) != mobileWebBundleRangeBytes {
		t.Fatalf("unexpected window sizes: %+v", man)
	}
	mObj := man["manifest"].(map[string]any)
	if mObj["buildId"] != buildID {
		t.Fatalf("manifest buildId=%v want %s", mObj["buildId"], buildID)
	}
	if routes, ok := mObj["routes"].([]any); !ok || len(routes) != 1 {
		t.Fatalf("expected preserved routes in raw manifest, got %+v", mObj["routes"])
	}

	// 3. mobileWeb.bundle.range (compressible app.js -> gzip)
	rngResp := callMobile("mobileWeb.bundle.range", map[string]any{
		"buildId": buildID,
		"path":    "app.js",
		"offset":  0,
	})
	if rngResp.OK == nil || !*rngResp.OK {
		t.Fatalf("range failed: %+v", rngResp.Error)
	}
	var rng map[string]any
	bRng, _ := json.Marshal(rngResp.Result)
	_ = json.Unmarshal(bRng, &rng)
	if rng["encoding"] != "gzip" {
		t.Fatalf("expected gzip encoding for repetitive app.js, got %v", rng["encoding"])
	}
	gzBytes, err := base64.StdEncoding.DecodeString(rng["dataBase64"].(string))
	if err != nil {
		t.Fatalf("decode base64: %v", err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	inflated, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil || !strings.HasPrefix(string(inflated), "console.log('orca-mobile');") {
		t.Fatalf("unexpected inflated range data: err=%v data=%q", err, string(inflated))
	}

	// 4. mobileWeb.bundle.brotliRange
	brResp := callMobile("mobileWeb.bundle.brotliRange", map[string]any{
		"buildId": buildID,
		"path":    "app.js",
		"offset":  0,
	})
	if brResp.OK == nil || !*brResp.OK {
		t.Fatalf("brotliRange failed: %+v", brResp.Error)
	}
	var br map[string]any
	bBr, _ := json.Marshal(brResp.Result)
	_ = json.Unmarshal(bBr, &br)
	rawBr, _ := base64.StdEncoding.DecodeString(br["dataBase64"].(string))
	if string(rawBr) != "fake-br-bytes" || br["eof"] != true {
		t.Fatalf("unexpected brotliRange reply: %+v", br)
	}
	// assetByteLength must still describe the inflated asset, not the .br copy.
	if int(br["assetByteLength"].(float64)) != len(inflated) {
		t.Fatalf("expected assetByteLength=%d, got %v", len(inflated), br["assetByteLength"])
	}

	// 5. mobileWeb.bundle.localeCatalog (miss then knownSha256 hit)
	locResp := callMobile("mobileWeb.bundle.localeCatalog", map[string]any{"locale": "en"})
	if locResp.OK == nil || !*locResp.OK {
		t.Fatalf("localeCatalog failed: %+v", locResp.Error)
	}
	var loc map[string]any
	bLoc, _ := json.Marshal(locResp.Result)
	_ = json.Unmarshal(bLoc, &loc)
	catSHA := loc["sha256"].(string)
	locHit := callMobile("mobileWeb.bundle.localeCatalog", map[string]any{"locale": "en", "knownSha256": catSHA})
	if locHit.OK == nil || !*locHit.OK {
		t.Fatalf("localeCatalog knownSha256 hit failed: %+v", locHit.Error)
	}
	var hitObj map[string]any
	bHit, _ := json.Marshal(locHit.Result)
	_ = json.Unmarshal(bHit, &hitObj)
	if hitObj["catalog"] != nil {
		t.Fatalf("expected nil catalog on knownSha256 match, got %+v", hitObj["catalog"])
	}

	// 6. Contract error codes
	badBuild := callMobile("mobileWeb.bundle.chunk", map[string]any{
		"buildId": strings.Repeat("0", 64),
		"path":    "index.html",
		"offset":  0,
	})
	if badBuild.OK == nil || *badBuild.OK || badBuild.Error == nil || badBuild.Error.Message != errCodeMobileWebBundleBuildChanged {
		t.Fatalf("expected %s, got %+v", errCodeMobileWebBundleBuildChanged, badBuild.Error)
	}
	badOffset := callMobile("mobileWeb.bundle.chunk", map[string]any{
		"buildId": buildID,
		"path":    "index.html",
		"offset":  13,
	})
	if badOffset.OK == nil || *badOffset.OK || badOffset.Error == nil || badOffset.Error.Message != errCodeMobileWebBundleOffsetInvalid {
		t.Fatalf("expected %s, got %+v", errCodeMobileWebBundleOffsetInvalid, badOffset.Error)
	}
}

func TestMobileWebBundleRealUpstreamArtifact(t *testing.T) {
	realDir := "/root/orca-go/upstream/out/mobile-web"
	if _, err := os.Stat(filepath.Join(realDir, "manifest.json")); err != nil {
		t.Skipf("real upstream mobile-web bundle not built at %s: %v", realDir, err)
	}
	d := &Daemon{
		cfg: Config{
			WebRoot: "/root/orca-go/upstream/out/web",
		},
		mobileWebBundle: newMobileWebBundleStore(),
	}
	bundle := d.loadMobileWebBundle()
	if bundle == nil {
		t.Fatalf("failed to load real upstream mobile-web bundle from %s", realDir)
	}
	if !d.verifyBundleAssetSHA256(bundle, bundle.assetsByKey["index.html"]) {
		t.Fatalf("failed to verify index.html SHA-256 in real bundle")
	}
	if _, ok := bundle.catalogsByL["de"]; !ok {
		t.Fatalf("expected German 'de' locale catalog in real bundle")
	}
}
