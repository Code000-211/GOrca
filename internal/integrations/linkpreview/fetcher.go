// Package linkpreview fetches bounded HTML/OpenGraph metadata with strict
// SSRF protection (blocking loopback, private, link-local, metadata IPs,
// non-http(s) schemes, embedded credentials, and unsafe redirects).
package linkpreview

import (
	"context"
	"fmt"
	"html"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/Code000-211/GORCA/internal/integrations"
)

// Default limits for link preview fetches.
const (
	DefaultMaxBytes     int64 = 512 << 10 // 512 KiB
	DefaultMaxRedirects       = 4
	DefaultTimeout            = 8 * time.Second
)

// Metadata contains extracted OpenGraph / HTML preview metadata.
type Metadata struct {
	URL         string `json:"url"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Image       string `json:"image,omitempty"`
	SiteName    string `json:"siteName,omitempty"`
}

// Config configures a link preview Fetcher.
type Config struct {
	HTTP         integrations.HTTPDoer
	URLGuard     *integrations.URLGuardOptions
	MaxBytes     int64
	MaxRedirects int
	Timeout      time.Duration
}

// Fetcher retrieves OpenGraph/HTML metadata safely.
type Fetcher struct {
	httpClient *http.Client
	doer       integrations.HTTPDoer
	guard      integrations.URLGuardOptions
	maxBytes   int64
}

// New creates an SSRF-safe link preview Fetcher.
func New(cfg Config) *Fetcher {
	guard := integrations.DefaultURLGuardOptions()
	if cfg.URLGuard != nil {
		guard = *cfg.URLGuard
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	maxRedirects := cfg.MaxRedirects
	if maxRedirects <= 0 {
		maxRedirects = DefaultMaxRedirects
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	checkRedirect := func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return fmt.Errorf("%w: too many redirects", integrations.ErrSSRFBlocked)
		}
		if _, err := integrations.ValidateOutboundURL(req.URL.String(), guard); err != nil {
			return err
		}
		return nil
	}
	f := &Fetcher{
		guard:    guard,
		maxBytes: maxBytes,
	}
	if cfg.HTTP != nil {
		f.doer = cfg.HTTP
	} else {
		hc := &http.Client{
			Timeout:       timeout,
			Transport:     integrations.NewSSRFGuardedTransport(guard),
			CheckRedirect: checkRedirect,
		}
		f.httpClient = hc
		f.doer = hc
	}
	return f
}

// Fetch retrieves and parses OpenGraph/HTML metadata from rawURL.
func (f *Fetcher) Fetch(ctx context.Context, rawURL string) (*Metadata, error) {
	u, err := integrations.ValidateOutboundURL(rawURL, f.guard)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "orca-go-link-preview/1.0")
	req.Header.Set("Accept", "text/html,application/xhtml+xml")

	resp, err := f.doer.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, integrations.MapStatusError("linkpreview", resp.StatusCode, nil, resp.Header)
	}
	ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if ct != "" && !strings.Contains(ct, "text/html") && !strings.Contains(ct, "application/xhtml+xml") {
		return nil, fmt.Errorf("%w: expected HTML, got %q", integrations.ErrInvalidContentType, ct)
	}

	lr := io.LimitReader(resp.Body, f.maxBytes+1)
	body, err := io.ReadAll(lr)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > f.maxBytes {
		return nil, fmt.Errorf("%w: exceeded %d bytes", integrations.ErrResponseTooLarge, f.maxBytes)
	}

	finalURL := u.String()
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}
	return ParseHTMLMetadata(finalURL, string(body)), nil
}

var (
	titleRe = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
	metaRe  = regexp.MustCompile(`(?is)<meta\s+([^>]+)>`)
	attrRe  = regexp.MustCompile(`(?is)([a-zA-Z0-9:_-]+)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+))`)
)

// ParseHTMLMetadata extracts OpenGraph and fallback HTML title/description tags.
func ParseHTMLMetadata(pageURL, doc string) *Metadata {
	meta := &Metadata{URL: pageURL}
	for _, m := range metaRe.FindAllStringSubmatch(doc, -1) {
		attrs := parseAttrs(m[1])
		key := strings.ToLower(attrs["property"])
		if key == "" {
			key = strings.ToLower(attrs["name"])
		}
		val := strings.TrimSpace(html.UnescapeString(attrs["content"]))
		if key == "" || val == "" {
			continue
		}
		switch key {
		case "og:title":
			if meta.Title == "" {
				meta.Title = val
			}
		case "og:description", "description":
			if meta.Description == "" || key == "og:description" {
				meta.Description = val
			}
		case "og:image":
			if meta.Image == "" {
				meta.Image = val
			}
		case "og:site_name":
			if meta.SiteName == "" {
				meta.SiteName = val
			}
		}
	}
	if meta.Title == "" {
		if tm := titleRe.FindStringSubmatch(doc); len(tm) > 1 {
			meta.Title = strings.TrimSpace(html.UnescapeString(tm[1]))
		}
	}
	return meta
}

func parseAttrs(raw string) map[string]string {
	out := make(map[string]string)
	for _, am := range attrRe.FindAllStringSubmatch(raw, -1) {
		k := strings.ToLower(am[1])
		v := am[2]
		if v == "" {
			v = am[3]
		}
		if v == "" {
			v = am[4]
		}
		out[k] = v
	}
	return out
}
