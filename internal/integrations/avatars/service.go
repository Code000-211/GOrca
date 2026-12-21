// Package avatars provides deterministic SVG identicon generation, remote
// avatar caching, and connector avatar lookup serving orca-connector-avatar:.
package avatars

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"html"
	"strings"
	"sync"
)

// Avatar holds a cached or generated avatar payload.
type Avatar struct {
	Key      string
	MimeType string
	Data     []byte
}

// ConnectorPalette defines brand colors for built-in connector avatars.
var ConnectorPalette = map[string]struct {
	Label string
	Color string
}{
	"github":       {Label: "GH", Color: "#24292F"},
	"gitlab":       {Label: "GL", Color: "#FC6D26"},
	"bitbucket":    {Label: "BB", Color: "#0052CC"},
	"gitea":        {Label: "GT", Color: "#609926"},
	"azure-devops": {Label: "AZ", Color: "#0078D7"},
	"linear":       {Label: "LN", Color: "#5E6AD2"},
	"jira":         {Label: "JR", Color: "#0052CC"},
	"google":       {Label: "GG", Color: "#4285F4"},
	"composio":     {Label: "CP", Color: "#111827"},
}

// GenerateIdenticonSVG creates a deterministic 5x5 symmetric SVG identicon for seed.
func GenerateIdenticonSVG(seed string, size int) []byte {
	if size <= 0 {
		size = 64
	}
	sum := sha256.Sum256([]byte(seed))
	color := "#" + hex.EncodeToString(sum[:3])
	cell := size / 5
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d">`, size, size, size, size)
	fmt.Fprintf(&b, `<rect width="%d" height="%d" fill="#f3f4f6"/>`, size, size)
	for row := range 5 {
		for col := range 3 {
			idx := row*3 + col
			if sum[3+idx]%2 == 0 {
				x := col * cell
				y := row * cell
				fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" fill="%s"/>`, x, y, cell, cell, color)
				if mirror := 4 - col; mirror != col {
					fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" fill="%s"/>`, mirror*cell, y, cell, cell, color)
				}
			}
		}
	}
	b.WriteString(`</svg>`)
	return []byte(b.String())
}

// GenerateConnectorSVG builds a deterministic badge SVG for orca-connector-avatar: URLs.
func GenerateConnectorSVG(connectorID string, size int) []byte {
	if size <= 0 {
		size = 64
	}
	id := strings.ToLower(strings.TrimSpace(connectorID))
	spec, ok := ConnectorPalette[id]
	if !ok {
		return GenerateIdenticonSVG("connector:"+id, size)
	}
	fontSize := size * 38 / 100
	return []byte(fmt.Sprintf(
		`<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d">`+
			`<rect width="%d" height="%d" rx="%d" fill="%s"/>`+
			`<text x="50%%" y="54%%" dominant-baseline="middle" text-anchor="middle" fill="#ffffff" font-family="sans-serif" font-weight="700" font-size="%d">%s</text>`+
			`</svg>`,
		size, size, size, size,
		size, size, size/5, spec.Color,
		fontSize, html.EscapeString(spec.Label),
	))
}

// Store is a thread-safe leaf cache for remote and generated avatars.
type Store struct {
	mu    sync.RWMutex
	items map[string]Avatar
}

// NewStore creates a new avatar cache.
func NewStore() *Store {
	return &Store{items: make(map[string]Avatar)}
}

// GetOrGenerate returns a cached avatar for key or generates a deterministic SVG identicon.
func (s *Store) GetOrGenerate(key string, size int) Avatar {
	s.mu.RLock()
	if av, ok := s.items[key]; ok {
		s.mu.RUnlock()
		return av
	}
	s.mu.RUnlock()

	av := Avatar{
		Key:      key,
		MimeType: "image/svg+xml",
		Data:     GenerateIdenticonSVG(key, size),
	}
	s.Set(av)
	return av
}

// GetConnectorAvatar returns a cached or generated connector avatar backing orca-connector-avatar:.
func (s *Store) GetConnectorAvatar(connectorID string, size int) Avatar {
	key := "connector:" + strings.ToLower(strings.TrimSpace(connectorID))
	s.mu.RLock()
	if av, ok := s.items[key]; ok {
		s.mu.RUnlock()
		return av
	}
	s.mu.RUnlock()

	av := Avatar{
		Key:      key,
		MimeType: "image/svg+xml",
		Data:     GenerateConnectorSVG(connectorID, size),
	}
	s.Set(av)
	return av
}

// Set caches an avatar (e.g. a fetched remote avatar image).
func (s *Store) Set(av Avatar) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[av.Key] = av
}

// Delete evicts an avatar from the cache.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, key)
}
