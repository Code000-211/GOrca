package plugins

import (
	"context"
	"sync"
	"time"
)

// CatalogEntry describes a plugin listed in the remote or local catalog.
type CatalogEntry struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Version     string   `json:"version"`
	Description string   `json:"description,omitempty"`
	IconURL     string   `json:"iconUrl,omitempty"`
	CoverURL    string   `json:"coverUrl,omitempty"`
	Tags        []string `json:"tags,omitempty"`
}

// CatalogFetcher retrieves the latest catalog entries.
type CatalogFetcher func(ctx context.Context) ([]CatalogEntry, error)

// CatalogCache caches fetched plugin catalog entries with a TTL and tracks
// plugin activation state under plugins.mu (leaf lock).
type CatalogCache struct {
	mu        sync.Mutex
	ttl       time.Duration
	now       func() time.Time
	fetcher   CatalogFetcher
	entries   []CatalogEntry
	fetchedAt time.Time
	active    map[string]bool
}

// NewCatalogCache creates a CatalogCache using fetcher and ttl.
func NewCatalogCache(ttl time.Duration, fetcher CatalogFetcher) *CatalogCache {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &CatalogCache{
		ttl:     ttl,
		now:     time.Now,
		fetcher: fetcher,
		active:  make(map[string]bool),
	}
}

// Get returns cached catalog entries, refreshing via fetcher when stale or forceRefresh is true.
func (c *CatalogCache) Get(ctx context.Context, forceRefresh bool) ([]CatalogEntry, error) {
	c.mu.Lock()
	if !forceRefresh && !c.fetchedAt.IsZero() && c.now().Sub(c.fetchedAt) < c.ttl {
		out := append([]CatalogEntry(nil), c.entries...)
		c.mu.Unlock()
		return out, nil
	}
	fetcher := c.fetcher
	c.mu.Unlock()

	if fetcher == nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		return append([]CatalogEntry(nil), c.entries...), nil
	}
	entries, err := fetcher(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.entries = append([]CatalogEntry(nil), entries...)
	c.fetchedAt = c.now()
	out := append([]CatalogEntry(nil), c.entries...)
	c.mu.Unlock()
	return out, nil
}

// SetActive records whether pluginID is activated.
func (c *CatalogCache) SetActive(pluginID string, active bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if active {
		c.active[pluginID] = true
	} else {
		delete(c.active, pluginID)
	}
}

// IsActive reports whether pluginID is currently activated.
func (c *CatalogCache) IsActive(pluginID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active[pluginID]
}
