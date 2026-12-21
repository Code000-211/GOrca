package relay

import (
	"container/list"
	"sync"
)

type epochEntry struct {
	key   string
	epoch uint64
}

type boundedEpochMap struct {
	maxEntries int
	order      *list.List
	entries    map[string]*list.Element
}

func newBoundedEpochMap(maxEntries int) boundedEpochMap {
	return boundedEpochMap{
		maxEntries: maxEntries,
		order:      list.New(),
		entries:    make(map[string]*list.Element),
	}
}

func (m *boundedEpochMap) get(key string) (uint64, bool) {
	el, ok := m.entries[key]
	if !ok {
		return 0, false
	}
	return el.Value.(*epochEntry).epoch, true
}

func (m *boundedEpochMap) touch(key string, epoch uint64, onEvict func(uint64)) {
	if el, ok := m.entries[key]; ok {
		el.Value.(*epochEntry).epoch = epoch
		m.order.MoveToBack(el)
		return
	}
	el := m.order.PushBack(&epochEntry{key: key, epoch: epoch})
	m.entries[key] = el
	if m.order.Len() > m.maxEntries {
		oldest := m.order.Front()
		if oldest != nil && oldest != el {
			m.order.Remove(oldest)
			entry := oldest.Value.(*epochEntry)
			delete(m.entries, entry.key)
			if onEvict != nil {
				onEvict(entry.epoch)
			}
		}
	}
}

func (m *boundedEpochMap) len() int {
	return len(m.entries)
}

// EpochTracker tracks scoped invalidation epochs for provider relay listings,
// bounded to MaxTrackedInstances (64) and MaxTrackedRelayEpochs (2048).
// Mirrors upstream/src/main/provider-relay/provider-relay-listing-epochs.ts.
//
// Evicted entries fold their epoch into evictedInstanceEpoch / evictedRelayEpoch
// so InvalidatedSince remains fail-safe (conservative) for untracked keys.
type EpochTracker struct {
	mu                   sync.Mutex // leaf lock (contracts.RankRelay)
	epochCounter         uint64
	globalListingEpoch   uint64
	evictedInstanceEpoch uint64
	evictedRelayEpoch    uint64
	instanceEpochs       boundedEpochMap
	relayEpochs          boundedEpochMap
}

// NewEpochTracker creates a bounded EpochTracker.
func NewEpochTracker() *EpochTracker {
	return &EpochTracker{
		instanceEpochs: newBoundedEpochMap(MaxTrackedInstances),
		relayEpochs:    newBoundedEpochMap(MaxTrackedRelayEpochs),
	}
}

// Current returns the monotonic listing epoch counter.
func (t *EpochTracker) Current() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.epochCounter
}

// InvalidatedSince reports whether instance/relayID has been invalidated after startedAtEpoch.
// Passing relayID == "" checks only global and instance epochs.
func (t *EpochTracker) InvalidatedSince(startedAtEpoch uint64, instance, relayID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	instanceEpoch, ok := t.instanceEpochs.get(instance)
	if !ok {
		instanceEpoch = t.evictedInstanceEpoch
	}

	var relayEpoch uint64
	if relayID != "" {
		if v, ok := t.relayEpochs.get(relayID); ok {
			relayEpoch = v
		} else {
			relayEpoch = t.evictedRelayEpoch
		}
	}

	high := t.globalListingEpoch
	if instanceEpoch > high {
		high = instanceEpoch
	}
	if relayEpoch > high {
		high = relayEpoch
	}
	return high > startedAtEpoch
}

// Bump advances the monotonic epoch counter and scopes the invalidation:
//   - relayID != "" updates the relay epoch (bounded by MaxTrackedRelayEpochs)
//   - else instance != "" updates the instance epoch (bounded by MaxTrackedInstances)
//   - else updates globalListingEpoch.
func (t *EpochTracker) Bump(instance, relayID string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.epochCounter++
	ep := t.epochCounter
	if relayID != "" {
		t.relayEpochs.touch(relayID, ep, func(evicted uint64) {
			if evicted > t.evictedRelayEpoch {
				t.evictedRelayEpoch = evicted
			}
		})
	} else if instance != "" {
		t.instanceEpochs.touch(instance, ep, func(evicted uint64) {
			if evicted > t.evictedInstanceEpoch {
				t.evictedInstanceEpoch = evicted
			}
		})
	} else {
		t.globalListingEpoch = ep
	}
	return ep
}

// InstanceCount returns the number of currently tracked instance epochs (<= MaxTrackedInstances).
func (t *EpochTracker) InstanceCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.instanceEpochs.len()
}

// RelayCount returns the number of currently tracked relay epochs (<= MaxTrackedRelayEpochs).
func (t *EpochTracker) RelayCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.relayEpochs.len()
}
