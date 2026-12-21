package screencast

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Constants matching upstream computer/computer-snapshot-tree-diff.ts.
const (
	MaxTreeBaselines      = 32
	MaxTreeBaselineAge    = 2 * time.Minute
	MaxDiffToFullRatio    = 0.5
)

// TreeElement represents a parsed indented element block in a snapshot tree.
type TreeElement struct {
	Index int
	Depth int
	Lines []string
}

// ParsedTree splits snapshot text into header, indexed elements, and footer.
type ParsedTree struct {
	Header   []string
	Elements []TreeElement
	Footer   []string
}

// ParseTreeText parses Orca's `[index] role "name"` accessibility tree format.
func ParseTreeText(text string) ParsedTree {
	lines := strings.Split(text, "\n")
	var parsed ParsedTree
	var current *TreeElement
	sawElement := false

	for _, line := range lines {
		trimmedLeft := strings.TrimLeft(line, " ")
		indent := len(line) - len(trimmedLeft)
		if idx, ok := parseElementIndex(trimmedLeft); ok {
			sawElement = true
			if current != nil {
				parsed.Elements = append(parsed.Elements, *current)
			}
			current = &TreeElement{
				Index: idx,
				Depth: indent / 2,
				Lines: []string{line},
			}
			continue
		}
		if !sawElement {
			parsed.Header = append(parsed.Header, line)
		} else if current != nil && strings.TrimSpace(line) != "" && indent > current.Depth*2 {
			current.Lines = append(current.Lines, line)
		} else {
			if current != nil {
				parsed.Elements = append(parsed.Elements, *current)
				current = nil
			}
			parsed.Footer = append(parsed.Footer, line)
		}
	}
	if current != nil {
		parsed.Elements = append(parsed.Elements, *current)
	}
	return parsed
}

func parseElementIndex(s string) (int, bool) {
	if !strings.HasPrefix(s, "[") {
		return 0, false
	}
	closeIdx := strings.IndexByte(s, ']')
	if closeIdx <= 1 {
		return 0, false
	}
	n, err := strconv.Atoi(s[1:closeIdx])
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func joinTreeText(header, body, footer []string) string {
	var parts []string
	parts = append(parts, header...)
	parts = append(parts, body...)
	parts = append(parts, footer...)
	return strings.Join(parts, "\n")
}

func elementParents(elements []TreeElement) map[int]int {
	parents := make(map[int]int, len(elements))
	var path []int
	for _, el := range elements {
		if len(path) > el.Depth {
			path = path[:el.Depth]
		}
		if len(path) > 0 {
			parents[el.Index] = path[len(path)-1]
		} else {
			parents[el.Index] = -1
		}
		if el.Depth == len(path) {
			path = append(path, el.Index)
		} else if el.Depth < len(path) {
			path[el.Depth] = el.Index
		} else {
			for len(path) < el.Depth {
				path = append(path, -1)
			}
			path = append(path, el.Index)
		}
	}
	return parents
}

func formatIndexRanges(indexes []int) string {
	sorted := make([]int, len(indexes))
	copy(sorted, indexes)
	sort.Ints(sorted)
	var ranges []string
	start, end := sorted[0], sorted[0]
	for _, idx := range sorted[1:] {
		if idx == end+1 {
			end = idx
			continue
		}
		if start == end {
			ranges = append(ranges, strconv.Itoa(start))
		} else {
			ranges = append(ranges, fmt.Sprintf("%d-%d", start, end))
		}
		start, end = idx, idx
	}
	if start == end {
		ranges = append(ranges, strconv.Itoa(start))
	} else {
		ranges = append(ranges, fmt.Sprintf("%d-%d", start, end))
	}
	return strings.Join(ranges, ", ")
}

// TreeDiff is the compact diff summary computed between two snapshots.
type TreeDiff struct {
	Text           string `json:"text"`
	BaseSnapshotID string `json:"baseSnapshotId,omitempty"`
	Changed        int    `json:"changed"`
	Added          int    `json:"added"`
	Removed        int    `json:"removed"`
}

// DiffTreeText computes a compact diff matching upstream diffComputerTreeText.
// Returns (diff, false) when elements were added, moved, or when the diff
// exceeds 50% of the full tree size.
func DiffTreeText(previous, next string) (TreeDiff, bool) {
	before := ParseTreeText(previous)
	after := ParseTreeText(next)
	if len(before.Elements) == 0 || len(after.Elements) == 0 {
		return TreeDiff{}, false
	}
	beforeParents := elementParents(before.Elements)
	afterParents := elementParents(after.Elements)
	afterIndexes := make(map[int]struct{}, len(after.Elements))
	for _, el := range after.Elements {
		afterIndexes[el.Index] = struct{}{}
	}
	var retainedBefore []TreeElement
	for _, el := range before.Elements {
		if _, ok := afterIndexes[el.Index]; ok {
			retainedBefore = append(retainedBefore, el)
		}
	}
	var body []string
	changed := 0
	for pos, el := range after.Elements {
		if pos >= len(retainedBefore) {
			return TreeDiff{}, false
		}
		old := retainedBefore[pos]
		if old.Index != el.Index || old.Depth != el.Depth || beforeParents[el.Index] != afterParents[el.Index] {
			return TreeDiff{}, false
		}
		if strings.Join(old.Lines, "\n") != strings.Join(el.Lines, "\n") {
			changed++
			for _, line := range el.Lines {
				body = append(body, "~ "+line)
			}
		}
	}
	var removed []int
	for _, el := range before.Elements {
		if _, ok := afterIndexes[el.Index]; !ok {
			removed = append(removed, el.Index)
		}
	}
	if len(removed) > 0 {
		body = append(body, "- "+formatIndexRanges(removed))
	}
	diff := TreeDiff{Changed: changed, Added: 0, Removed: len(removed)}
	if len(body) == 0 {
		diff.Text = joinTreeText(after.Header, []string{"No change in the accessibility tree since the previous snapshot."}, after.Footer)
		return diff, true
	}
	diffBody := append([]string{"Changes since the previous snapshot (~ changed, - removed). Unchanged elements are omitted and keep their indexes."}, body...)
	text := joinTreeText(after.Header, diffBody, after.Footer)
	if float64(len(text)) > float64(len(next))*MaxDiffToFullRatio {
		return TreeDiff{}, false
	}
	diff.Text = text
	return diff, true
}

type treeBaseline struct {
	windowKey  string
	snapshotID string
	treeText   string
	createdAt  time.Time
}

// TreeBaselines caches the last full snapshot per namespace+app PID.
type TreeBaselines struct {
	mu      sync.Mutex
	entries map[string]treeBaseline
	order   []string
	now     func() time.Time
}

// NewTreeBaselines constructs a TreeBaselines cache.
func NewTreeBaselines() *TreeBaselines {
	return &TreeBaselines{
		entries: make(map[string]treeBaseline),
		now:     time.Now,
	}
}

// Apply stores the full snapshot text and optionally returns a compact diff.
func (tb *TreeBaselines) Apply(namespace string, pid int, windowKey, snapshotID, treeText string, wantDiff bool) (string, *TreeDiff) {
	if namespace == "" {
		namespace = "default"
	}
	key := fmt.Sprintf("%s\x00%d", namespace, pid)

	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := tb.now()
	cutoff := now.Add(-MaxTreeBaselineAge)
	var kept []string
	for _, k := range tb.order {
		e, ok := tb.entries[k]
		if !ok || e.createdAt.Before(cutoff) {
			delete(tb.entries, k)
			continue
		}
		kept = append(kept, k)
	}
	tb.order = kept

	prev, hasPrev := tb.entries[key]
	// Refresh insertion order.
	tb.entries[key] = treeBaseline{
		windowKey:  windowKey,
		snapshotID: snapshotID,
		treeText:   treeText,
		createdAt:  now,
	}
	found := false
	for i, k := range tb.order {
		if k == key {
			tb.order = append(tb.order[:i], tb.order[i+1:]...)
			found = true
			break
		}
	}
	_ = found
	tb.order = append(tb.order, key)
	for len(tb.order) > MaxTreeBaselines {
		oldest := tb.order[0]
		tb.order = tb.order[1:]
		delete(tb.entries, oldest)
	}

	if !wantDiff || !hasPrev || prev.windowKey != windowKey {
		return treeText, nil
	}
	d, ok := DiffTreeText(prev.treeText, treeText)
	if !ok {
		return treeText, nil
	}
	d.BaseSnapshotID = prev.snapshotID
	return d.Text, &d
}
