package screencast

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// CSV import constants matching upstream browser-password-csv-import.ts.
const (
	MaxPasswordCSVBytes   = 1024 * 1024
	MaxPasswordCSVRows    = 3000
	MaxPasswordURLLength  = 2048
	MaxPasswordFieldLen   = 1000
)

// ErrReauthRequired is returned when reading secrets without passing the reauth hook.
var ErrReauthRequired = errors.New("screencast: password vault reauthentication required")

// PasswordEntry represents one stored credential in a vault.
type PasswordEntry struct {
	ID         string `json:"id"`
	VaultID    string `json:"vaultId"`
	Origin     string `json:"origin"`
	Username   string `json:"username"`
	Password   string `json:"password"`
	Name       string `json:"name,omitempty"`
	Note       string `json:"note,omitempty"`
	UpdatedAt  int64  `json:"updatedAt"`
	LastUsedAt *int64 `json:"lastUsedAt,omitempty"`
}

// AutofillPayload is the safe credential payload delivered to a guest page.
type AutofillPayload struct {
	ID       string `json:"id"`
	Origin   string `json:"origin"`
	Username string `json:"username"`
	Password string `json:"password"`
	Name     string `json:"name,omitempty"`
}

// PasswordMatches separates exact-origin matches from same-site matches.
type PasswordMatches struct {
	Exact    []PasswordEntry `json:"exact"`
	SameSite []PasswordEntry `json:"sameSite"`
}

// SaveDecision classifies what to do after a login form submission.
type SaveDecision string

const (
	SaveDecisionSave   SaveDecision = "save"
	SaveDecisionUpdate SaveDecision = "update"
	SaveDecisionNever  SaveDecision = "never"
	SaveDecisionIgnore SaveDecision = "ignore"
)

// ReauthVerifier authorizes sensitive credential reveals/exports.
type ReauthVerifier func(ctx context.Context, reason string) error

func parseWebURL(raw string) *url.URL {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil
	}
	host := u.Hostname()
	if host == "" || strings.Contains(host, ",") {
		return nil
	}
	u.Scheme = scheme
	return u
}

func defaultPort(scheme string) string {
	if scheme == "https" {
		return "443"
	}
	return "80"
}

func canonicalPort(u *url.URL) string {
	p := u.Port()
	if p == "" || p == defaultPort(u.Scheme) {
		return ""
	}
	return p
}

// ToPasswordOrigin returns scheme://host[:port] for http(s) URLs, or "" otherwise.
func ToPasswordOrigin(raw string) string {
	u := parseWebURL(raw)
	if u == nil {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if p := canonicalPort(u); p != "" {
		return u.Scheme + "://" + host + ":" + p
	}
	return u.Scheme + "://" + host
}

// commonMultiPartSuffixes handles common two-label public suffixes offline
// (e.g., co.uk, com.au, org.uk, co.jp) without pulling external PSL dependencies.
var commonMultiPartSuffixes = map[string]struct{}{
	"co.uk": {}, "org.uk": {}, "ac.uk": {}, "gov.uk": {},
	"com.au": {}, "net.au": {}, "org.au": {},
	"co.jp": {}, "or.jp": {}, "ne.jp": {},
	"co.nz": {}, "com.br": {}, "co.in": {},
}

func registrableDomainOfHost(hostname string) string {
	h := strings.ToLower(strings.TrimSuffix(hostname, "."))
	if h == "" || strings.Contains(h, ":") {
		return h
	}
	parts := strings.Split(h, ".")
	if len(parts) <= 2 {
		return h
	}
	// IPv4 literal is its own site.
	allDigits := true
	for _, p := range parts {
		if p == "" {
			allDigits = false
			break
		}
		for i := 0; i < len(p); i++ {
			if p[i] < '0' || p[i] > '9' {
				allDigits = false
				break
			}
		}
	}
	if allDigits {
		return h
	}
	last2 := parts[len(parts)-2] + "." + parts[len(parts)-1]
	if _, ok := commonMultiPartSuffixes[last2]; ok && len(parts) >= 3 {
		return parts[len(parts)-3] + "." + last2
	}
	return last2
}

// RegistrableDomainOf returns the eTLD+1 for an http(s) origin URL.
func RegistrableDomainOf(raw string) string {
	u := parseWebURL(raw)
	if u == nil {
		return ""
	}
	return registrableDomainOfHost(u.Hostname())
}

func comparePasswordRecency(a, b PasswordEntry) bool {
	var la, lb int64 = -1, -1
	if a.LastUsedAt != nil {
		la = *a.LastUsedAt
	}
	if b.LastUsedAt != nil {
		lb = *b.LastUsedAt
	}
	if la != lb {
		return lb < la
	}
	return b.UpdatedAt < a.UpdatedAt
}

// MatchPasswordEntries returns exact-origin and same-site (same scheme & port)
// matches sorted by recency (lastUsedAt desc, then updatedAt desc).
func MatchPasswordEntries(entries []PasswordEntry, pageOrigin string) PasswordMatches {
	page := parseWebURL(pageOrigin)
	out := PasswordMatches{}
	if page == nil {
		return out
	}
	pageCanon := ToPasswordOrigin(pageOrigin)
	pagePort := canonicalPort(page)
	pageSite := registrableDomainOfHost(page.Hostname())

	for _, e := range entries {
		cand := parseWebURL(e.Origin)
		if cand == nil {
			continue
		}
		if ToPasswordOrigin(e.Origin) == pageCanon {
			out.Exact = append(out.Exact, e)
		} else if cand.Scheme == page.Scheme &&
			canonicalPort(cand) == pagePort &&
			registrableDomainOfHost(cand.Hostname()) == pageSite {
			out.SameSite = append(out.SameSite, e)
		}
	}
	sort.Slice(out.Exact, func(i, j int) bool { return comparePasswordRecency(out.Exact[i], out.Exact[j]) })
	sort.Slice(out.SameSite, func(i, j int) bool { return comparePasswordRecency(out.SameSite[i], out.SameSite[j]) })
	return out
}

// PasswordCSVRow mirrors BrowserPasswordCsvRow.
type PasswordCSVRow struct {
	URL      string
	Username string
	Password string
	Note     string
	Name     string
}

// PasswordCSVParseResult mirrors BrowserPasswordCsvParseResult.
type PasswordCSVParseResult struct {
	Rows    []PasswordCSVRow
	Invalid int
	Error   string // "", "too-large", "too-many-rows", "missing-columns", "malformed-csv"
}

var (
	csvHeaderAliases = map[string][]string{
		"url":      {"url", "website", "origin", "hostname", "login_uri", "login url"},
		"username": {"username", "user", "login", "account", "login_username", "email"},
		"password": {"password", "login_password"},
		"note":     {"note", "notes", "comment", "comments", "extra"},
		"name":     {"name", "title"},
	}
	csvColumns    = []string{"url", "username", "password", "note", "name"}
	httpSchemeRe  = regexp.MustCompile(`(?i)^https?://`)
	nextSchemeRe  = regexp.MustCompile(`(?i),\s*[a-z][a-z\d+.-]*://`)
)

func extractFirstWebURL(cell string) string {
	if !strings.Contains(cell, ",") {
		return cell
	}
	matches := nextSchemeRe.FindAllStringIndex(cell, -1)
	start := 0
	for _, m := range matches {
		cand := strings.TrimSpace(cell[start:m[0]])
		cand = strings.NewReplacer("\t", "", "\r", "", "\n", "").Replace(cand)
		if httpSchemeRe.MatchString(cand) && ToPasswordOrigin(cand) != "" {
			return cand
		}
		start = m[0] + 1
	}
	cand := strings.TrimSpace(cell[start:])
	cand = strings.NewReplacer("\t", "", "\r", "", "\n", "").Replace(cand)
	if httpSchemeRe.MatchString(cand) && ToPasswordOrigin(cand) != "" {
		return cand
	}
	return ""
}

func parseRFC4180(text string) ([][]string, bool) {
	var records [][]string
	var record []string
	var field strings.Builder
	quoted := false
	unreadable := false

	for i := 0; i < len(text); i++ {
		ch := text[i]
		if quoted {
			if ch == '"' {
				if i+1 < len(text) && text[i+1] == '"' {
					field.WriteByte('"')
					i++
					continue
				}
				next := i + 1
				for next < len(text) && (text[next] == ' ' || text[next] == '\t') {
					next++
				}
				quoted = false
				if next < len(text) && text[next] != ',' && text[next] != '\r' && text[next] != '\n' {
					if strings.ContainsAny(field.String(), "\r\n") {
						return nil, false
					}
					unreadable = true
					continue
				}
				i = next - 1
				continue
			}
			field.WriteByte(ch)
			continue
		}
		switch ch {
		case '"':
			if field.Len() == 0 {
				quoted = true
			} else {
				field.WriteByte(ch)
			}
		case ',':
			record = append(record, field.String())
			field.Reset()
		case '\n', '\r':
			record = append(record, field.String())
			if unreadable {
				records = append(records, nil)
			} else {
				records = append(records, record)
			}
			record = nil
			field.Reset()
			unreadable = false
			if ch == '\r' && i+1 < len(text) && text[i+1] == '\n' {
				i++
			}
		default:
			field.WriteByte(ch)
		}
	}
	if quoted {
		return nil, false
	}
	if field.Len() > 0 || len(record) > 0 {
		record = append(record, field.String())
		if unreadable {
			records = append(records, nil)
		} else {
			records = append(records, record)
		}
	}
	filtered := make([][]string, 0, len(records))
	for _, r := range records {
		if r == nil || len(r) > 1 || (len(r) == 1 && r[0] != "") {
			filtered = append(filtered, r)
		}
	}
	return filtered, true
}

// ParsePasswordCSV parses Chrome/1Password/Bitwarden/LastPass/Proton Pass CSV exports.
func ParsePasswordCSV(text string) PasswordCSVParseResult {
	if len(text) > MaxPasswordCSVBytes {
		return PasswordCSVParseResult{Error: "too-large"}
	}
	text = strings.TrimPrefix(text, "\uFEFF")
	records, ok := parseRFC4180(text)
	if !ok {
		return PasswordCSVParseResult{Error: "malformed-csv"}
	}
	if len(records) == 0 || records[0] == nil {
		return PasswordCSVParseResult{Error: "missing-columns"}
	}
	header := make([]string, len(records[0]))
	for i, h := range records[0] {
		header[i] = strings.ToLower(strings.TrimSpace(h))
	}
	indexOf := func(col string) int {
		for i, h := range header {
			if h == col {
				return i
			}
		}
		return -1
	}
	indexes := make(map[string]int, len(csvColumns))
	for _, col := range csvColumns {
		for _, alias := range csvHeaderAliases[col] {
			if idx := indexOf(alias); idx != -1 {
				indexes[col] = idx
				break
			}
		}
	}
	_, hasURL := indexes["url"]
	_, hasUser := indexes["username"]
	_, hasPass := indexes["password"]
	if !hasURL || !hasUser || !hasPass {
		return PasswordCSVParseResult{Error: "missing-columns"}
	}
	dataRows := records[1:]
	if len(dataRows) > MaxPasswordCSVRows {
		return PasswordCSVParseResult{Error: "too-many-rows"}
	}
	emailIdx := indexOf("email")
	cell := func(rec []string, col string) string {
		idx, ok := indexes[col]
		if !ok || idx < 0 || idx >= len(rec) {
			return ""
		}
		return rec[idx]
	}

	var res PasswordCSVParseResult
	for _, rec := range dataRows {
		if rec == nil {
			res.Invalid++
			continue
		}
		username := cell(rec, "username")
		if username == "" && emailIdx >= 0 && emailIdx < len(rec) {
			username = rec[emailIdx]
		}
		row := PasswordCSVRow{
			URL:      extractFirstWebURL(strings.TrimSpace(cell(rec, "url"))),
			Username: username,
			Password: cell(rec, "password"),
			Note:     cell(rec, "note"),
			Name:     cell(rec, "name"),
		}
		if len(row.URL) > MaxPasswordURLLength ||
			len(row.Username) > MaxPasswordFieldLen ||
			len(row.Password) > MaxPasswordFieldLen ||
			len(row.Note) > MaxPasswordFieldLen {
			res.Invalid++
			continue
		}
		res.Rows = append(res.Rows, row)
	}
	return res
}

// ImportSummary reports results of importing/merging credentials into a vault.
type ImportSummary struct {
	Added   int
	Updated int
	Skipped int
}

// PasswordStore is a thread-safe in-memory facade for browser vaults, save-decision
// policies, CSV/Chromium import & merge, reauth gating, and autofill payloads.
type PasswordStore struct {
	mu      sync.Mutex
	nextID  uint64
	entries map[string]PasswordEntry
	never   map[string]bool
	reauth  ReauthVerifier
	now     func() time.Time
}

// NewPasswordStore constructs a PasswordStore with an optional ReauthVerifier.
func NewPasswordStore(reauth ReauthVerifier) *PasswordStore {
	return &PasswordStore{
		entries: make(map[string]PasswordEntry),
		never:   make(map[string]bool),
		reauth:  reauth,
		now:     time.Now,
	}
}

// Save inserts or updates a credential entry keyed by canonical (vaultID, origin, username).
func (s *PasswordStore) Save(entry PasswordEntry) (PasswordEntry, error) {
	origin := ToPasswordOrigin(entry.Origin)
	if origin == "" {
		return PasswordEntry{}, errors.New("screencast: invalid credential origin")
	}
	if entry.Password == "" {
		return PasswordEntry{}, errors.New("screencast: password must not be empty")
	}
	if entry.VaultID == "" {
		entry.VaultID = "default"
	}
	entry.Origin = origin

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UnixMilli()
	entry.UpdatedAt = now
	if entry.ID == "" {
		for _, existing := range s.entries {
			if existing.VaultID == entry.VaultID && existing.Origin == origin && existing.Username == entry.Username {
				entry.ID = existing.ID
				entry.LastUsedAt = existing.LastUsedAt
				break
			}
		}
	}
	if entry.ID == "" {
		s.nextID++
		entry.ID = fmt.Sprintf("pw-%d", s.nextID)
	}
	s.entries[entry.ID] = entry
	return entry, nil
}

// Delete removes a credential by ID.
func (s *PasswordStore) Delete(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[id]; !ok {
		return false
	}
	delete(s.entries, id)
	return true
}

// SetNeverSave marks or clears an origin as never-save.
func (s *PasswordStore) SetNeverSave(origin string, never bool) {
	canon := ToPasswordOrigin(origin)
	if canon == "" {
		return
	}
	s.mu.Lock()
	if never {
		s.never[canon] = true
	} else {
		delete(s.never, canon)
	}
	s.mu.Unlock()
}

// DecideSave returns Save, Update, Never, or Ignore for a submitted login.
func (s *PasswordStore) DecideSave(vaultID, origin, username, password string) SaveDecision {
	canon := ToPasswordOrigin(origin)
	if canon == "" || password == "" {
		return SaveDecisionIgnore
	}
	if vaultID == "" {
		vaultID = "default"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.never[canon] {
		return SaveDecisionNever
	}
	for _, e := range s.entries {
		if e.VaultID == vaultID && e.Origin == canon && e.Username == username {
			if e.Password == password {
				return SaveDecisionIgnore
			}
			return SaveDecisionUpdate
		}
	}
	return SaveDecisionSave
}

// Match returns exact and same-site credentials for pageOrigin in vaultID.
func (s *PasswordStore) Match(vaultID, pageOrigin string) PasswordMatches {
	s.mu.Lock()
	list := make([]PasswordEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if vaultID == "" || e.VaultID == vaultID {
			list = append(list, e)
		}
	}
	s.mu.Unlock()
	return MatchPasswordEntries(list, pageOrigin)
}

// BuildAutofillPayloads converts matching entries into guest autofill payloads,
// enforcing the reauth hook when configured.
func (s *PasswordStore) BuildAutofillPayloads(ctx context.Context, vaultID, pageOrigin string) ([]AutofillPayload, error) {
	if s.reauth != nil {
		if err := s.reauth(ctx, "autofill"); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrReauthRequired, err)
		}
	}
	matches := s.Match(vaultID, pageOrigin)
	all := append(matches.Exact, matches.SameSite...)
	out := make([]AutofillPayload, 0, len(all))
	for _, e := range all {
		out = append(out, AutofillPayload{
			ID:       e.ID,
			Origin:   e.Origin,
			Username: e.Username,
			Password: e.Password,
			Name:     e.Name,
		})
	}
	return out, nil
}

// ImportCSV parses and merges a CSV password export into vaultID.
func (s *PasswordStore) ImportCSV(vaultID, csvText string) (ImportSummary, PasswordCSVParseResult) {
	parsed := ParsePasswordCSV(csvText)
	if parsed.Error != "" {
		return ImportSummary{}, parsed
	}
	if vaultID == "" {
		vaultID = "default"
	}
	var sum ImportSummary
	for _, row := range parsed.Rows {
		origin := ToPasswordOrigin(row.URL)
		if origin == "" || row.Password == "" {
			sum.Skipped++
			continue
		}
		decision := s.DecideSave(vaultID, origin, row.Username, row.Password)
		if decision == SaveDecisionIgnore || decision == SaveDecisionNever {
			sum.Skipped++
			continue
		}
		_, err := s.Save(PasswordEntry{
			VaultID:  vaultID,
			Origin:   origin,
			Username: row.Username,
			Password: row.Password,
			Name:     row.Name,
			Note:     row.Note,
		})
		if err != nil {
			sum.Skipped++
			continue
		}
		if decision == SaveDecisionUpdate {
			sum.Updated++
		} else {
			sum.Added++
		}
	}
	return sum, parsed
}
